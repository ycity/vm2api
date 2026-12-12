"""Per-environment egress daemon: runs outside PrivateNetwork under `cgwe-<name>`.

Reads only `ETC/proxies/<name>.url` (0600, owned by `cgwe-<name>`), listens on `egress.sock`
(0660, group `cgw-<name>`), checks SO_PEERCRED == uid(cgw-<name>), and opens TCP tunnels to
requested remote hosts strictly through the configured proxy (HTTP CONNECT or SOCKS5h).

Fails closed when the proxy file is empty, missing, or malformed. Only accepts literal `direct://`
when explicitly written by the admin/vm2api for a slot bound to local egress, and still refuses
loopback, link-local, RFC1918, and reserved IP targets."""
import asyncio
import base64
import ipaddress
import os
import re
import signal
import socket
import ssl
import struct
import sys
from urllib.parse import unquote, urlsplit

from . import streams
from .common import check_name, egress_sock, env_user, gid_of, log, proxy_file, uid_of

SUPPORTED = ('http', 'https', 'socks5', 'socks5h')
HOST_RE = re.compile(r'^[A-Za-z0-9._\-]{1,253}$')
CONNECT_TIMEOUT = 30
MAX_HEAD = 16384


def parse_proxy(raw, allow_direct=False):
    """Parse one proxy URL. Returns a dict describing the proxy, or raises ValueError."""
    text = str(raw or '').strip()
    if not text:
        raise ValueError('no-proxy')
    if text == 'direct://':
        if not allow_direct:
            raise ValueError('direct-not-allowed')
        return {'scheme': 'direct', 'host': '', 'port': 0, 'user': None, 'password': None}
    parts = urlsplit(text)
    scheme = (parts.scheme or '').lower()
    if scheme not in SUPPORTED:
        raise ValueError('unsupported-proxy-scheme')
    host = parts.hostname or ''
    if not host:
        raise ValueError('bad-proxy-host')
    try:
        port = parts.port
    except ValueError:
        raise ValueError('bad-proxy-port') from None
    if not port:
        port = 1080 if scheme.startswith('socks') else (443 if scheme == 'https' else 8080)
    if not 0 < int(port) < 65536:
        raise ValueError('bad-proxy-port')
    return {
        'scheme': scheme,
        'host': host,
        'port': int(port),
        'user': unquote(parts.username) if parts.username is not None else None,
        'password': unquote(parts.password) if parts.password is not None else None,
    }


def _is_forbidden_ip(ip_obj):
    return (ip_obj.is_private or ip_obj.is_loopback or ip_obj.is_link_local or ip_obj.is_multicast
            or ip_obj.is_reserved or ip_obj.is_unspecified)


def _check_target(host, port):
    if not host or not 0 < port < 65536 or len(host) > 253:
        raise ValueError('bad-target')
    lower = host.lower().rstrip('.')
    if lower in ('localhost', 'localhost.localdomain') or lower.endswith('.localhost'):
        raise ValueError('target-forbidden')
    try:
        ip_obj = ipaddress.ip_address(host.strip('[]'))
        if _is_forbidden_ip(ip_obj):
            raise ValueError('target-forbidden')
        return host.strip('[]'), port
    except ValueError as err:
        if str(err) == 'target-forbidden':
            raise
    if not HOST_RE.match(host):
        raise ValueError('bad-target')
    return host, port


def _parse_connect_line(line):
    text = line.decode('ascii', 'replace').strip()
    parts = text.split()
    if len(parts) != 2 or parts[0] != 'CONNECT':
        raise ValueError('bad-request')
    target = parts[1]
    if target.startswith('['):
        host, sep, rest = target[1:].partition(']')
        if not sep or not rest.startswith(':'):
            raise ValueError('bad-target')
        port_str = rest[1:]
    else:
        host, sep, port_str = target.rpartition(':')
    if not sep or not port_str.isdigit():
        raise ValueError('bad-target')
    return _check_target(host, int(port_str))


async def _dial_http_proxy(proxy, host, port):
    ssl_ctx = ssl.create_default_context() if proxy['scheme'] == 'https' else None
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(proxy['host'], proxy['port'], ssl=ssl_ctx), CONNECT_TIMEOUT)
    except (OSError, asyncio.TimeoutError):
        raise ValueError('proxy-unreachable') from None
    try:
        target = '[%s]:%d' % (host, port) if ':' in host else '%s:%d' % (host, port)
        lines = [
            'CONNECT %s HTTP/1.1' % target,
            'Host: %s' % target,
            'Proxy-Connection: Keep-Alive',
        ]
        if proxy['user'] is not None:
            cred = ('%s:%s' % (proxy['user'], proxy['password'] or '')).encode('utf-8')
            lines.append('Proxy-Authorization: Basic ' + base64.b64encode(cred).decode('ascii'))
        writer.write(('\r\n'.join(lines) + '\r\n\r\n').encode('latin-1'))
        await writer.drain()
        head = await asyncio.wait_for(reader.readuntil(b'\r\n\r\n'), CONNECT_TIMEOUT)
        if len(head) > MAX_HEAD:
            raise ValueError('proxy-bad-response')
        status_line = head.split(b'\r\n', 1)[0].decode('latin-1', 'replace')
        bits = status_line.split()
        if len(bits) < 2 or not bits[1].isdigit():
            raise ValueError('proxy-bad-response')
        code = int(bits[1])
        if code == 407:
            raise ValueError('proxy-auth-failed')
        if not 200 <= code < 300:
            raise ValueError('proxy-refused-%d' % code)
        return reader, writer
    except Exception:
        streams.close(writer)
        raise


async def _dial_socks5_proxy(proxy, host, port):
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(proxy['host'], proxy['port']), CONNECT_TIMEOUT)
    except (OSError, asyncio.TimeoutError):
        raise ValueError('proxy-unreachable') from None
    try:
        has_auth = proxy['user'] is not None
        methods = bytes([0x00, 0x02]) if has_auth else bytes([0x00])
        writer.write(bytes([0x05, len(methods)]) + methods)
        await writer.drain()
        ver, chosen = await asyncio.wait_for(reader.readexactly(2), CONNECT_TIMEOUT)
        if ver != 5 or chosen == 0xFF:
            raise ValueError('proxy-auth-failed')
        if chosen == 0x02:
            if not has_auth:
                raise ValueError('proxy-auth-failed')
            u = (proxy['user'] or '').encode('utf-8')
            p = (proxy['password'] or '').encode('utf-8')
            if len(u) > 255 or len(p) > 255:
                raise ValueError('proxy-auth-failed')
            writer.write(bytes([0x01, len(u)]) + u + bytes([len(p)]) + p)
            await writer.drain()
            aver, status = await asyncio.wait_for(reader.readexactly(2), CONNECT_TIMEOUT)
            if aver != 1 or status != 0:
                raise ValueError('proxy-auth-failed')
        elif chosen != 0x00:
            raise ValueError('proxy-auth-failed')
        try:
            ip_obj = ipaddress.ip_address(host)
            if ip_obj.version == 4:
                addr = bytes([0x01]) + ip_obj.packed
            else:
                addr = bytes([0x04]) + ip_obj.packed
        except ValueError:
            encoded = host.encode('idna')
            if len(encoded) > 255:
                raise ValueError('bad-target') from None
            addr = bytes([0x03, len(encoded)]) + encoded
        writer.write(bytes([0x05, 0x01, 0x00]) + addr + struct.pack('!H', port))
        await writer.drain()
        ver, rep, _, atyp = await asyncio.wait_for(reader.readexactly(4), CONNECT_TIMEOUT)
        if ver != 5 or rep != 0:
            raise ValueError('proxy-refused-%d' % rep)
        if atyp == 1:
            await asyncio.wait_for(reader.readexactly(4 + 2), CONNECT_TIMEOUT)
        elif atyp == 4:
            await asyncio.wait_for(reader.readexactly(16 + 2), CONNECT_TIMEOUT)
        elif atyp == 3:
            alen = (await asyncio.wait_for(reader.readexactly(1), CONNECT_TIMEOUT))[0]
            await asyncio.wait_for(reader.readexactly(alen + 2), CONNECT_TIMEOUT)
        else:
            raise ValueError('proxy-bad-response')
        return reader, writer
    except Exception:
        streams.close(writer)
        raise


async def _dial_direct(host, port):
    loop = asyncio.get_running_loop()
    try:
        infos = await asyncio.wait_for(
            loop.getaddrinfo(host, port, type=socket.SOCK_STREAM), CONNECT_TIMEOUT)
    except (OSError, asyncio.TimeoutError):
        raise ValueError('dns-failed') from None
    addrs = []
    for family, socktype, proto, _, sockaddr in infos:
        ip_str = sockaddr[0]
        try:
            ip_obj = ipaddress.ip_address(ip_str.split('%', 1)[0])
        except ValueError:
            continue
        if _is_forbidden_ip(ip_obj):
            raise ValueError('target-forbidden')
        addrs.append((family, sockaddr))
    if not addrs:
        raise ValueError('dns-failed')
    last_err = None
    for family, sockaddr in addrs:
        try:
            return await asyncio.wait_for(
                asyncio.open_connection(sockaddr[0], sockaddr[1], family=family), CONNECT_TIMEOUT)
        except (OSError, asyncio.TimeoutError) as err:
            last_err = err
    raise ValueError('connect-failed') from last_err


async def dial(proxy, host, port):
    if proxy['scheme'] == 'direct':
        return await _dial_direct(host, port)
    if proxy['scheme'] in ('http', 'https'):
        return await _dial_http_proxy(proxy, host, port)
    return await _dial_socks5_proxy(proxy, host, port)


class EgressServer:
    def __init__(self, sock_path, proxy_path, allowed_uid, group_gid=None, mode=0o660):
        self.sock_path = str(sock_path)
        self.proxy_path = str(proxy_path)
        self.allowed_uid = int(allowed_uid)
        self.group_gid = group_gid
        self.mode = mode
        self.server = None

    def load_proxy(self):
        try:
            raw = open(self.proxy_path, 'r', encoding='utf-8').read().strip()
        except OSError:
            raise ValueError('no-proxy') from None
        return parse_proxy(raw, allow_direct=True)

    async def start(self):
        if os.path.exists(self.sock_path):
            os.unlink(self.sock_path)
        self.server = await asyncio.start_unix_server(self._client, path=self.sock_path)
        os.chmod(self.sock_path, self.mode)
        if self.group_gid is not None:
            os.chown(self.sock_path, -1, self.group_gid)

    async def _client(self, reader, writer):
        try:
            sock = writer.get_extra_info('socket')
            size = struct.calcsize('3i')
            peer_uid = struct.unpack('3i', sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, size))[1]
            if peer_uid != self.allowed_uid:
                return
            line = await asyncio.wait_for(reader.readline(), 30)
            if not line:
                return
            try:
                host, port = _parse_connect_line(line)
                proxy = self.load_proxy()
                up_reader, up_writer = await dial(proxy, host, port)
            except ValueError as err:
                reason = re.sub(r'[^a-z0-9-]', '-', str(err).lower())[:40] or 'egress-refused'
                writer.write(('ERR %s\n' % reason).encode('ascii'))
                await writer.drain()
                return
            writer.write(b'OK\n')
            await writer.drain()
            await streams.bridge((up_reader, up_writer), (reader, writer))
        except (OSError, asyncio.TimeoutError):
            pass
        finally:
            streams.close(writer)


async def _serve(name):
    check_name(name)
    sock = egress_sock(name)
    sock.parent.mkdir(parents=True, exist_ok=True)
    target_uid = uid_of(env_user(name))
    target_gid = gid_of(env_user(name))
    server = EgressServer(sock, proxy_file(name), target_uid, group_gid=target_gid)
    await server.start()
    log('egress', 'environment %s listening on %s' % (name, sock))
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    await stop.wait()
    if server.server is not None:
        server.server.close()
        await server.server.wait_closed()


def main(name):
    asyncio.run(_serve(name))
