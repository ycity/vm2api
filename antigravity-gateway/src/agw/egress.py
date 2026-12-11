"""Per-environment egress process: the only component that knows this environment's proxy.

It runs in the host network namespace under the environment's egress user and accepts exactly one
thing on a Unix socket: a line `CONNECT host:port`. Each line becomes one tunnel through this
environment's proxy. Targets are handed to the proxy by name, so no DNS happens here or inside the
environment. Nothing about the proxy — its address, its credentials — is ever logged or returned;
failures come back as one of the fixed reasons in DialError."""
import asyncio
import base64
import os
import re
import ssl
import struct
from urllib.parse import unquote, urlsplit

from . import streams
from .common import egress_sock, log, proxy_file

TARGET_RE = re.compile(r'^(?=.{1,253}$)[A-Za-z0-9._\-]+$')
MAX_LINE = 512
DIAL_TIMEOUT = 30
DEFAULT_PORTS = {'socks5': 1080, 'http': 80, 'https': 443}


class DialError(Exception):
    """A fixed reason code; never carries anything learned from the proxy."""


def parse_proxy(text):
    try:
        parts = urlsplit(text.strip())
        scheme = parts.scheme.lower()
        if scheme == 'socks5h':
            scheme = 'socks5'
        if scheme not in DEFAULT_PORTS or not parts.hostname:
            raise ValueError('unsupported scheme or missing host')
        port = parts.port if parts.port is not None else DEFAULT_PORTS[scheme]
        username = unquote(parts.username) if parts.username is not None else None
        password = unquote(parts.password) if parts.password is not None else ''
    except ValueError:
        raise ValueError('proxy must be given as socks5h://[user:pass@]host:port or http://[user:pass@]host:port') from None
    if parts.path not in ('', '/') or parts.query or parts.fragment:
        raise ValueError('proxy address must not have a path, query or fragment')
    if not 0 < port < 65536 or (username is not None and (len(username.encode()) > 255 or len(password.encode()) > 255)):
        raise ValueError('proxy port or credentials have an invalid length')
    return {'scheme': scheme, 'host': parts.hostname, 'port': port, 'username': username, 'password': password}


def load_proxy(name):
    return parse_proxy(proxy_file(name).read_text())


def split_target(text):
    if text.startswith('['):
        host, separator, rest = text[1:].partition(']')
        if not separator or not rest.startswith(':'):
            raise DialError('bad-target')
        port = rest[1:]
    else:
        host, _, port = text.rpartition(':')
    if not host or not port.isdigit() or not 0 < int(port) < 65536:
        raise DialError('bad-target')
    if not (TARGET_RE.match(host) or re.match(r'^[0-9A-Fa-f:.%]+$', host)):
        raise DialError('bad-target')
    return host, int(port)


async def _socks5(proxy, host, port):
    writer = None
    try:
        reader, writer = await asyncio.open_connection(proxy['host'], proxy['port'])
        # Always send the target as a domain name: the proxy resolves it, never this host.
        target = host
        if len(target.encode('idna')) > 255:
            raise DialError('bad-target')
        if proxy['username'] is None:
            greeting = b'\x05\x01\x00'
        else:
            greeting = b'\x05\x02\x00\x02'
        writer.write(greeting)
        await writer.drain()
        version, method = await reader.readexactly(2)
        if version != 5:
            raise DialError('proxy-protocol')
        if method == 0x02:
            user = proxy['username'].encode()
            secret = proxy['password'].encode()
            writer.write(b'\x01' + bytes([len(user)]) + user + bytes([len(secret)]) + secret)
            await writer.drain()
            version, status = await reader.readexactly(2)
            if version != 1 or status != 0:
                raise DialError('proxy-auth-failed')
        elif method != 0x00:
            raise DialError('proxy-auth-required' if method == 0xFF else 'proxy-no-acceptable-method')
        name = target.encode('idna')
        writer.write(b'\x05\x01\x00\x03' + bytes([len(name)]) + name + struct.pack('!H', port))
        await writer.drain()
        version, reply, _, kind = await reader.readexactly(4)
        if kind == 1:
            await reader.readexactly(4)
        elif kind == 4:
            await reader.readexactly(16)
        elif kind == 3:
            await reader.readexactly((await reader.readexactly(1))[0])
        await reader.readexactly(2)
        if reply != 0:
            raise DialError({1: 'proxy-general-failure', 2: 'proxy-not-allowed', 3: 'proxy-network-unreachable',
                             4: 'proxy-host-unreachable', 5: 'proxy-connection-refused', 6: 'proxy-ttl-expired',
                             7: 'proxy-command-unsupported', 8: 'proxy-address-type-unsupported'}.get(reply, 'proxy-refused'))
        return reader, writer
    except DialError:
        streams.close(writer)
        raise
    except (asyncio.IncompleteReadError, asyncio.LimitOverrunError):
        streams.close(writer)
        raise DialError('proxy-closed') from None
    except (OSError, ValueError) as problem:
        streams.close(writer)
        if isinstance(problem, UnicodeError):
            raise DialError('bad-target') from None
        raise DialError('proxy-unreachable') from None
    except BaseException:
        streams.close(writer)
        raise


async def _http_connect(proxy, host, port):
    writer = None
    try:
        if proxy['scheme'] == 'https':
            reader, writer = await asyncio.open_connection(proxy['host'], proxy['port'], ssl=ssl.create_default_context())
        else:
            reader, writer = await asyncio.open_connection(proxy['host'], proxy['port'])
        target = '[%s]:%d' % (host, port) if ':' in host else '%s:%d' % (host, port)
        request = ['CONNECT %s HTTP/1.1' % target, 'Host: %s' % target, 'Proxy-Connection: keep-alive']
        if proxy['username'] is not None:
            token = base64.b64encode(('%s:%s' % (proxy['username'], proxy['password'])).encode()).decode()
            request.append('Proxy-Authorization: Basic %s' % token)
        writer.write(('\r\n'.join(request) + '\r\n\r\n').encode('ascii'))
        await writer.drain()
        head = b''
        while b'\r\n\r\n' not in head:
            chunk = await reader.read(4096)
            if not chunk:
                raise DialError('proxy-closed')
            head += chunk
            if len(head) > 16384:
                raise DialError('proxy-protocol')
        head, _, rest = head.partition(b'\r\n\r\n')
        fields = head.split(b'\r\n')[0].split()
        status = int(fields[1]) if len(fields) > 1 and fields[1].isdigit() else 0
        if status != 200:
            if status in (407,):
                raise DialError('proxy-auth-failed')
            if status in (403,):
                raise DialError('proxy-not-allowed')
            if status in (502, 503, 504):
                raise DialError('proxy-target-unreachable')
            raise DialError('proxy-refused')
        return streams.PrefixedReader(reader, rest), writer
    except DialError:
        streams.close(writer)
        raise
    except (OSError, ValueError) as problem:
        streams.close(writer)
        if isinstance(problem, ssl.SSLError):
            raise DialError('proxy-tls') from None
        raise DialError('proxy-unreachable') from None
    except BaseException:
        streams.close(writer)
        raise


async def dial(proxy, host, port):
    if proxy['scheme'] == 'socks5':
        return await _socks5(proxy, host, port)
    return await _http_connect(proxy, host, port)


async def _client(reader, writer, proxy):
    target = '?'
    upstream = None
    try:
        line = await asyncio.wait_for(reader.readline(), 30)
        fields = line[:MAX_LINE].decode('ascii', 'replace').split()
        if line.endswith(b'\n') and len(fields) == 2 and fields[0] == 'CONNECT':
            host, port = split_target(fields[1])
            target = '%s:%d' % (host, port)
            upstream_reader, upstream = await asyncio.wait_for(dial(proxy, host, port), DIAL_TIMEOUT)
            writer.write(b'OK\n')
            await writer.drain()
            log('egress', 'open %s' % target)
            await streams.bridge((upstream_reader, upstream), (reader, writer))
            log('egress', 'close %s' % target)
            return
        reason = 'bad-request'
    except DialError as problem:
        reason = str(problem)
    except (OSError, asyncio.TimeoutError) as problem:
        reason = 'unreachable' if isinstance(problem, asyncio.TimeoutError) else type(problem).__name__
    log('egress', 'refused %s: %s' % (target, reason))
    try:
        writer.write(('ERR %s\n' % reason).encode('ascii'))
        await writer.drain()
    except OSError:
        pass
    finally:
        streams.close(writer)
        streams.close(upstream)


async def serve(name):
    proxy = load_proxy(name)
    path = egress_sock(name)
    path.unlink(missing_ok=True)
    server = await asyncio.start_unix_server(lambda reader, writer: _client(reader, writer, proxy), path=str(path))
    os.chmod(path, 0o620)
    log('egress', 'ready for environment %s (proxy scheme %s)' % (name, proxy['scheme']))
    async with server:
        await server.serve_forever()


def main(name):
    asyncio.run(serve(name))
