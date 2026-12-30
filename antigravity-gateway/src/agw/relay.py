"""In-environment relay: the only way out of an environment's private network namespace.

The CLI sees an ordinary HTTP CONNECT proxy and an ordinary SOCKS5 proxy on loopback. Every tunnel is
carried to this environment's egress process over a Unix socket, which in turn uses the environment's
proxy. The relay holds no credentials and decides nothing: it either gets a tunnel or passes back the
fixed reason it was refused."""
import asyncio
import ipaddress
import re
import struct

from . import streams
from .common import RELAY_HTTP_PORT, RELAY_SOCKS_PORT, egress_sock, log

EGRESS_TIMEOUT = 30
REASON_RE = re.compile(r'^[a-z0-9-]{1,40}$')


class DialError(Exception):
    pass


async def open_egress(path, host, port):
    """Ask the egress process for one tunnel. Returns both stream ends or raises DialError."""
    try:
        reader, writer = await asyncio.open_unix_connection(str(path))
    except OSError:
        raise DialError('egress-unavailable') from None
    try:
        writer.write(('CONNECT %s:%d\n' % (host, port)).encode('ascii'))
        await writer.drain()
        line = await asyncio.wait_for(reader.readline(), EGRESS_TIMEOUT)
    except asyncio.TimeoutError:
        streams.close(writer)
        raise DialError('egress-timeout') from None
    except OSError:
        streams.close(writer)
        raise DialError('egress-unavailable') from None
    if line == b'OK\n':
        return reader, writer
    streams.close(writer)
    reason = line[4:].decode('ascii', 'replace').strip()
    raise DialError(reason if line.startswith(b'ERR ') and REASON_RE.match(reason) else 'egress-refused')


async def _refuse(writer, payload):
    """Send a failure reply (text or bytes) and let the client read it before the socket closes."""
    try:
        writer.write(payload if isinstance(payload, bytes) else payload.encode('ascii'))
        await writer.drain()
    except OSError:
        pass


def _target(text):
    """`host:port` as sent in a CONNECT request line, with the optional brackets of an IPv6 literal."""
    host, separator, port = text[1:].partition(']')
    if not text.startswith('['):
        host, separator, port = text.rpartition(':')
    else:
        port = port[1:]
    if not separator or not port.isdigit() or not 0 < int(port) < 65536 or not host or len(host) > 253:
        raise DialError('bad-target')
    if not (re.match(r'^[A-Za-z0-9._\-]+$', host) or re.match(r'^[0-9A-Fa-f:.%]+$', host)):
        raise DialError('bad-target')
    return host, int(port)


async def _http(reader, writer, path):
    host = port = None
    try:
        try:
            head = await asyncio.wait_for(reader.readuntil(b'\r\n\r\n'), 60)
        except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, asyncio.TimeoutError):
            return
        fields = head.split(b'\r\n', 1)[0].decode('latin-1').split()
        if len(fields) != 3 or fields[0].upper() != 'CONNECT':
            await _refuse(writer, 'HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n')
            return
        host, port = _target(fields[1])
        upstream_reader, upstream = await open_egress(path, host, port)
        writer.write(b'HTTP/1.1 200 Connection Established\r\n\r\n')
        await writer.drain()
        await streams.bridge((upstream_reader, upstream), (reader, writer))
    except DialError as problem:
        await _refuse(writer, 'HTTP/1.1 502 Bad Gateway\r\nX-Agw-Reason: %s\r\nContent-Length: 0\r\nConnection: close\r\n\r\n' % problem)
        log('relay', 'http %s:%s refused: %s' % (host, port, problem))
    except OSError:
        pass
    finally:
        streams.close(writer)


SOCKS_FAILURE = b'\x05\x01\x00\x01\x00\x00\x00\x00\x00\x00'


async def _socks(reader, writer, path):
    host = port = None
    greeted = False
    try:
        version, count = await asyncio.wait_for(reader.readexactly(2), 60)
        methods = await reader.readexactly(count) if 0 < count < 16 else b''
        if version != 5 or 0 not in methods:
            writer.write(b'\x05\xFF')
            await writer.drain()
            return
        writer.write(b'\x05\x00')
        await writer.drain()
        greeted = True
        version, command, _, kind = await reader.readexactly(4)
        if version != 5:
            return
        if command != 1:
            raise DialError('command-not-supported')
        if kind == 1:
            host = str(ipaddress.IPv4Address(await reader.readexactly(4)))
        elif kind == 4:
            host = str(ipaddress.IPv6Address(await reader.readexactly(16)))
        elif kind == 3:
            length = (await reader.readexactly(1))[0]
            host = (await reader.readexactly(length)).decode('idna')
        else:
            raise DialError('address-type-not-supported')
        port = struct.unpack('!H', await reader.readexactly(2))[0]
        if not host or len(host) > 253 or not port:
            raise DialError('bad-target')
        upstream_reader, upstream = await open_egress(path, host, port)
        writer.write(b'\x05\x00\x00\x01\x00\x00\x00\x00\x00\x00')
        await writer.drain()
        await streams.bridge((upstream_reader, upstream), (reader, writer))
    except DialError as problem:
        if greeted:
            await _refuse(writer, SOCKS_FAILURE)
        log('relay', 'socks %s:%s refused: %s' % (host, port, problem))
    except (asyncio.IncompleteReadError, asyncio.LimitOverrunError, asyncio.TimeoutError, OSError, UnicodeError, ValueError):
        pass
    finally:
        streams.close(writer)


async def serve(name):
    path = egress_sock(name)
    active = set()

    def _spawn(coro_fn):
        def _done(task):
            active.discard(task)
            if task.cancelled():
                return
            exc = task.exception()
            if exc is not None:
                log('relay', 'connection task error: %s' % exc)

        def _cb(reader, writer):
            task = asyncio.create_task(coro_fn(reader, writer, path))
            active.add(task)
            task.add_done_callback(_done)
        return _cb

    servers = [
        await asyncio.start_server(_spawn(_http), '127.0.0.1', RELAY_HTTP_PORT),
        await asyncio.start_server(_spawn(_socks), '127.0.0.1', RELAY_SOCKS_PORT),
    ]
    log('relay', 'listening on 127.0.0.1:%d (http) and 127.0.0.1:%d (socks5)' % (RELAY_HTTP_PORT, RELAY_SOCKS_PORT))
    return servers
