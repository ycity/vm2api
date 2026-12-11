"""Throwaway test proxy for checking the egress chain: HTTP CONNECT and SOCKS5 on loopback.

Usage: testproxy.py <http-port> <socks-port> <user> <password> <log-file>
Every tunnel request is logged as `<scheme> <auth-ok|auth-failed|no-auth-offered> <target|->`; passwords are never logged."""
import asyncio
import base64
import struct
import sys

HTTP_PORT, SOCKS_PORT = int(sys.argv[1]), int(sys.argv[2])
USER, PASSWORD, LOG = sys.argv[3], sys.argv[4], sys.argv[5]


def record(scheme, state, target='-'):
    with open(LOG, 'a') as handle:
        handle.write('%s %s %s\n' % (scheme, state, target))


async def pipe(reader, writer):
    try:
        while True:
            data = await reader.read(65536)
            if not data:
                break
            writer.write(data)
            await writer.drain()
    except OSError:
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def connect(target, reader, writer, accept, refuse):
    """Open the tunnel, tell the client, then carry bytes both ways."""
    host, _, port = target.rpartition(':')
    try:
        upstream_reader, upstream_writer = await asyncio.open_connection(host, int(port))
    except OSError:
        refuse()
        return
    accept()
    try:
        await asyncio.gather(pipe(reader, upstream_writer), pipe(upstream_reader, writer))
    finally:
        try:
            upstream_writer.close()
        except Exception:
            pass


async def http(reader, writer):
    try:
        head = b''
        while b'\r\n\r\n' not in head:
            chunk = await asyncio.wait_for(reader.read(4096), 30)
            if not chunk:
                return
            head += chunk
        lines = head.decode('latin-1').split('\r\n')
        fields = lines[0].split()
        expected = 'Basic ' + base64.b64encode(('%s:%s' % (USER, PASSWORD)).encode()).decode()
        supplied = [line.split(':', 1)[1].strip() for line in lines[1:] if line.lower().startswith('proxy-authorization:')]
        if len(fields) != 3 or fields[0].upper() != 'CONNECT':
            writer.write(b'HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n')
            await writer.drain()
            return
        if not supplied or supplied[0] != expected:
            record('http', 'no-auth-offered' if not supplied else 'auth-failed', fields[1])
            writer.write(b'HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic realm="x"\r\nContent-Length: 0\r\n\r\n')
            await writer.drain()
            return
        record('http', 'auth-ok', fields[1])

        def accept():
            writer.write(b'HTTP/1.1 200 Connection Established\r\n\r\n')

        def refuse():
            writer.write(b'HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n')

        await connect(fields[1], reader, writer, accept, refuse)
    except (OSError, asyncio.TimeoutError, ValueError, IndexError):
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def socks(reader, writer):
    try:
        version, count = await reader.readexactly(2)
        methods = await reader.readexactly(count)
        if version != 5 or 2 not in methods:
            record('socks', 'no-auth-offered')
            writer.write(b'\x05\xFF')
            await writer.drain()
            return
        writer.write(b'\x05\x02')
        await writer.drain()
        version, length = await reader.readexactly(2)
        user = await reader.readexactly(length)
        length = (await reader.readexactly(1))[0]
        password = await reader.readexactly(length)
        if version != 1 or user.decode() != USER or password.decode() != PASSWORD:
            record('socks', 'auth-failed')
            writer.write(b'\x01\x01')
            await writer.drain()
            return
        writer.write(b'\x01\x00')
        await writer.drain()
        version, command, _, kind = await reader.readexactly(4)
        if kind == 1:
            host = '.'.join(str(part) for part in await reader.readexactly(4))
        elif kind == 3:
            host = (await reader.readexactly((await reader.readexactly(1))[0])).decode()
        else:
            record('socks', 'auth-ok', 'unsupported-address-type')
            writer.write(b'\x05\x08\x00\x01\x00\x00\x00\x00\x00\x00')
            await writer.drain()
            return
        port = struct.unpack('!H', await reader.readexactly(2))[0]
        target = '%s:%d' % (host, port)
        record('socks', 'auth-ok', target)
        upstream_reader, upstream_writer = await asyncio.open_connection(host, port)
        writer.write(b'\x05\x00\x00\x01\x00\x00\x00\x00\x00\x00')
        await writer.drain()
        await asyncio.gather(pipe(reader, upstream_writer), pipe(upstream_reader, writer))
    except (OSError, asyncio.IncompleteReadError, ValueError):
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def main():
    http_server = await asyncio.start_server(http, '127.0.0.1', HTTP_PORT)
    socks_server = await asyncio.start_server(socks, '127.0.0.1', SOCKS_PORT)
    print('test proxy listening on 127.0.0.1:%d (http) and 127.0.0.1:%d (socks5)' % (HTTP_PORT, SOCKS_PORT), flush=True)
    async with http_server, socks_server:
        await asyncio.Event().wait()


asyncio.run(main())
