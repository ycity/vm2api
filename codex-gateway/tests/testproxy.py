#!/usr/bin/env python3
"""Minimal HTTP CONNECT + SOCKS5 test proxy for codex-gateway unit and host self-tests."""
import argparse
import asyncio
import base64
import ipaddress
import struct


async def _pipe(r, w):
    try:
        while True:
            data = await r.read(65536)
            if not data:
                break
            w.write(data)
            await w.drain()
    except OSError:
        pass
    finally:
        try:
            if w.can_write_eof():
                w.write_eof()
        except OSError:
            pass


async def _bridge(a, b):
    t = asyncio.create_task(_pipe(a[0], b[1]))
    try:
        await _pipe(b[0], a[1])
        await t
    finally:
        t.cancel()
        for w in (a[1], b[1]):
            try:
                w.close()
            except Exception:
                pass


async def handle_client(reader, writer, expected_auth=None):
    try:
        first = await asyncio.wait_for(reader.readexactly(1), 15)
        if first == b'\x05':
            # SOCKS5
            n = (await reader.readexactly(1))[0]
            methods = await reader.readexactly(n)
            if expected_auth:
                if 2 not in methods:
                    writer.write(b'\x05\xff')
                    await writer.drain()
                    return
                writer.write(b'\x05\x02')
                await writer.drain()
                ver = (await reader.readexactly(1))[0]
                ulen = (await reader.readexactly(1))[0]
                user = (await reader.readexactly(ulen)).decode('utf-8', 'replace')
                plen = (await reader.readexactly(1))[0]
                pwd = (await reader.readexactly(plen)).decode('utf-8', 'replace')
                if ver != 1 or (user, pwd) != expected_auth:
                    writer.write(b'\x01\x01')
                    await writer.drain()
                    return
                writer.write(b'\x01\x00')
                await writer.drain()
            else:
                writer.write(b'\x05\x00')
                await writer.drain()
            ver, cmd, _, atyp = await reader.readexactly(4)
            if ver != 5 or cmd != 1:
                writer.write(b'\x05\x07\x00\x01\x00\x00\x00\x00\x00\x00')
                await writer.drain()
                return
            if atyp == 1:
                host = str(ipaddress.IPv4Address(await reader.readexactly(4)))
            elif atyp == 4:
                host = str(ipaddress.IPv6Address(await reader.readexactly(16)))
            elif atyp == 3:
                ln = (await reader.readexactly(1))[0]
                host = (await reader.readexactly(ln)).decode('idna')
            else:
                return
            port = struct.unpack('!H', await reader.readexactly(2))[0]
            ur, uw = await asyncio.wait_for(asyncio.open_connection(host, port), 15)
            writer.write(b'\x05\x00\x00\x01\x00\x00\x00\x00\x00\x00')
            await writer.drain()
            await _bridge((ur, uw), (reader, writer))
        else:
            # HTTP CONNECT
            rest = await asyncio.wait_for(reader.readuntil(b'\r\n\r\n'), 15)
            head = (first + rest).decode('latin-1', 'replace')
            lines = head.split('\r\n')
            parts = lines[0].split()
            if len(parts) != 3 or parts[0].upper() != 'CONNECT':
                writer.write(b'HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\n\r\n')
                await writer.drain()
                return
            if expected_auth:
                hdr = ''
                for ln in lines[1:]:
                    if ln.lower().startswith('proxy-authorization:'):
                        hdr = ln.split(':', 1)[1].strip()
                        break
                wanted = 'Basic ' + base64.b64encode(('%s:%s' % expected_auth).encode('utf-8')).decode('ascii')
                if hdr != wanted:
                    writer.write(b'HTTP/1.1 407 Proxy Auth Required\r\nContent-Length: 0\r\n\r\n')
                    await writer.drain()
                    return
            target = parts[1]
            if target.startswith('['):
                host, _, p = target[1:].partition(']:')
            else:
                host, _, p = target.rpartition(':')
            ur, uw = await asyncio.wait_for(asyncio.open_connection(host, int(p)), 15)
            writer.write(b'HTTP/1.1 200 Connection Established\r\n\r\n')
            await writer.drain()
            await _bridge((ur, uw), (reader, writer))
    except Exception:
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def serve(host, port, user=None, password=None):
    auth = (user, password or '') if user else None
    srv = await asyncio.start_server(lambda r, w: handle_client(r, w, auth), host, port)
    async with srv:
        await srv.serve_forever()


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--host', default='127.0.0.1')
    p.add_argument('--port', type=int, required=True)
    p.add_argument('--user', default=None)
    p.add_argument('--password', default=None)
    args = p.parse_args()
    asyncio.run(serve(args.host, args.port, args.user, args.password))


if __name__ == '__main__':
    main()
