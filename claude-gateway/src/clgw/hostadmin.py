"""Root-only socket-activated privileged helper (`claude-hostadmin@.service`).

Accepts exactly one JSON request line per connection from `claude-gw` or `root` (verified via
SO_PEERCRED), runs the requested `envs` operation, and writes one JSON response line."""
import json
import os
import socket
import struct
import sys

from . import envs
from .common import GW_USER, uid_of

MAX_REQUEST = 1024 * 1024


def _allowed_uids():
    uids = {0}
    try:
        uids.add(uid_of(GW_USER))
    except KeyError:
        pass
    return uids


def _peer_uid(fd):
    sock = socket.fromfd(fd, socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        size = struct.calcsize('3i')
        return struct.unpack('3i', sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, size))[1]
    finally:
        sock.close()


def handle(req):
    op = req.get('op')
    if op == 'create':
        return envs.create(
            req['name'],
            req.get('proxy_url', ''),
            max_workers=req.get('max_workers'),
            memory_max=req.get('memory_max'),
            cpu_quota=req.get('cpu_quota'),
            allow_direct=bool(req.get('allow_direct', False)),
            enabled=req.get('enabled', True),
            timezone=req.get('timezone'),
        )
    if op == 'update':
        return envs.update(
            req['name'],
            proxy_url=req.get('proxy_url'),
            allow_direct=bool(req.get('allow_direct', False)),
            max_workers=req.get('max_workers'),
            memory_max=req.get('memory_max'),
            cpu_quota=req.get('cpu_quota'),
            enabled=req.get('enabled'),
            timezone=req.get('timezone'),
            force_units=bool(req.get('force_units', False)),
        )
    if op == 'ensure':
        return envs.ensure_account(
            req['name'],
            proxy_url=req.get('proxy_url'),
            max_workers=req.get('max_workers'),
            memory_max=req.get('memory_max'),
            cpu_quota=req.get('cpu_quota'),
            timezone=req.get('timezone'),
            credentials=req.get('credentials'),
            enabled=req.get('enabled', True),
            allow_direct=bool(req.get('allow_direct', False)),
        )
    if op == 'sync_credentials':
        return envs.sync_credentials(req['name'], req.get('credentials'))
    if op == 'wipe_credentials':
        return envs.wipe_credentials(req['name'])
    if op == 'remove':
        envs.remove(req['name'])
        return {'removed': True, 'name': req['name']}
    if op in ('enable', 'disable', 'restart'):
        envs.control(req['name'], op)
        return {'ok': True, 'name': req['name'], 'action': op}
    if op == 'list':
        return {'envs': envs.listing()}
    raise ValueError('unsupported hostadmin op: %r' % op)


def main():
    try:
        peer = _peer_uid(0)
    except OSError:
        sys.exit(1)
    if peer not in _allowed_uids():
        sys.exit(1)
    raw = b''
    while len(raw) < MAX_REQUEST:
        chunk = os.read(0, 65536)
        if not chunk:
            break
        raw += chunk
        if b'\n' in raw:
            break
    try:
        req = json.loads(raw.decode('utf-8'))
        if not isinstance(req, dict):
            raise ValueError('request must be a JSON object')
        result = handle(req)
        reply = {'ok': True, 'result': result}
    except Exception as err:
        reply = {'ok': False, 'error': str(err)[:400]}
    out = (json.dumps(reply, ensure_ascii=False) + '\n').encode('utf-8')
    os.write(1, out)
