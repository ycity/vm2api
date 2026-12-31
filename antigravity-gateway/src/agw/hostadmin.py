"""The privileged helper of the gateway: one root process per request, started by systemd socket activation.

The gateway itself runs under its own account and can reach the environments' sockets and nothing
else. Creating or deleting an environment, changing its proxy, starting or stopping it: each needs
root, so the gateway asks for it here, one line of JSON on the helper's socket, and gets one line
back. The helper does only what is asked for in that line, each time checked again, and exits: nothing
privileged stays behind. It reuses `envs`, the same code `agw env create` and `agw env proxy` run.

    {"op": "create", "name": ..., "proxy_url": ..., "max_workers": 2, "identity": {...}, "panel": {...}}
    {"op": "remove", "name": ...}
    {"op": "proxy", "name": ..., "proxy_url": ..., "proxy_id": ..., "proxy_sha256": ...}
    {"op": "enabled", "name": ..., "enabled": true | false}
    {"op": "restart", "name": ...}
    {"op": "workers", "name": ..., "max_workers": 3, "restart": false}
    {"op": "record", "name": ..., ...what vm2api is to be told...}

    -> {"ok": true, "result": {...}}  |  {"ok": false, "error": "...", ...what is still known despite the failure}

Started as `python3 -I -B run.py hostadmin`; stdin and stdout are the connection. `tests/test_vmhost.py`
drives `handle()` with `envs` replaced, so that nothing here needs root to be tested."""
import contextlib
import io
import json
import sys

from . import envs


class Refused(Exception):
    """A refusal, with whatever is still worth knowing afterwards."""

    def __init__(self, message, **known):
        super().__init__(message)
        self.known = known


def _name(request):
    name = str(request.get('name') or '')
    if not envs.is_valid_name(name):
        raise ValueError('no valid environment name was given')
    return name


def _text(request, key, limit):
    value = request.get(key)
    if value is None:
        return None
    if not isinstance(value, str) or len(value) > limit or any(ord(char) < 32 for char in value):
        raise ValueError('%s is not a short single-line text' % key)
    return value


def run(op, request, env):
    """One operation on `env`, the module that does the work. Prints a line about it, as `agw` would."""
    name = _name(request)
    if op == 'create':
        panel, identity, workers = request.get('panel'), request.get('identity'), request.get('max_workers')
        if not isinstance(panel, dict):
            raise ValueError('what vm2api sent for this environment is missing')
        env.create(name, str(request.get('proxy_url') or ''), start=True, panel=panel,
                   identity=identity if isinstance(identity, dict) else None,
                   max_workers=int(workers) if isinstance(workers, int) and not isinstance(workers, bool) else 0)
        return {'name': name}
    if op == 'remove':
        if name in env.load_registry()['envs']:
            env.remove(name, yes=True)
        return {'name': name}
    if op == 'proxy':
        path = env.proxy_file(name)
        # Read before anything changes: a failure must still be able to say what the environment used.
        previous = path.read_text().strip() if path.exists() else None
        try:
            env.set_proxy(name, str(request.get('proxy_url') or ''),
                          panel={'proxy_id': _text(request, 'proxy_id', 64), 'proxy_sha256': _text(request, 'proxy_sha256', 64)})
        except SystemExit as problem:
            raise Refused(str(problem) or 'refused', previous=previous) from None
        return {'previous': previous}
    if op == 'enabled':
        env.set_enabled(name, bool(request.get('enabled', True)))
        return {'name': name, 'enabled': bool(request.get('enabled', True))}
    if op == 'restart':
        env.restart(name)
        return {'name': name}
    if op == 'workers':
        limit = request.get('max_workers')
        if not isinstance(limit, int) or isinstance(limit, bool) or not 1 <= limit <= 128:
            raise ValueError('max_workers must be a whole number from 1 to 128')
        env.set_workers(name, limit, restart=bool(request.get('restart')))
        return {'name': name, 'max_workers': limit}
    if op == 'record':
        fields = {key: _text(request, key, limit) for key, limit in (('proxy_id', 64), ('proxy_sha256', 64), ('email', 254))}
        fields['signed_in_at'] = _text(request, 'signed_in_at', 40)
        fields = {key: value for key, value in fields.items() if value}
        for flag in ('telemetry', 'concurrency_override', 'max_sessions_override'):
            if isinstance(request.get(flag), bool):
                fields[flag] = request[flag]
        if 'max_sessions' in request and request['max_sessions'] is not None:
            ms = request['max_sessions']
            if not isinstance(ms, int) or isinstance(ms, bool) or not 1 <= ms <= 256:
                raise ValueError('max_sessions must be a whole number from 1 to 256')
            fields['max_sessions'] = ms
        if fields:
            env.vm2api_patch(name, **fields)
        if isinstance(request.get('identity'), dict):
            env.store_identity(name, request['identity'])
        return {'name': name}
    raise ValueError('unknown helper operation %r' % op)


def handle(request, env=None):
    """Run one request and return the answer as it goes back on the socket."""
    op = str(request.get('op') or '') if isinstance(request, dict) else ''
    env, told = env or envs, io.StringIO()
    try:
        with contextlib.redirect_stdout(told):
            result = run(op, request, env)
        answer = {'ok': True, 'result': result}
    except Refused as problem:
        answer = dict(problem.known, ok=False, error=str(problem)[:400])
    except SystemExit as problem:            # how `envs` refuses: a message, and a non-zero exit
        answer = {'ok': False, 'error': (str(problem) or 'refused')[:400]}
    except (RuntimeError, OSError, ValueError) as problem:
        answer = {'ok': False, 'error': ('%s: %s' % (type(problem).__name__, problem))[:400]}
    said = told.getvalue().strip()
    if said:
        # What the operation printed is for the journal, never for the socket.
        print(said[-2000:], file=sys.stderr)
    return answer


def main():
    """The whole life of one helper process: one request in, one answer out."""
    line = sys.stdin.buffer.readline(1024 * 1024)
    try:
        request = json.loads(line or b'{}')
    except ValueError:
        request = None
    answer = handle(request) if isinstance(request, dict) else {'ok': False, 'error': 'the request is not JSON'}
    sys.stdout.buffer.write(json.dumps(answer, ensure_ascii=False).encode() + b'\n')
    sys.stdout.buffer.flush()
