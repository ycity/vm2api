"""`cgw vm2api`: inspect and verify codex-gateway's Codex ABI 2 host socket for vm2api.

    cgw vm2api status                 show health & accounts currently registered by vm2api
    cgw vm2api check [--source DIR]   verify the gateway answers ABI 2 on its socket, the vm2api
                                      container sees `/opt/vm2api/vms/run/codex-shared-kernel.sock`,
                                      and vm2api's own Codex client matches the ABI 2 contract.
    cgw vm2api check --dump           print the raw contract measurement JSON."""
import http.client
import json
import socket
import subprocess
import sys
from pathlib import Path

from .common import VM2API_SOCK, VM2API_TOKEN

HERE = Path(__file__).resolve().parent
PROBE = HERE / 'vmhost_contract.mjs'
VM2API_DIR = Path('/opt/vm2api')
CONTAINER_ROOT = '/opt/vm2api'
CONTAINER_SOCKET = '/opt/vm2api/vms/run/codex-shared-kernel.sock'

EXPECTED_PROBE = {
    'paths.socket': CONTAINER_SOCKET,
    'probe.healthOk': True,
    'probe.describeAbi2': True,
    'probe.reconcileOk': True,
    'probe.listedCount': 1,
    'probe.importOk': True,
    'probe.streamOk': True,
    'probe.tokenHeaderSent': True,
}


class _Unix(http.client.HTTPConnection):
    def __init__(self, path, timeout=15):
        super().__init__('localhost', timeout=timeout)
        self.target = str(path)

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.target)


def _read_token(token_path=VM2API_TOKEN):
    try:
        return Path(token_path).read_text(encoding='utf-8').strip()
    except OSError:
        return ''


def ask(method, path, body=None, target=VM2API_SOCK, token_path=VM2API_TOKEN, timeout=15):
    conn = _Unix(target, timeout)
    headers = {'Content-Type': 'application/json'}
    tok = _read_token(token_path)
    if tok:
        headers['x-kin-internal-token'] = tok
    try:
        conn.request(method, path, body=json.dumps(body).encode('utf-8') if body is not None else None, headers=headers)
        resp = conn.getresponse()
        data = resp.read()
    finally:
        conn.close()
    try:
        return resp.status, json.loads(data) if data else None
    except ValueError:
        return resp.status, None


def status():
    code, health = ask('GET', '/internal/health')
    if code != 200 or not isinstance(health, dict):
        raise SystemExit('codex-gateway is not answering on %s (HTTP %s)' % (VM2API_SOCK, code))
    _, listed = ask('GET', '/internal/v1/accounts')
    accounts = (listed or {}).get('accounts') or []
    print('codex-gateway ABI %s (%s), registry=%s, accounts=%d' % (
        health.get('abi'), health.get('worker_version'), health.get('registry_state'), len(accounts)))
    print('socket %s; vm2api container sees it as %s' % (VM2API_SOCK, CONTAINER_SOCKET))
    if not accounts:
        print('no GPT accounts registered by vm2api yet')
        return
    print('%-24s %-18s %-6s %-6s %-8s %s' % ('vm2api ref', 'env', 'gen', 'cred', 'proxy', 'state'))
    for row in accounts:
        print('%-24s %-18s %-6s %-6s %-8s %s' % (
            str(row.get('ref'))[:24], str(row.get('env_name'))[:18], row.get('env_generation'),
            row.get('credential_generation'), 'ok' if row.get('proxy_ok') else 'none', row.get('state')))


def _env_value(name, default=None):
    path = VM2API_DIR / '.env'
    if not path.is_file():
        return default
    for line in path.read_text(encoding='utf-8').splitlines():
        if line.startswith(name + '='):
            return line.split('=', 1)[1].strip().strip('"').strip("'") or default
    return default


def _tool(*args, stdin=None, timeout=120):
    try:
        done = subprocess.run(args, input=stdin, capture_output=True, text=True, timeout=timeout)
    except (OSError, subprocess.TimeoutExpired) as err:
        return None, str(err)[:200]
    return done.returncode, (done.stdout or '') + (done.stderr or '')


def _container():
    name = _env_value('VM2API_CONTAINER_NAME', 'vm2api')
    code, out = _tool('docker', 'ps', '--filter', 'name=^/%s$' % name, '--format', '{{.ID}}')
    return (out.strip().splitlines() or [None])[0] if code == 0 else None


def measure(source=None, container=None, live=None, token=None):
    extra = []
    if live:
        extra += ['--live', str(live)]
    if token:
        extra += ['--token', str(token)]
    if source:
        code, out = _tool('node', str(PROBE), str(source), *extra)
    elif container:
        code, out = _tool('docker', 'exec', '-i', container, 'node', '--input-type=module', '-',
                          CONTAINER_ROOT, *extra, stdin=PROBE.read_text(encoding='utf-8'))
    else:
        return None, 'no control-plane container was found'
    if code != 0:
        return None, out.strip()[-500:]
    try:
        return json.loads(out), None
    except ValueError:
        return None, 'probe did not print JSON: ' + out.strip()[-200:]


def _is_nodeless_container_error(detail):
    text = str(detail or '')
    return ('不含 Node.js' in text) or ('node: not found' in text) or ('No such file or directory' in text and 'node' in text)


def _at(obj, dotted):
    cur = obj
    for key in dotted.split('.'):
        if not isinstance(cur, dict) or key not in cur:
            return None, False
        cur = cur[key]
    return cur, True


def differences(expected, facts):
    for key, wanted in expected.items():
        got, ok = _at(facts, key)
        if not ok or got != wanted:
            yield key, got


def check(source=None, dump=False):
    good, bad = 0, 0

    def say(ok, what, detail=None):
        nonlocal good, bad
        good, bad = good + int(bool(ok)), bad + int(not ok)
        print('%s  %s%s' % ('PASS' if ok else 'FAIL', what, (': ' + str(detail)) if (detail and not ok) else ''))

    code, health = ask('GET', '/internal/health', timeout=10)
    say(code == 200 and isinstance(health, dict) and health.get('abi') == 2,
        'codex-gateway answers ABI 2 on %s' % VM2API_SOCK, 'HTTP %s' % code)

    code_d, desc = ask('GET', '/internal/v1/describe', timeout=10)
    say(code_d == 200 and isinstance(desc, dict) and 'multi_account' in (desc.get('capabilities') or []),
        'codex-gateway advertises multi_account capability', 'HTTP %s' % code_d)

    container = _container()
    if container is None:
        say(False, 'vm2api control-plane container is running',
            'no container named %s' % _env_value('VM2API_CONTAINER_NAME', 'vm2api'))
    else:
        rc, out = _tool('docker', 'exec', container, 'sh', '-c', 'test -S "%s" && test -r "%s"' % (
            CONTAINER_SOCKET, '/opt/vm2api/vms/run/codex-shared-kernel.token'))
        say(rc == 0, 'vm2api container sees codex-shared-kernel.sock and token', out.strip()[-200:] or 'missing')
        rc_k, out_k = _tool(
            'docker', 'exec', container, 'sh', '-c',
            'for p in /proc/[0-9]*; do [ "$p" = "/proc/$$" ] && continue; '
            'tr "\\0" " " < "$p/cmdline" 2>/dev/null | grep -q "[k]in-codex-kernel" && echo "$p"; done; true',
        )
        say(rc_k == 0 and not out_k.strip(),
            'vm2api container has 0 stock kin-codex-kernel processes running',
            out_k.strip()[:200])

    facts, err = measure(source=source, container=container)
    if facts is None:
        if source is None and container is not None and _is_nodeless_container_error(err):
            print('SKIP  vm2api legacy Node.js ABI 2 probe: pure-Rust container has no Node.js (pass --source DIR on a Node checkout to run it)')
        else:
            say(False, 'vm2api Codex ABI 2 client contract measured', err)
    else:
        if dump:
            print(json.dumps(facts, indent=2, sort_keys=True))
        diffs = list(differences(EXPECTED_PROBE, facts))
        for key, got in diffs:
            say(False, 'vm2api Codex ABI 2 contract matches', '%s is %r' % (key, got))
        say(not diffs, 'vm2api Codex ABI 2 client contract matches (%d facts)' % len(EXPECTED_PROBE))

    print('\n%d passed, %d failed' % (good, bad))
    return 0 if bad == 0 else 1
