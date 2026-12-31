"""The gateway as vm2api's Gemini host, against fake environments and a fake privileged helper.

Host only (needs Unix sockets), no root, nothing deployed:
    python3 -I -B test_vmhost.py            (or: AGW_SRC=<directory holding run.py> python3 -I -B test_vmhost.py)
Starts fake environment daemons, a stand-in for the privileged helper and a real gateway process with
its vm2api socket in a temporary directory, then plays the control plane: every host operation, the
sign-in flow, and turns in the four wire protocols on the environment the control plane names.
Everything stays in a temporary directory."""
import asyncio
import base64
import contextlib
import hashlib
import http.client
import io
import json
import os
import pathlib
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time

HERE = pathlib.Path(__file__).resolve().parent
SRC = os.environ.get('AGW_SRC') or str(HERE.parent / 'src')
sys.path.insert(0, SRC)

from agw import envs, gateway as gw_mod, hostadmin, rpc, vmcheck, vmhost as vmhost_mod  # noqa: E402
from agw.common import vm2api_id  # noqa: E402

failures = []
PROXY = 'http://user:secret@203.0.113.1:8080'
OTHER = 'socks5h://other:secret@203.0.113.2:1080'
TOOL_REPLY = '<tool_calls>[{"name": "get_weather", "arguments": {"city": "Paris"}}]</tool_calls>'
SPACING = 4                    # seconds between two automatic usage queries of one environment, in the gateway under test


def check(label, condition, detail=''):
    print('%-4s %s %s' % ('ok' if condition else 'FAIL', label, '' if condition else str(detail)[:400]), flush=True)
    if not condition:
        failures.append(label)


def digest(url):
    return hashlib.sha256(url.encode()).hexdigest()


def stamp():
    return time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())


def ask(method, path, body=None, target=None, headers=None, timeout=120):
    """One HTTP request over a Unix socket: status, content type, body."""
    connection = http.client.HTTPConnection('localhost', timeout=timeout)
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(timeout)
    sock.connect(str(target))
    connection.sock = sock
    head = {'Content-Type': 'application/json'}
    head.update(headers or {})
    if isinstance(body, bytes):            # sent as it is, for a body that is not JSON
        data = body
    else:
        data = json.dumps(body).encode() if body is not None else None
    connection.request(method, path, body=data, headers=head)
    response = connection.getresponse()
    raw, kind = response.read(), response.getheader('Content-Type') or ''
    connection.close()
    return response.status, kind, raw


def events(raw):
    """Every server-sent event: its name (or None) and its JSON data, in order."""
    out = []
    for block in raw.decode().split('\n\n'):
        name, data = None, None
        for line in block.splitlines():
            if line.startswith('event: '):
                name = line[7:]
            elif line.startswith('data: '):
                data = line[6:]
        if data is not None:
            out.append((name, data))
    return out


def json_events(raw):
    return [json.loads(data) for _, data in events(raw) if data != '[DONE]']


def chat_text(raw):
    """What a chat-completions stream says: the text arrives a piece at a time, so it is joined."""
    return ''.join((frame.get('choices') or [{}])[0].get('delta', {}).get('content') or '' for frame in json_events(raw))


def main():
    root = pathlib.Path(tempfile.mkdtemp(prefix='agw-vmhosttest-'))
    registry_path = root / 'envs.json'
    identity_dir, helper_path = root / 'identity', root / 'admin.sock'
    control = root / 'vm2api' / 'control.sock'
    names = ['alpha', 'beta']
    state = {}

    def read_registry():
        return json.loads(registry_path.read_text())

    def write_registry(registry):
        tmp = registry_path.with_suffix('.tmp')
        tmp.write_text(json.dumps(registry))
        os.replace(tmp, registry_path)

    def entry(name, workers, **extra):
        return dict({'uid': 31001 + len(name), 'egress_uid': 32001, 'hostname': 'h-' + name, 'created': stamp(), 'enabled': True,
                     'max_workers': workers, 'memory_max': '5G', 'cpu_quota': '300%',
                     'vm2api': dict({'id': vm2api_id(name), 'name': name, 'added': stamp(), 'proxy_id': 'px-test',
                                     'proxy_sha256': digest(PROXY), 'telemetry': True}, **extra)}, )

    def spawn(name):
        """A fake environment daemon, as the helper would start the real one."""
        record = root / (name + '.log')
        log = open(root / (name + '.out'), 'w')
        process = subprocess.Popen(
            [sys.executable, '-I', '-B', str(HERE / 'fake_envd.py'), str(root / (name + '.sock')), str(root / (name + '.reply')),
             str(record)], env=dict(os.environ, AGW_SRC=SRC), stdout=log, stderr=subprocess.STDOUT, cwd=str(root))
        state.setdefault('logs', []).append(log)
        state.setdefault('daemons', {})[name] = process
        deadline = time.time() + 20
        while time.time() < deadline:
            try:
                with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
                    probe.connect(str(root / (name + '.sock')))
                return
            except OSError:
                time.sleep(0.1)
        raise RuntimeError('the fake daemon %s did not start' % name)

    def stop(name):
        process = state['daemons'].pop(name, None)
        if process is not None:
            process.terminate()
            process.wait(10)

    def hits(name):
        path = root / (name + '.log')
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    def said(name, text):
        (root / (name + '.reply')).write_text(text)

    class Helper(threading.Thread):
        """Stands in for the privileged helper: answers on its socket and changes what root would change."""

        def __init__(self):
            super().__init__(daemon=True)
            self.calls, self.refuse, self.proxies = [], set(), {}
            self.listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            self.listener.bind(str(helper_path))
            self.listener.listen(16)

        def run(self):
            while True:
                client, _ = self.listener.accept()
                line = b''
                while not line.endswith(b'\n'):
                    part = client.recv(65536)
                    if not part:
                        break
                    line += part
                request = json.loads(line or b'{}')
                self.calls.append(request)
                # As the real one, which is one process per request: whatever went wrong is an answer.
                try:
                    answer = self.answer(request)
                except Exception as failure:
                    answer = {'ok': False, 'error': '%s: %s' % (type(failure).__name__, failure)}
                client.sendall(json.dumps(answer).encode() + b'\n')
                client.close()

        def answer(self, request):
            op, name, previous = request.get('op'), request.get('name'), None

            def keep_identity(name, identity):
                if isinstance(identity, dict):
                    identity_dir.mkdir(exist_ok=True)
                    (identity_dir / (name + '.identity.json')).write_text(json.dumps(identity))
            registry = read_registry()
            found = registry['envs'].get(name) if isinstance(name, str) else None
            if op in self.refuse:
                return {'ok': False, 'error': 'refused by the test', **({'previous': self.proxies.get(name)} if op == 'proxy' else {})}
            if op == 'create':
                if found is not None or not re.fullmatch(r'[a-z0-9][a-z0-9-]{0,23}', name or ''):
                    return {'ok': False, 'error': 'environment %s already exists' % name}
                spawn(name)
                (root / (name + '.log.authout')).write_text(json.dumps({'signed_in': False}))    # not signed in until it is
                made = entry(name, int(request.get('max_workers') or 2))
                # As the real one: what vm2api sent about the environment is what is kept about it,
                # and the identity it generated is kept as a record, not put into the environment.
                made['vm2api'].update(request.get('panel') or {})
                keep_identity(name, request.get('identity'))
                registry['envs'][name] = made
                write_registry(registry)
                self.proxies[name] = request['proxy_url']
            elif op == 'remove':
                stop(name)
                registry['envs'].pop(name, None)
                (identity_dir / (name + '.identity.json')).unlink(missing_ok=True)
                write_registry(registry)
            elif op == 'proxy':
                # As the real one: says what the environment used before, for the caller to put back.
                previous = self.proxies.get(name)
                self.proxies[name] = request['proxy_url']
                found['vm2api'].update({'proxy_id': request.get('proxy_id'), 'proxy_sha256': request.get('proxy_sha256')})
                write_registry(registry)
                stop(name)
                spawn(name)
            elif op == 'enabled':
                found['enabled'] = bool(request.get('enabled'))
                if not request.get('enabled'):
                    stop(name)
                elif name not in state['daemons']:
                    spawn(name)
                write_registry(registry)
            elif op == 'restart':
                stop(name)
                spawn(name)
            elif op == 'workers':
                found['max_workers'] = int(request['max_workers'])
                write_registry(registry)
            elif op == 'record':
                keep_identity(name, request.get('identity'))
                found['vm2api'].update({key: request[key] for key in (
                    'proxy_id', 'proxy_sha256', 'telemetry', 'signed_in_at', 'email',
                    'concurrency_override', 'max_sessions_override', 'max_sessions') if key in request})
                write_registry(registry)
            else:
                return {'ok': False, 'error': 'unknown helper operation %r' % op}
            return {'ok': True, 'result': {'name': name, 'previous': previous}}

    def alive(name):
        """Whether the fake daemon of an environment is running: None while it is, else its exit status."""
        process = state['daemons'].get(name)
        return 'not started' if process is None else process.poll()

    helper = Helper()
    helper.start()
    for name in names:
        said(name, 'Hello from %s.' % name)
        spawn(name)
    registry = {'envs': {'alpha': entry('alpha', 2), 'beta': entry('beta', 1)}}
    registry['envs']['alpha']['vm2api'].update({'signed_in_at': stamp()})
    write_registry(registry)
    alpha, beta = vm2api_id('alpha'), vm2api_id('beta')
    port = free_port()
    config = {'listen': '127.0.0.1:%d' % port, 'api_keys': ['test-key'], 'strategy': 'sticky', 'queue_seconds': 4,
              'request_seconds': 30, 'cooldown_seconds': 2, 'offline_seconds': 2, 'failure_limit': 2, 'sticky_wait': 1,
              'probe_seconds': 3600, 'busy_seconds': 1,
              'vm2api': {'socket': str(control), 'admin': str(helper_path), 'remote': str(control), 'identity_dir': str(identity_dir),
                         'probe_seconds': 3600, 'usage_seconds': 1, 'usage_spacing': SPACING, 'busy_seconds': 1, 'ttl_ms': 110000}}
    config_path = root / 'gateway.json'
    config_path.write_text(json.dumps(config))
    gateway_log = open(root / 'gateway.out', 'w')
    gateway = subprocess.Popen([sys.executable, '-I', '-B', os.path.join(SRC, 'run.py'), 'gateway'],
                               env=dict(os.environ, AGW_GATEWAY_CONFIG=str(config_path), AGW_ENVS_REGISTRY=str(registry_path),
                                        AGW_ENV_SOCK_DIR=str(root)),
                               stdout=gateway_log, stderr=subprocess.STDOUT, cwd=str(root))
    try:
        run(control, helper, root, names, alpha, beta, said, hits, read_registry, entry, write_registry, alive)
    except Exception:
        # What the gateway noted for vm2api is the first thing wanted when it did not answer as expected.
        lines = (root / 'gateway.out').read_text().splitlines()
        print('--- the gateway said:\n' + '\n'.join(line for line in lines if line.startswith(('[vmhost]', 'Traceback'))) [-3000:])
        raise
    finally:
        processes = [gateway, *state['daemons'].values()]
        for process in processes:
            process.terminate()
        for process in processes:
            try:
                process.wait(10)
            except subprocess.TimeoutExpired:
                process.kill()
        for log in state['logs'] + [gateway_log]:
            log.close()
    if failures:
        print('\nFAILED: %s (files under %s)' % (failures, root))
        sys.exit(1)
    shutil.rmtree(root, ignore_errors=True)      # the files are kept only when something failed, to look at
    print('\nALL PASSED')
    sys.exit(0)


def free_port():
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        return probe.getsockname()[1]


def run(control, helper, root, names, alpha, beta, said, hits, read_registry, entry, write_registry, alive):
    def cue(name, suffix, text):
        """A file the fake daemon reads instead of its default answer (it sits next to its record file)."""
        path = root / (name + '.log.' + suffix)
        if text is None:
            path.unlink(missing_ok=True)
        else:
            path.write_text(text)

    def health(name):
        return {'daemon': alive(name), 'socket': name in state_daemons(root, helper),
                'view': {key: value for key, value in (op('get', {'id': {'alpha': alpha, 'beta': beta}.get(name, name)})[1] or {}).items()
                         if key in ('runtime_ready', 'auth_state', 'proxy_id')}}

    def op(name, body=None, timeout=30):
        status, _, raw = ask('POST', '/' + name, body or {}, control, timeout=timeout)
        try:
            return status, json.loads(raw)
        except ValueError:
            return status, raw

    def until(work, seconds=15):
        """What `work` returns once it is truthy, or its last answer."""
        deadline, last = time.time() + seconds, None
        while time.time() < deadline:
            try:
                last = work()
            except (OSError, http.client.HTTPException):
                last = None            # not there yet
            if last:
                return last
            time.sleep(0.25)
        return last

    def view(identifier):
        """What vm2api is shown of an environment, once it is signed in and its models are known."""
        def ready():
            answer = op('get', {'id': identifier})
            if answer[0] == 200 and isinstance(answer[1], dict) and answer[1].get('auth_state') == 'authorized' \
                    and answer[1].get('models_discovered'):
                return answer[1]
            return None
        return until(ready)

    def target(identifier):
        return op('infer-target', {'id': identifier, 'proxy_id': 'px-test', 'proxy_url': PROXY, 'model': 'ag-fake-pro'})[1]

    counter = [0]

    def turn(found, wire, body, token=None, bad_token=False, request_id=None):
        counter[0] += 1
        return ask('POST', found['message_path'], {'request_id': request_id or 'req_%d' % counter[0], 'stream': True, 'body': body},
                   control,
                   headers={'X-Kin-Internal-Token': 'wrong' if bad_token else token or found['token'],
                            'X-Craggemini-Wire-Protocol': wire, 'Host': 'localhost'})

    def runs(name):
        return [hit for hit in hits(name) if hit.get('op') == 'run']

    def usage(name):
        """Every time the environment's daemon was asked for the account's usage, oldest first."""
        return [hit for hit in hits(name) if hit.get('op') == 'usage']

    def account(identifier):
        """What the panel is shown of an environment's account, or an empty object if it cannot be read."""
        answer = op('get', {'id': identifier})
        return answer[1].get('account') or {} if isinstance(answer[1], dict) else {}

    def direct(path, body):
        """A request to the gateway's own API over TCP, as someone holding its key sends it: status and body."""
        host, _, number = json.loads((root / 'gateway.json').read_text())['listen'].rpartition(':')
        connection = http.client.HTTPConnection(host or '127.0.0.1', int(number), timeout=60)
        connection.request('POST', path, body=json.dumps(body).encode(),
                           headers={'Content-Type': 'application/json', 'Authorization': 'Bearer test-key'})
        response = connection.getresponse()
        raw = response.read()
        connection.close()
        return response.status, raw

    def settled(name, seconds=SPACING + 2.5):
        """How many usage reads the environment has had, once none has come for longer than the spacing and
        a turn of the background loop: none was due, so what comes next is what a test makes due."""
        stable, since = len(usage(name)), time.time()
        while time.time() - since < seconds:
            time.sleep(0.25)
            if len(usage(name)) != stable:
                stable, since = len(usage(name)), time.time()
        return stable

    def settled_all(seconds=SPACING + 2.5):
        """How many usage reads each environment has had, once none has come for longer than the spacing
        and a turn of the background loop: none was due anywhere."""
        counts = {name: len(usage(name)) for name in names}
        since = time.time()
        while time.time() - since < seconds:
            time.sleep(0.25)
            current = {name: len(usage(name)) for name in names}
            if current != counts:
                counts, since = current, time.time()
        return counts

    def sign_in_by_hand(name):
        """What `agw env login` does: the official sign-in, started from the command line and not through vm2api."""
        async def go():
            inputs = asyncio.Queue()
            client = await rpc.Client.connect(str(root / (name + '.sock')), timeout=10)
            feeding = lambda event: inputs.put_nowait('a code') if event.get('type') == 'url' else None
            try:
                return await asyncio.wait_for(client.call('login', {}, on_event=feeding, inputs=inputs, exclusive=True), 60)
            finally:
                client.close()
        return asyncio.run(go())

    # ---- the socket and the operations ----------------------------------------------------------------------

    until(lambda: ask('GET', '/', None, control, timeout=5)[0] == 200, 30)
    status, _, raw = ask('GET', '/', None, control)
    check('the socket answers a health request', status == 200 and 'antigravity-gateway' in json.loads(raw)['service'], raw[:200])

    listing = until(lambda: (lambda answer: answer if answer[0] == 200 and len(answer[1].get('environments', [])) == 2
                             and all(env.get('models_discovered') for env in answer[1]['environments']) else None)(op('list')))[1]
    check('list: what the control plane needs to accept it', listing.get('payload_state') == 'installed' and listing.get('payload_issue') is None
          and not listing.get('oauth_runtime_issue') and isinstance(listing.get('kernel_version'), str), json.dumps(listing)[:300])
    shown = {env['name']: env for env in listing['environments']}
    check('list: both environments, with their ids and proxies', set(shown) == set(names)
          and all(re.fullmatch(r'gemini-[0-9a-f]{24}', env['id']) and env['proxy_id'] == 'px-test' for env in shown.values()))
    first = shown['alpha']
    check('view: signed in, ready, models named as vm2api expects', first['auth_state'] == 'authorized' and first['runtime_ready']
          and first['models'][:1] == ['ag-fake-pro'] and all(model.startswith('ag-fake-pro') for model in first['models'])
          and first['models_discovered'] and first['auth_method'] == 'oauth', json.dumps(first)[:400])
    check('view: model catalog, usage fields and account state', first['account']['state'] == 'ok'
          and first['account']['model_catalog'][0] == {'id': 'ag-fake-pro', 'provider': 'openai', 'quota_group': '3p'}
          and [entry['id'] for entry in first['account']['model_catalog']] == first['models']
          and (first['account']['usage_source'] == 'agy_usage') == bool(first['account']['quota_groups']), json.dumps(first['account'])[:300])
    check('view: concurrency, telemetry, no identity that was never sent', first['max_concurrency'] == 2 and first['telemetry_enabled']
          and 'computer_profile' not in first, json.dumps(first)[:300])
    check('view: no token material of any kind', not any(word in json.dumps(first).lower() for word in ('refresh', 'access_token', 'secret')))

    # ---- usage: read as T3 Code reads it, by use and not by the clock -----------------------------------------------

    known = until(lambda: (lambda current: current if current.get('usage_source') == 'agy_usage' and current['quota_groups']
                           else None)(account(alpha)))
    check('usage: read by the background loop once, nothing being known about it', bool(known) and len(usage('alpha')) == 1
          and known['quota_groups'][0]['windows'][0]['id'] == 'gemini-5h' and known['usage_probed_at'], json.dumps(known)[:300])
    asked = len(usage('alpha'))
    time.sleep(SPACING + 1)
    check('usage: an environment at rest is not asked again', len(usage('alpha')) == asked, usage('alpha')[asked:])

    status, body = op('get', {'id': alpha})
    check('get: one environment', status == 200 and body['id'] == alpha)
    status, body = op('get', {'id': 'gemini-' + '0' * 24})
    check('get: an unknown environment is not found', status == 404 and body['code'] == 'gemini_environment_not_found', body)
    status, body = op('refresh', {'id': alpha, 'proxy_id': 'px-test', 'proxy_url': PROXY})
    check('refresh: answers at once with the current state', status == 200 and body['auth_state'] == 'authorized')
    check('usage: the panel having asked about it, the quota is read once the spacing has passed',
          until(lambda: len(usage('alpha')) == asked + 1, 10), usage('alpha')[asked:])
    status, body = op('refresh', {'id': alpha, 'proxy_id': 'px-test', 'proxy_url': PROXY, 'periodic': True})
    time.sleep(SPACING)
    check('usage: a refresh on the control plane\'s rounds reads nothing while the environment rests',
          status == 200 and len(usage('alpha')) == asked + 1, usage('alpha')[asked + 1:])
    status, body = op('warm', {'id': alpha})
    check('warm: answers without touching the environment', status == 200 and body['id'] == alpha
          and not [hit for hit in hits('alpha') if hit.get('op') not in ('run', 'usage')])
    # The binding vm2api sends has no proxy id here, which is taken as the one the environment has: nothing is moved.
    status, body = op('models', {'id': alpha, 'proxy_id': 'px-test', 'proxy_url': PROXY})
    check('models: the list the environment offers', status == 200 and body['models'][:1] == ['ag-fake-pro'])
    status, body = op('daemon-status', {})
    check('daemon-status: an object with every environment', status == 200 and body.get('available') is True
          and {env['id'] for env in body['environments']} == {alpha, beta}, body)
    status, body = op('daemon-action', {'action': 'account_lifecycle', 'account_id': alpha, 'lifecycle_action': 'reset_circuit'})
    check('daemon-action: resetting a circuit is accepted', status == 200 and body.get('ok') is True, body)
    status, body = op('concurrency-set', {'id': alpha, 'max_concurrency': 3})
    check('concurrency-set: kept and shown', status == 200 and body['max_concurrency'] == 3
          and helper.calls[-1]['max_workers'] == 3 and read_registry()['envs']['alpha']['max_workers'] == 3, body)
    status, body = op('concurrency-set', {'id': alpha, 'max_concurrency': 128})
    check('concurrency-set: up to 128 is accepted', status == 200 and body['max_concurrency'] == 128
          and helper.calls[-1]['max_workers'] == 128 and read_registry()['envs']['alpha']['max_workers'] == 128, body)
    status, body = op('concurrency-set', {'id': alpha, 'max_concurrency': 129})
    check('concurrency-set: above what an environment takes here is refused', status == 400 and body['code'] == 'gemini_invalid_request', body)
    status, body = op('concurrency-set', {'id': alpha, 'max_concurrency': 2})
    check('concurrency-set: back to two', status == 200 and body['max_concurrency'] == 2
          and body['concurrency_override'] is True and body['max_sessions_override'] is False
          and 'max_sessions' not in body, body)
    status, body = op('concurrency-set', {'id': alpha, 'max_sessions': 20})
    check('concurrency-set: max_sessions alone is accepted without touching workers', status == 200
          and body['max_sessions'] == 20 and body['max_sessions_override'] is True
          and body['max_concurrency'] == 2 and helper.calls[-1]['op'] == 'record'
          and read_registry()['envs']['alpha']['vm2api']['max_sessions'] == 20, body)
    status, body = op('concurrency-set', {'id': alpha, 'max_sessions': 257})
    check('concurrency-set: max_sessions above 256 is refused', status == 400 and body['code'] == 'gemini_invalid_request', body)
    status, body = op('concurrency-set', {'id': alpha, 'max_sessions': None})
    check('concurrency-set: max_sessions null clears override', status == 200
          and body['max_sessions_override'] is False and 'max_sessions' not in body, body)
    status, body = op('concurrency-set', {'id': alpha, 'max_concurrency': None})
    check('concurrency-set: max_concurrency null clears override', status == 200
          and body['concurrency_override'] is False and body['max_concurrency'] == 2, body)
    status, body = op('concurrency-set', {'id': alpha, 'max_concurrency': 4, 'max_sessions': 12})
    check('concurrency-set: both max_concurrency and max_sessions together', status == 200
          and body['max_concurrency'] == 4 and body['concurrency_override'] is True
          and body['max_sessions'] == 12 and body['max_sessions_override'] is True
          and read_registry()['envs']['alpha']['max_workers'] == 4, body)
    status, body = op('concurrency-set', {'id': alpha, 'max_concurrency': 2, 'max_sessions': None})
    check('concurrency-set: restore concurrency 2 and default sessions', status == 200
          and body['max_concurrency'] == 2 and body['concurrency_override'] is True
          and body['max_sessions_override'] is False and 'max_sessions' not in body, body)
    status, body = op('concurrency-set', {'id': alpha})
    check('concurrency-set: empty payload is refused', status == 400 and body['code'] == 'gemini_invalid_request', body)
    status, body = op('telemetry-set', {'id': alpha, 'telemetry_enabled': False})
    check('telemetry-set: recorded and shown back', status == 200 and body['telemetry_enabled'] is False
          and read_registry()['envs']['alpha']['vm2api']['telemetry'] is False, body)
    status, body = op('telemetry-set', {'telemetry_enabled': True})
    check('telemetry-set: a global default is acknowledged', status == 200 and body.get('ok') is True, body)
    status, body = op('proxy-probe', {'id': alpha})
    check('proxy-probe: one request through the whole egress', status == 200 and body['ok'] is True and body['latency_ms'] >= 0, body)
    cue('alpha', 'egress', 'failed (refused)')
    status, body = op('proxy-probe', {'id': alpha})
    check('proxy-probe: says so when the egress does not work', status == 200 and body['ok'] is False, body)
    cue('alpha', 'egress', None)

    asked = len([hit for hit in hits('alpha') if hit.get('op') == 'usage'])
    status, body = op('usage-probe', {'id': alpha, 'proxy_url': PROXY, 'timeout_ms': 20000})
    check('usage-probe: the usage as vm2api keeps it', status == 200 and body['ok'] is True and body['source'] == 'agy_usage'
          and body['quota_groups'][0]['windows'][0]['id'] == 'gemini-5h' and body['environment']['account']['usage_source'] == 'agy_usage', body)
    status, body = op('usage-probe', {'id': alpha, 'proxy_url': PROXY, 'timeout_ms': 20000})
    check('usage-probe: asked again at once, the account is not asked again', status == 200
          and len([hit for hit in hits('alpha') if hit.get('op') == 'usage']) == asked + 1, body)
    # The gateway asks the CLI for usage far more seldom than the control plane asks it; here after a second.
    cue('alpha', 'usage', json.dumps({'ok': False, 'message': 'not signed in'}))
    time.sleep(1.3)
    status, body = op('usage-probe', {'id': alpha, 'proxy_url': PROXY, 'timeout_ms': 20000})
    check('usage-probe: a query that fails is reported as failed', status == 502 and body['code'] == 'gemini_usage_probe_failed'
          and 'not signed in' in body['message'], body)
    cue('alpha', 'usage', None)
    time.sleep(1.3)
    status, body = op('usage-probe', {'id': alpha, 'proxy_url': PROXY, 'timeout_ms': 20000})
    check('usage-probe: ... and asked again once it is due', status == 200 and body['ok'] is True, body)
    # A read the background loop makes that fails leaves the last good answer in place, with its own time.
    good = body['usage_probed_at']
    cue('alpha', 'usage', json.dumps({'ok': False, 'message': 'not signed in'}))
    asked = len(usage('alpha'))
    time.sleep(SPACING)
    op('refresh', {'id': alpha, 'proxy_id': 'px-test', 'proxy_url': PROXY})
    came = until(lambda: len(usage('alpha')) == asked + 1, 10)
    time.sleep(0.5)
    kept = account(alpha)
    check('usage: a read of the background loop that fails leaves the last good answer in place, with its own time',
          came and kept.get('usage_source') == 'agy_usage' and kept.get('usage_probed_at') == good
          and bool(kept.get('quota_groups')), json.dumps(kept)[:300])
    cue('alpha', 'usage', None)
    time.sleep(SPACING)
    check('usage: ... and the environment is not asked again while it rests', len(usage('alpha')) == asked + 1,
          usage('alpha')[asked + 1:])

    for name in ('token-refresh', 'credential-json', 'authorize-rt', 'fingerprint-reset', 'redeem', 'license-status',
                 'terminal-start', 'ensure-payload', 'maintenance-status', 'test-chat'):
        status, body = op(name, {'id': alpha})
        check('%s: refused by name, with a reason' % name, status == 400 and body['code'] == 'gemini_%s_unsupported' % name.replace('-', '_')
              and len(body['message']) > 10, body)
    status, body = op('no-such-operation', {})
    check('an unknown operation is not found', status == 404 and body['code'] == 'gemini_unknown_operation', body)
    status, _, raw = ask('POST', '/list', b'{not json', control)
    check('a body that is not JSON is refused', status == 400, raw[:200])
    status, _, raw = ask('GET', '/list', None, control)
    check('operations are posts', status == 405, raw[:200])

    status, body = op('license-release-candidate', {'id': alpha})
    check('license-release-candidate: reports no seat permit to release',
          status == 200 and body.get('ok') is True and body.get('permit_sha256') is None, body)
    status, body = op('license-release-candidate', {'id': 'gemini-' + '0' * 24})
    check('license-release-candidate: unknown environment is not found',
          status == 404 and body.get('code') == 'gemini_environment_not_found', body)

    status, body = op('clear-eligibility', {'id': alpha, 'verified': True})
    check('clear-eligibility: acknowledged', status == 200 and body['cleared'] is True and body['id'] == alpha, body)

    # ---- the direct turn -----------------------------------------------------------------------------------------

    found = target(alpha)
    check('infer-target: the shape the control plane accepts', found.get('direct') is True and found['socket_path'] == str(control)
          and re.fullmatch(r'[!-~]{24,4096}', found['token']) and found['message_path'] == '/internal/%s/messages' % alpha
          and found['cancel_path'] == '/internal/%s/cancel' % alpha and found['ttl_ms'] == 110000
          and set(found['protocol_capabilities']['internal_wire_protocols']) == {'anthropic', 'openai-chat', 'openai-responses', 'gemini', 'raw'}, found)
    status, body = op('infer-target', {'id': 'gemini-' + '0' * 24})
    check('infer-target: an unknown environment is gone, which fails that request alone (a 404 would make the '
          'control plane give up on the direct path for five minutes)', status == 410 and body['code'] == 'gemini_environment_gone', body)

    # Pure-Rust vm2api (v2.0.237+) discovers host-managed environments via `<socket_dir>/d/pool/kernel.{json,sock}`
    # and checks admission via `POST /infer-admit`.
    pool_dir = control.parent / 'd' / 'pool'
    pool_manifest = json.loads((pool_dir / 'kernel.json').read_text(encoding='utf-8'))
    pool_sock = pool_dir / 'kernel.sock'
    pool_ids = {row['account_id'] for row in pool_manifest.get('accounts') or []}
    check('direct pool manifest lists active environments with an internal token',
          pool_sock.exists() and len(pool_manifest.get('internal_token') or '') >= 24 and {alpha, beta}.issubset(pool_ids),
          pool_manifest)
    status, body = op('infer-admit', {'id': alpha})
    check('infer-admit: authorized environment is allowed', status == 200 and body.get('allowed') is True, body)
    status, body = op('infer-admit', {'id': 'gemini-' + '0' * 24})
    check('infer-admit: unknown environment is not found', status == 404 and body.get('code') == 'gemini_environment_not_found', body)
    status, _, raw = ask('GET', '/internal/health', None, pool_sock,
                         headers={'X-Kin-Internal-Token': pool_manifest['internal_token']})
    check('direct pool socket answers /internal/health', status == 200 and json.loads(raw).get('ok') is True, raw[:200])
    status, kind, raw = ask('POST', '/internal/v1/accounts/%s/messages' % alpha,
                            {'request_id': 'req_rust_pool_1', 'stream': True,
                             'body': {'model': 'ag-fake-pro', 'stream': True, 'messages': [{'role': 'user', 'content': 'Say hello.'}]}},
                            pool_sock,
                            headers={'X-Kin-Internal-Token': pool_manifest['internal_token'],
                                     'X-Craggemini-Wire-Protocol': 'openai-chat', 'Host': 'localhost'})
    check('direct pool socket serves /internal/v1/accounts/<id>/messages',
          status == 200 and kind.startswith('text/event-stream') and chat_text(raw) == 'Hello from alpha.', (status, raw[:300]))

    message = [{'role': 'user', 'content': 'Say hello.'}]
    status, kind, raw = turn(found, 'anthropic', {'model': 'ag-fake-pro', 'max_tokens': 64, 'stream': False, 'messages': message}, bad_token=True)
    check('a turn with a wrong token is refused', status == 401 and json.loads(raw)['code'] == 'unauthorized', raw[:200])
    status, kind, raw = ask('POST', '/internal/%s/messages' % ('gemini-' + '0' * 24), {'request_id': 'x', 'stream': True, 'body': {}},
                            control, headers={'X-Kin-Internal-Token': found['token']})
    check('a turn for an environment that is gone is not found', status == 404, raw[:200])
    status, kind, raw = ask('POST', found['message_path'], {'stream': True, 'body': message}, control,
                            headers={'X-Kin-Internal-Token': found['token'], 'X-Craggemini-Wire-Protocol': 'anthropic'})
    check('a turn without a request id is refused', status == 400, raw[:200])
    status, kind, raw = ask('POST', '/internal/%s/images/generate' % alpha, {'request_id': 'x', 'stream': True, 'body': {}}, control,
                            headers={'X-Kin-Internal-Token': found['token']})
    check('non-turn internal endpoints (images) are still refused', status == 400 and json.loads(raw).get('code') == 'gemini_unsupported_turn', raw[:200])
    # vm2api v2.0.237 sets X-Craggemini-Compact: 1 + X-Craggemini-Session-Ephemeral: 1 on compaction turns
    # (both on /messages for checkpoint compaction and on /responses/compact). Both must be served cleanly.
    compact_body = {
        'model': 'ag-fake-pro',
        'contents': [{'role': 'user', 'parts': [{'text': 'You are performing a CONTEXT CHECKPOINT COMPACTION. Summarize.'}]}],
    }
    status, kind, raw = ask('POST', '/internal/v1/accounts/%s/messages' % alpha,
                            {'request_id': 'req_compact_msg', 'stream': True, 'body': compact_body},
                            pool_sock,
                            headers={'X-Kin-Internal-Token': pool_manifest['internal_token'],
                                     'X-Craggemini-Wire-Protocol': 'gemini',
                                     'X-Craggemini-Compact': '1',
                                     'X-Craggemini-Session-Ephemeral': '1',
                                     'Host': 'localhost'})
    compact_frames = json_events(raw)
    check('compact turn on /messages with X-Craggemini-Compact: 1 is served cleanly',
          status == 200 and kind.startswith('text/event-stream')
          and ''.join(p.get('text') or '' for f in compact_frames[:-1] for p in f['candidates'][0]['content']['parts']) == 'Hello from alpha.'
          and compact_frames[-1]['candidates'][0]['finishReason'] == 'STOP', (status, raw[:300]))
    status, kind, raw = ask('POST', '/internal/v1/accounts/%s/responses/compact' % alpha,
                            {'request_id': 'req_compact_ep', 'stream': True, 'body': compact_body},
                            pool_sock,
                            headers={'X-Kin-Internal-Token': pool_manifest['internal_token'],
                                     'X-Craggemini-Wire-Protocol': 'gemini',
                                     'X-Craggemini-Compact': '1',
                                     'X-Craggemini-Session-Ephemeral': '1',
                                     'Host': 'localhost'})
    compact_ep_frames = json_events(raw)
    check('compact turn on /responses/compact is served cleanly',
          status == 200 and kind.startswith('text/event-stream')
          and ''.join(p.get('text') or '' for f in compact_ep_frames[:-1] for p in f['candidates'][0]['content']['parts']) == 'Hello from alpha.'
          and compact_ep_frames[-1]['candidates'][0]['finishReason'] == 'STOP', (status, raw[:300]))

    # A caller that asked for a whole answer still gets the stream the control plane wants.
    status, kind, raw = turn(found, 'anthropic', {'model': 'ag-fake-pro', 'max_tokens': 64, 'stream': False, 'messages': message})
    frames = json_events(raw)
    if status != 200:
        print('     alpha at that moment: %s' % (health('alpha'),))
    check('anthropic wire: messages events, text, completion', status == 200 and kind.startswith('text/event-stream')
          and frames[0]['type'] == 'message_start' and 'Hello from alpha.' in ''.join(
              frame['delta']['text'] for frame in frames if frame.get('delta', {}).get('type') == 'text_delta')
          and frames[-1]['type'] == 'message_stop', (status, raw[:400]))
    for asked in ({'stream_options': {'include_usage': True}}, {}):
        status, kind, raw = turn(found, 'openai-chat', dict({'model': 'ag-fake-pro', 'stream': True, 'messages': message}, **asked))
        # The usage chunk always travels on this path: vm2api keeps it for its records, whoever asked for it.
        check('openai-chat wire: chunks, usage, then [DONE]%s' % (' as asked for' if asked else ''), status == 200
              and raw.rstrip().endswith(b'data: [DONE]') and chat_text(raw) == 'Hello from alpha.'
              and json_events(raw)[-1].get('usage', {}).get('prompt_tokens', 0) > 0, (status, raw[:400]))
    status, kind, raw = turn(found, 'openai-responses', {'model': 'ag-fake-pro', 'stream': False, 'input': 'Say hello.'})
    named = [name for name, _ in events(raw)]
    check('openai-responses wire: typed events up to completion', status == 200 and named[0] == 'response.created'
          and 'response.output_text.delta' in named and named[-1] == 'response.completed'
          and json_events(raw)[-1]['response']['status'] == 'completed', (status, raw[:400]))
    native = {'contents': [{'role': 'user', 'parts': [{'text': 'Say hello.'}]}], 'generationConfig': {'thinkingConfig': {'thinkingLevel': 'high'}},
              'tools': [{'functionDeclarations': [{'name': 'f', 'parameters': {'type': 'object'}}]}, {'googleSearch': {}}]}
    for wire in ('gemini', 'raw'):
        status, kind, raw = turn(found, wire, dict(native, model='ag-fake-pro'))
        frames = json_events(raw)
        check('%s wire: generateContent frames up to STOP, built-in tools tolerated' % wire, status == 200
              and ''.join(part.get('text') or '' for frame in frames[:-1] for part in frame['candidates'][0]['content']['parts'])
              == 'Hello from alpha.' and frames[-1]['candidates'][0]['finishReason'] == 'STOP', (status, raw[:400]))

    # Live thought streaming through vmhost: first thought chunk flushes headers immediately before delayed text arrives.
    said('alpha', 'THOUGHT_DELAY Reasoning step by step.\nDone.')
    conn = http.client.HTTPConnection('localhost', timeout=30)
    usock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    usock.settimeout(30)
    usock.connect(str(control))
    conn.sock = usock
    t_req = time.monotonic()
    conn.request('POST', found['message_path'],
                 body=json.dumps({'request_id': 'req_thought_live', 'stream': True,
                                  'body': dict(native, model='ag-fake-pro')}).encode(),
                 headers={'Content-Type': 'application/json', 'X-Kin-Internal-Token': found['token'],
                          'X-Craggemini-Wire-Protocol': 'gemini'})
    resp = conn.getresponse()
    first_thought_at = None
    first_text_at = None
    thought_buf, text_buf = [], []
    while True:
        line = resp.fp.readline()
        if not line:
            break
        if line.startswith(b'data: '):
            frame = json.loads(line[6:])
            for part in (frame.get('candidates') or [{}])[0].get('content', {}).get('parts', []):
                if part.get('thought') is True:
                    if first_thought_at is None:
                        first_thought_at = time.monotonic() - t_req
                    thought_buf.append(part.get('text') or '')
                elif 'text' in part:
                    if first_text_at is None:
                        first_text_at = time.monotonic() - t_req
                    text_buf.append(part.get('text') or '')
    conn.close()
    check('vmhost gemini wire: flushes thought chunks immediately before delayed answer arrives',
          resp.status == 200 and ''.join(thought_buf) == 'Reasoning step by step.'
          and ''.join(text_buf) == 'Done.'
          and first_thought_at is not None and first_text_at is not None
          and (first_text_at - first_thought_at) >= 1.0,
          (resp.status, thought_buf, text_buf, first_thought_at, first_text_at))
    said('alpha', 'Hello from alpha.')
    # Turns make the quota be read again, but never sooner than the spacing after the read before.
    reads = settled('alpha')
    turn(found, 'openai-chat', {'model': 'ag-fake-pro', 'stream': True, 'messages': message})
    first = until(lambda: len(usage('alpha')) > reads, 10)
    for _ in range(2):                                 # both end within a second of the read they follow
        turn(found, 'openai-chat', {'model': 'ag-fake-pro', 'stream': True, 'messages': message})
    came = until(lambda: len(usage('alpha')) > reads + 1, SPACING + 8)
    gap = usage('alpha')[-1]['at'] - usage('alpha')[-2]['at']
    check('usage: turns having ended on the environment, its quota is read again', bool(first) and bool(came)
          and len(usage('alpha')) == reads + 2, usage('alpha')[reads:])
    check('usage: ... and never sooner than the spacing after the read before, whatever the turns do',
          len(usage('alpha')) == reads + 2 and gap >= SPACING - 0.3, gap)
    status, kind, raw = turn(found, 'anthropic', {'model': 'ag-fake-pro', 'messages': 'not a list'})
    check('a body that does not fit the wire protocol is refused', status == 400, raw[:200])

    # ---- the environment the control plane named is the one that answers ---------------------------------------

    found = target(beta)
    before = len(runs('alpha'))
    status, kind, raw = turn(found, 'openai-chat', {'model': 'ag-fake-pro', 'stream': True, 'messages': message})
    check('a turn runs on the environment the control plane named', status == 200
          and chat_text(raw) == 'Hello from beta.', (status, raw[-300:]))
    check('... and on no other', len(runs('beta')) == 1 and len(runs('alpha')) == before, (len(runs('alpha')), len(runs('beta'))))

    said('beta', 'AUTH_FAIL')
    before = len(runs('alpha'))
    status, kind, raw = turn(found, 'anthropic', {'model': 'ag-fake-pro', 'max_tokens': 64, 'stream': True, 'messages': message})
    body = json.loads(raw)
    check('a failure before any output is an HTTP error, not a stream', status == 503 and not kind.startswith('text/event-stream')
          and body['code'] == 'gemini_oauth_required', (status, raw[:300]))
    check('... which does not try another environment', len(runs('alpha')) == before, runs('alpha')[-1:])
    said('beta', 'QUOTA_FAIL')
    status, kind, raw = turn(found, 'openai-chat', {'model': 'ag-fake-pro', 'stream': True, 'messages': message})
    body = json.loads(raw)
    check('a used-up quota is said to be that account\'s', status == 429 and body['code'] == 'gemini_quota_exhausted'
          and 'Individual quota reached' in body['message'], (status, raw[:300]))
    said('beta', 'Hello from beta.')
    before = len(runs('beta'))
    held = op('get', {'id': beta})[1]['auth_state']
    status, kind, raw = turn(found, 'openai-chat', {'model': 'ag-no-such-model', 'stream': True, 'messages': message})
    body = json.loads(raw)
    check('a model the environment does not offer is the request\'s fault', status == 400 and body['code'] == 'invalid_model', (status, raw[:300]))
    check('... and the environment is neither asked nor blamed for it', len(runs('beta')) == before
          and op('get', {'id': beta})[1]['auth_state'] == held, runs('beta')[before:])
    state = until(lambda: op('get', {'id': beta})[1].get('auth_state') in ('reauth_required', 'unverified')
                  and op('get', {'id': beta})[1])
    check('after a sign-in failure the environment asks for a sign-in again', state and state.get('auth_state') == 'reauth_required'
          and state['account']['state'] == 'reauth_required', state)
    status, body = op('clear-eligibility', {'id': beta, 'verified': True})
    check('clear-eligibility: acknowledged, and the state is not guessed meanwhile',
          body.get('cleared') is True and body['auth_state'] == 'reauth_required', body)
    check('clear-eligibility: the environment is asked again and found signed in',
          until(lambda: op('get', {'id': beta})[1].get('auth_state') == 'authorized', 10))

    # A sign-in made from the command line, not through vm2api, is noticed without anyone saying so.
    said('beta', 'AUTH_FAIL')
    status, kind, raw = turn(found, 'anthropic', {'model': 'ag-fake-pro', 'max_tokens': 64, 'stream': True, 'messages': message})
    check('a sign-in that failed again', status == 503 and json.loads(raw)['code'] == 'gemini_oauth_required', (status, raw[:300]))
    reads = len(usage('beta'))
    settled('beta')
    check('usage: an environment known to be signed out is not asked', len(usage('beta')) == reads, usage('beta')[reads:])
    said('beta', 'Hello from beta.')
    answered = sign_in_by_hand('beta')
    check('... then signed in again from the command line', (answered or {}).get('auth', {}).get('signed_in') is True, answered)
    check('... the panel follows by itself', until(lambda: op('get', {'id': beta})[1].get('auth_state') == 'authorized', 15),
          op('get', {'id': beta})[1].get('auth_state'))
    check('usage: signed in again, the quota is read anew', until(lambda: len(usage('beta')) > reads, 10), reads)

    # A turn that runs out of the account's quota is followed by a read at once, not once the spacing has passed.
    found = target(beta)
    reads = settled('beta')
    turn(found, 'openai-chat', {'model': 'ag-fake-pro', 'stream': True, 'messages': message})
    due = until(lambda: len(usage('beta')) > reads, 10)          # the turn's end made this one due
    said('beta', 'QUOTA_FAIL')
    status, kind, raw = turn(found, 'openai-chat', {'model': 'ag-fake-pro', 'stream': True, 'messages': message})
    came = until(lambda: len(usage('beta')) > reads + 1, SPACING)
    gap = usage('beta')[-1]['at'] - usage('beta')[-2]['at']
    check('usage: a turn that ran out of the account\'s quota is followed by a read at once',
          due and came and status == 429 and len(usage('beta')) == reads + 2 and gap < SPACING, (status, gap, usage('beta')[reads:]))
    said('beta', 'Hello from beta.')
    check('quota: the environment serves again once its cooldown is over',
          until(lambda: turn(found, 'openai-chat', {'model': 'ag-fake-pro', 'stream': True, 'messages': message})[0] == 200, 12))
    # A turn sent to the gateway's own API, not through vm2api, is use of the account all the same.
    # The gateway chooses the environment for such a turn itself, so no read may be pending on either.
    before = settled_all()
    status, raw = direct('/v1/chat/completions', {'model': 'ag-fake-pro', 'stream': False, 'messages': message})
    content = (json.loads(raw).get('choices') or [{}])[0].get('message', {}).get('content') if status == 200 else ''
    who = next((name for name in names if 'Hello from %s.' % name == content), None)
    check('direct api: a turn sent to the gateway itself is answered', status == 200 and who is not None, (status, raw[:200]))
    check('usage: ... and counts as use of the account, so its quota is read again',
          who is not None and until(lambda: len(usage(who)) > before[who], SPACING + 8), (who, usage(who or names[0])[-2:]))

    # ---- busy, cancel, tools ----------------------------------------------------------------------------------------

    said('beta', 'HANG please')
    found = target(beta)
    counter[0] += 1
    hanging = []
    before_cancel = len(runs('beta'))
    thread = threading.Thread(target=lambda: hanging.append(turn(found, 'anthropic', {'model': 'ag-fake-pro', 'max_tokens': 64,
                                                                                       'stream': True, 'messages': message},
                                                                      request_id='req_hang')), daemon=True)
    thread.start()
    until(lambda: len([hit for hit in runs('beta') if hit.get('run_id') == 'req_hang']) == 1)
    status, kind, raw = turn(found, 'anthropic', {'model': 'ag-fake-pro', 'max_tokens': 64, 'stream': True, 'messages': message})
    body = json.loads(raw)
    check('a busy environment is reported busy after a short wait', status == 503 and body['code'] == 'gemini_operation_busy', (status, raw[:300]))
    check('... and no other environment is tried in its place', len(runs('beta')) == before_cancel + 1)
    status, body = op('infer-cancel', {'id': beta, 'request_id': 'req_hang'})
    check('infer-cancel: the turn under way is cancelled', status == 200 and body['cancelled'] is True, body)
    thread.join(20)
    status, kind, raw = hanging[0]
    check('... the caller of the cancelled turn is told so', status == 499 and json.loads(raw)['code'] == 'gemini_inference_cancelled',
          (status, raw[:200]))
    check('... and the environment was told to stop', len([hit for hit in hits('beta') if hit.get('op') == 'cancel']) == 1)
    status, body = op('infer-cancel', {'id': beta, 'request_id': 'req_hang'})
    check('infer-cancel: a turn that is over is not cancelled twice', status == 200 and body['cancelled'] is False, body)
    said('beta', 'Hello from beta.')

    said('alpha', TOOL_REPLY)
    found = target(alpha)
    status, kind, raw = turn(found, 'anthropic', {'model': 'ag-fake-pro', 'max_tokens': 64, 'stream': True, 'messages': message,
                                                  'tools': [{'name': 'get_weather', 'input_schema': {'type': 'object'}}]})
    frames = json_events(raw)
    check('anthropic wire: a tool call as one tool_use block', status == 200 and any(
        frame.get('content_block', {}).get('type') == 'tool_use' for frame in frames)
          and json.loads(next(frame['delta']['partial_json'] for frame in frames if frame.get('delta', {}).get('type') == 'input_json_delta'))
          == {'city': 'Paris'}, raw[:400])
    status, kind, raw = turn(found, 'openai-chat', {'model': 'ag-fake-pro', 'stream': True, 'messages': message,
                                                    'tools': [{'type': 'function', 'function': {'name': 'get_weather'}}]})
    calls = [call for frame in json_events(raw) for call in (frame.get('choices') or [{}])[0].get('delta', {}).get('tool_calls', [])]
    check('openai-chat wire: a tool call in a chunk', status == 200 and calls[0]['function']['name'] == 'get_weather', raw[:400])
    status, kind, raw = turn(found, 'gemini', dict(native, model='ag-fake-pro'))
    parts = [part for frame in json_events(raw) for part in frame['candidates'][0]['content']['parts']]
    check('gemini wire: a tool call as a functionCall part', status == 200 and parts[0]['functionCall']['args'] == {'city': 'Paris'}, raw[:400])
    said('alpha', 'Hello from alpha.')
    check('a completed turn is recorded as such', until(lambda: op('get', {'id': alpha})[1].get('last_inference', {}).get('state') == 'completed')
          and op('get', {'id': alpha})[1]['last_inference']['model'] == 'ag-fake-pro'
          and op('get', {'id': alpha})[1]['last_inference_proxy_sha256'] == digest(PROXY), op('get', {'id': alpha})[1].get('last_inference'))

    # ---- `infer`: the path the control plane falls back to -------------------------------------------------------

    status, kind, raw = op_stream(control, {'id': beta, 'proxy_id': 'px-test', 'proxy_url': PROXY, 'model': 'ag-fake-pro',
                                            'request_id': 'req_fallback', 'wire_protocol': 'openai-responses',
                                            'body': {'model': 'ag-fake-pro', 'input': 'Say hello.', 'stream': False}})
    check('infer: the same turn, on the operations socket', status == 200 and kind.startswith('text/event-stream')
          and b'response.completed' in raw and b'Hello from beta.' in raw, (status, raw[:300]))
    status, kind, raw = op_stream(control, {'id': 'gemini-' + '0' * 24, 'request_id': 'x', 'body': {'input': 'hi'}})
    check('infer: an unknown environment is not found', status == 404, raw[:200])

    # ---- proxies ---------------------------------------------------------------------------------------------------

    status, body = op('proxy-bind', {'id': alpha, 'proxy_id': 'px-other', 'proxy_url': OTHER})
    check('proxy-bind: the environment is moved to the new proxy', status == 200 and body['proxy_id'] == 'px-other'
          and read_registry()['envs']['alpha']['vm2api']['proxy_sha256'] == digest(OTHER)
          and helper.calls[-1]['op'] == 'proxy' and helper.calls[-1]['proxy_url'] == OTHER, body)
    check('proxy-bind: nothing else about the environment is stored as its identity',
          'computer_profile' not in op('get', {'id': alpha})[1])
    profile = {'machine_id': 'made-up', 'hostname': 'fake-host'}
    status, body = op('proxy-bind', {'id': alpha, 'proxy_id': 'px-other', 'proxy_url': OTHER, 'computer_profile': profile,
                                     'system_files': {'hosts': 'x'}})
    time.sleep(0.5)
    check('proxy-bind: the identity vm2api sends is kept and shown back', op('get', {'id': alpha})[1].get('computer_profile') == profile
          and json.loads((root / 'identity' / 'alpha.identity.json').read_text()) == {'computer_profile': profile, 'system_files': {'hosts': 'x'}})
    helper.refuse.add('proxy')
    status, body = op('proxy-bind', {'id': alpha, 'proxy_id': 'px-third', 'proxy_url': 'http://third:1'})
    check('proxy-bind: a proxy the helper cannot apply leaves the binding alone', status == 502 and body['code'] == 'gemini_proxy_error'
          and read_registry()['envs']['alpha']['vm2api']['proxy_sha256'] == digest(OTHER), body)
    helper.refuse.discard('proxy')
    cue('alpha', 'egress', 'failed (refused)')
    status, body = op('proxy-bind', {'id': alpha, 'proxy_id': 'px-fourth', 'proxy_url': 'http://fourth:1'})
    check('proxy-bind: a proxy the environment cannot use is put back', status == 502 and body['code'] == 'gemini_proxy_error'
          and read_registry()['envs']['alpha']['vm2api']['proxy_sha256'] == digest(OTHER)
          and [call['proxy_url'] for call in helper.calls if call['op'] == 'proxy'][-2:] == ['http://fourth:1', OTHER]
          and 'previous one is back' in body['message'], (body, [call['proxy_url'] for call in helper.calls if call['op'] == 'proxy']))
    cue('alpha', 'egress', None)
    count = len(helper.calls)
    status, body = op('refresh', {'id': alpha, 'proxy_id': 'px-other', 'proxy_url': OTHER})
    check('refresh: the binding vm2api sends is already the environment\'s', status == 200 and len(helper.calls) == count,
          helper.calls[count:])
    status, body = op('refresh', {'id': alpha, 'proxy_id': 'px-later', 'proxy_url': PROXY})
    moved = until(lambda: read_registry()['envs']['alpha']['vm2api']['proxy_sha256'] == digest(PROXY)
                  and read_registry()['envs']['alpha']['vm2api']['proxy_id'] == 'px-later', 20)
    check('refresh: a binding that differs is applied in the background, without holding the call',
          status == 200 and moved, read_registry()['envs']['alpha']['vm2api'])

    # ---- enable and disable ------------------------------------------------------------------------------------------

    status, body = op('disable', {'id': beta})
    check('disable: the environment is stopped and shown as disabled', status == 200 and body['auth_state'] == 'disabled'
          and 'beta' not in state_daemons(root, helper), body)
    status, body = op('enable', {'id': beta, 'proxy_id': 'px-test', 'proxy_url': PROXY})
    check('enable: the environment is started again', status == 200 and body['auth_state'] == 'authorized' and body['runtime_ready'], body)
    status, body = op('daemon-action', {'action': 'restart', 'account_id': beta})
    check('daemon-action: restart', status == 200 and body.get('ok') is True and helper.calls[-1]['op'] == 'restart', body)

    # ---- an environment made in the panel: create, sign in, use, delete --------------------------------------------

    made = 'gemini-' + 'c0ffee' * 4
    identity = {'computer_profile': {'machine_id': 'from-vm2api', 'hostname': 'vm2api-host'}, 'system_files': {'hosts': 'a'}}
    status, body = op('create', {'id': made, 'name': 'Made in the panel', 'proxy_id': 'px-test', 'proxy_url': PROXY, 'max_concurrency': 2,
                                 'max_sessions': 16,
                                 'computer_profile': identity['computer_profile'], 'system_files': identity['system_files'],
                                 'telemetry_enabled': True}, timeout=70)      # the control plane allows sixty seconds
    check('create: made, and the identity vm2api sent is echoed', status == 200 and body['id'] == made and body['name'] == 'Made in the panel'
          and body['computer_profile'] == identity['computer_profile'] and body['auth_state'] == 'unverified'
          and body['max_concurrency'] == 2 and body['concurrency_override'] is True
          and body['max_sessions'] == 16 and body['max_sessions_override'] is True
          and helper.calls[-1]['op'] == 'create' and helper.calls[-1]['panel']['id'] == made, body)
    check('create: up, and not signed in yet', body.get('runtime_ready') is True and body['account']['state'] == 'partial', body)
    fresh = 'v-' + made[-12:]
    check('create: listed from then on', made in [env['id'] for env in op('list')[1]['environments']])
    status, body = op('create', {'id': made, 'name': 'again', 'proxy_id': 'px-test', 'proxy_url': PROXY})
    check('create: the same id twice is a conflict', status == 409 and body['code'] == 'gemini_environment_conflict', body)
    status, body = op('create', {'id': 'gemini-' + 'abc123' * 4, 'name': 'x', 'proxy_id': 'px-test', 'proxy_url': PROXY, 'auth_method': 'api_key',
                                 'api_key': 'AIza' + 'x' * 30})
    check('create: an API key environment is not made here', status == 400 and body['code'] == 'gemini_invalid_environment', body)
    status, body = op('create', {'id': 'gemini-' + 'abc123' * 4, 'name': 'x', 'proxy_id': '', 'proxy_url': PROXY})
    check('create: a proxy is needed', status == 400, body)

    said(fresh, 'Hello from the new one.')
    status, body = op('authorize', {'id': made, 'proxy_id': 'px-test', 'proxy_url': PROXY})
    check('authorize: the official sign-in link and an attempt', status == 200 and body['url'].startswith('https://accounts.google.com/')
          and re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]{0,63}', body['attempt_id']), body)
    attempt = body['attempt_id']
    state = until(lambda: op('get', {'id': made})[1].get('auth_state') == 'authorizing' and op('get', {'id': made})[1])
    check('authorize: shown as signing in meanwhile', state and state['auth_state'] == 'authorizing', state)
    status, body = op('authorize', {'id': made, 'proxy_id': 'px-test', 'proxy_url': PROXY})
    check('authorize: not twice at once', status == 409 and body['code'] == 'gemini_environment_conflict', body)
    status, body = op('complete', {'id': made, 'attempt_id': 'no-such-attempt', 'code': 'abc'})
    check('complete: an attempt that is not under way is refused', status == 409, body)
    status, body = op('complete', {'id': made, 'attempt_id': attempt, 'code': '4/0Ab-c-def'})
    check('complete: signed in, with the account the CLI named', status == 200 and body['auth_state'] == 'authorized'
          and body['account']['email'] == 'someone@example.com', body)
    check('complete: the code went to the official CLI in the environment', [hit.get('input') for hit in hits(fresh) if hit.get('op') == 'login']
          == ['4/0Ab-c-def'], hits(fresh))
    check('complete: nothing of the sign-in is kept in the registry', 'code' not in json.dumps(read_registry()['envs'][fresh]).lower())
    check('... and from then on the panel shows it as ready, with its models', until(lambda: view(made)) is not None,
          op('get', {'id': made})[1])
    found = target(made)
    status, kind, raw = turn(found, 'openai-chat', {'model': 'ag-fake-pro', 'stream': True, 'messages': message})
    check('a turn on the environment made in the panel', status == 200 and chat_text(raw) == 'Hello from the new one.', (status, raw[:300]))

    other = 'gemini-' + 'd1ce' * 6
    status, body = op('create', {'id': other, 'name': 'Refuses', 'proxy_id': 'px-test', 'proxy_url': PROXY}, timeout=70)
    refused = 'v-' + other[-12:]
    cue(refused, 'refuselogin', '')
    said(refused, 'Hello from the refusing one.')
    status, body = op('authorize', {'id': other, 'proxy_id': 'px-test', 'proxy_url': PROXY})
    status, body = op('complete', {'id': other, 'attempt_id': body['attempt_id'], 'code': 'wrong'})
    check('complete: a sign-in the CLI did not accept is refused', status == 400 and body['code'] == 'gemini_oauth_required'
          and 'Wrong code' in body['message'], body)

    # ---- synthetic auth-expired reply, usage sign-in expiry, and WebUI login-only terminal -------------------------

    check('auth_expired_reply_state: detects exact and prefix forms without delaying normal text',
          gw_mod.auth_expired_reply_state('\n⚠ Authentication expired. Please log back in.\n') == 'expired'
          and gw_mod.auth_expired_reply_state('⚠') == 'maybe'
          and gw_mod.auth_expired_reply_state('⚠ Authentication ') == 'maybe'
          and gw_mod.auth_expired_reply_state('Hello from model') == 'normal'
          and gw_mod.auth_expired_reply_state('⚠ disk full') == 'normal')
    check('extract_oauth_code: normalizes bare codes and callback URLs while rejecting authorize/error URLs',
          vmhost_mod.extract_oauth_code('4/0AtestCode123') == '4/0AtestCode123'
          and vmhost_mod.extract_oauth_code('https://antigravity.google/oauth-callback?code=4%2F0Aweb123&state=s1') == '4/0Aweb123'
          and vmhost_mod.extract_oauth_code('https://antigravity.google/oauth-callback?error=access_denied') == ''
          and vmhost_mod.extract_oauth_code('https://accounts.google.com/o/oauth2/auth?code=4%2Fbad') == '')

    # 1) Synthetic auth-expired text with zero usage (official agy 1.5.31 behavior on revoked refresh token)
    #    must be intercepted as 503 gemini_oauth_required and mark the slot reauth_required.
    found_made = target(made)
    said(fresh, '\n⚠ Authentication expired. Please log back in.\n')
    status, kind, raw = turn(found_made, 'openai-chat', {'model': 'ag-fake-pro', 'stream': True, 'messages': message})
    body = json.loads(raw)
    check('synthetic auth-expired reply (no usage): intercepted as 503 gemini_oauth_required, never 200',
          status == 503 and not kind.startswith('text/event-stream') and body['code'] == 'gemini_oauth_required', (status, raw[:300]))
    check('synthetic auth-expired reply: panel immediately shows reauth_required and infer-admit blocks',
          op('get', {'id': made})[1].get('auth_state') == 'reauth_required'
          and op('infer-admit', {'id': made})[1].get('allowed') is False, op('get', {'id': made})[1])

    # Contrast: a real model reply echoing that text WITH real measured token usage is NOT falsely blocked.
    said('alpha', '⚠ Authentication expired. Please log back in.')
    found_alpha = target(alpha)
    counted_msg = [{'role': 'user', 'content': 'COUNTED echo'}]
    status, kind, raw = turn(found_alpha, 'openai-chat', {'model': 'ag-fake-pro', 'stream': True, 'messages': counted_msg})
    check('synthetic auth-expired guard: real turn with measured usage still returns 200',
          status == 200 and 'Authentication expired' in chat_text(raw), (status, raw[:300]))

    # 1b) Synthetic agent executor context-budget error (official agy 1.5.31 behavior when
    #     systemPrompt.append + user message exceeds trajectory token budget) must be intercepted
    #     as 400 context_length_exceeded without blaming or marking the environment reauth_required,
    #     both with zero usage (cold-start failure) and with measured usage (mid-loop step-2 failure).
    budget_banner = '⚠ agent executor error: generating and executing: serializing trajectory: no messages fit within the context token budget'
    check('synthetic_reply_state: classifies executor context-budget, generic executor, chunked prefixes, and normal prose',
          gw_mod.synthetic_reply_state(budget_banner) == 'context_too_long'
          and gw_mod.synthetic_reply_state('⚠ agent ') == 'maybe'
          and gw_mod.synthetic_reply_state('⚠ agent executor error:') == 'maybe'
          and gw_mod.synthetic_reply_state('⚠ agent executor error: generating and executing:') == 'executor_error'
          and gw_mod.synthetic_reply_state(budget_banner + '\nFollow-up line') == 'normal'
          and gw_mod.synthetic_reply_state('agent executor error: serializing trajectory: no messages fit within the context token budget') == 'normal')
    said('alpha', budget_banner)
    status, kind, raw = turn(found_alpha, 'openai-chat', {'model': 'ag-fake-pro', 'stream': True, 'messages': message})
    body = json.loads(raw)
    check('synthetic executor context-budget error (no usage): intercepted as 400 context_length_exceeded',
          status == 400 and not kind.startswith('text/event-stream') and body['code'] == 'context_length_exceeded',
          (status, raw[:300]))
    check('synthetic executor context-budget error: environment stays authorized and admitted',
          op('get', {'id': alpha})[1].get('auth_state') == 'authorized'
          and op('infer-admit', {'id': alpha})[1].get('allowed') is True, op('get', {'id': alpha})[1])
    status, kind, raw = turn(found_alpha, 'openai-chat', {'model': 'ag-fake-pro', 'stream': True, 'messages': counted_msg})
    body = json.loads(raw)
    check('synthetic executor context-budget error (with measured usage): still intercepted as 400 context_length_exceeded',
          status == 400 and not kind.startswith('text/event-stream') and body['code'] == 'context_length_exceeded',
          (status, raw[:300]))
    said('alpha', '⚠ agent executor error: unexpected internal pipeline failure')
    status, kind, raw = turn(found_alpha, 'openai-chat', {'model': 'ag-fake-pro', 'stream': True, 'messages': message})
    body = json.loads(raw)
    check('synthetic generic executor error (no usage): intercepted as 502 gemini_inference_failed without reauth_required',
          status == 502 and not kind.startswith('text/event-stream') and body['code'] == 'gemini_inference_failed'
          and op('get', {'id': alpha})[1].get('auth_state') == 'authorized', (status, raw[:300]))

    # 1c) Synthetic quota-exhausted banner (official agy 1.6.x behavior on 5h/weekly quota depletion)
    #     must be intercepted as 429 gemini_quota_exhausted preserving the reset countdown (both with
    #     zero usage and with measured usage), without marking the environment reauth_required.
    quota_banner = '⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 39m27s.'
    check('synthetic_reply_state: classifies quota banners, chunked prefixes, and normal/unbadged prose',
          gw_mod.synthetic_reply_state(quota_banner) == 'quota_exhausted'
          and gw_mod.synthetic_reply_state('⚠ You have exhausted your capacity on this model. Resets in 2h.') == 'quota_exhausted'
          and gw_mod.synthetic_reply_state('⚠ Individual ') == 'maybe'
          and gw_mod.synthetic_reply_state('⚠ Individual quota r') == 'maybe'
          and gw_mod.synthetic_reply_state('⚠ Individual quota is a concept') == 'normal'
          and gw_mod.synthetic_reply_state(quota_banner + '\nMore text') == 'normal'
          and gw_mod.synthetic_reply_state('Individual quota reached. Resets in 39m27s.') == 'normal')
    said('alpha', quota_banner)
    status, kind, raw = turn(found_alpha, 'openai-chat', {'model': 'ag-fake-pro', 'stream': True, 'messages': message})
    body = json.loads(raw)
    check('synthetic quota-exhausted banner (no usage): intercepted as 429 gemini_quota_exhausted with countdown',
          status == 429 and not kind.startswith('text/event-stream') and body['code'] == 'gemini_quota_exhausted'
          and body['message'].startswith('Individual quota reached.')
          and 'Resets in 39m27s.' in body['message']
          and not body['message'].startswith('Individual quota reached on this account: Individual quota reached')
          and op('get', {'id': alpha})[1].get('auth_state') == 'authorized', (status, raw[:300]))
    status, kind, raw = turn(found_alpha, 'openai-chat', {'model': 'ag-fake-pro', 'stream': True, 'messages': counted_msg})
    body = json.loads(raw)
    check('synthetic quota-exhausted banner (with measured usage): still intercepted as 429 gemini_quota_exhausted',
          status == 429 and not kind.startswith('text/event-stream') and body['code'] == 'gemini_quota_exhausted'
          and 'Resets in 39m27s.' in body['message'], (status, raw[:300]))
    said('alpha', 'Hello from alpha.')

    # 2) WebUI login-only virtual terminal: login!=True still refused 400; login=True drives OAuth end-to-end.
    status, body = op('terminal-start', {'id': made, 'session_id': 'ts-no', 'login': False})
    check('terminal-start: non-login interactive terminal is still refused',
          status == 400 and body['code'] == 'gemini_terminal_start_unsupported', (status, body))
    said(fresh, 'Hello after WebUI login.')
    status, body = op('terminal-start', {'id': made, 'session_id': 'ts-1', 'login': True, 'proxy_id': 'px-test', 'proxy_url': PROXY})
    check('terminal-start(login=true): starts login terminal', status == 200 and body.get('ok') is True, (status, body))
    status, io1 = op('terminal-io', {'id': made, 'session_id': 'ts-1'})
    out1 = base64.b64decode(io1.get('data') or '').decode('utf-8', 'replace')
    check('terminal-io: emits Google OAuth URL in standard base64',
          status == 200 and io1.get('closed') is False and 'https://accounts.google.com/o/oauth2/auth?' in out1, (status, io1))
    status, io_bad = op('terminal-io', {'id': made, 'session_id': 'ts-1',
                                        'input': 'https://accounts.google.com/o/oauth2/auth?client_id=bad\r'})
    out_bad = base64.b64decode(io_bad.get('data') or '').decode('utf-8', 'replace')
    check('terminal-io: rejects pasted authorize URL and keeps waiting',
          status == 200 and io_bad.get('closed') is False and 'Invalid' in out_bad, (status, out_bad))
    status, io_sub = op('terminal-io', {'id': made, 'session_id': 'ts-1',
                                        'input': '\x1b[200~https://antigravity.google/oauth-callback?code=4%2F0AwebCode99&state=s1\x1b[201~\r'})
    check('terminal-io: accepts bracketed-paste callback URL', status == 200, (status, io_sub))
    done_frame = [None]

    def poll_complete():
        st_p, fr = op('terminal-io', {'id': made, 'session_id': 'ts-1'})
        if st_p == 200 and fr.get('login_complete') is True:
            done_frame[0] = fr
            return True
        return False

    check('terminal-io: completes login with login_complete=true and refreshed environment/models',
          until(poll_complete, 10)
          and (done_frame[0].get('environment') or {}).get('auth_state') == 'authorized'
          and bool((done_frame[0].get('environment') or {}).get('models')), done_frame[0])
    login_inputs = [hit.get('input') for hit in hits(fresh) if hit.get('op') == 'login']
    check('terminal-io: extracted exact code from callback URL', login_inputs[-1:] == ['4/0AwebCode99'], login_inputs)
    check('terminal-io: post-login turn succeeds immediately',
          turn(target(made), 'openai-chat', {'model': 'ag-fake-pro', 'stream': True, 'messages': message})[0] == 200)

    # 3) terminal-stop cleanly cancels an open login terminal.
    status, body = op('terminal-start', {'id': made, 'session_id': 'ts-2', 'login': True, 'proxy_id': 'px-test', 'proxy_url': PROXY})
    check('terminal-start(second): starts cancelable login terminal', status == 200 and body.get('ok') is True, (status, body))
    status, body = op('terminal-stop', {'id': made, 'session_id': 'ts-2'})
    check('terminal-stop: stops login terminal cleanly', status == 200 and body.get('ok') is True, (status, body))
    status, io_after = op('terminal-io', {'id': made, 'session_id': 'ts-2'})
    check('terminal-io after stop: reports closed', status == 200 and io_after.get('closed') is True, (status, io_after))

    # 4) `agy usage --json` failing with `usage_failed` + `Please sign in` immediately flags reauth_required.
    cue(fresh, 'usage', json.dumps({'ok': False, 'code': 'usage_failed',
                                    'message': 'Error: Please sign in to view account usage. Launch the CLI without arguments to sign in.'}))
    time.sleep(1.3)
    status, body = op('usage-probe', {'id': made, 'proxy_url': PROXY, 'timeout_ms': 20000})
    check('usage-probe: explicit CLI sign-in failure immediately marks slot reauth_required',
          status == 502 and body['code'] == 'gemini_usage_probe_failed'
          and op('get', {'id': made})[1].get('auth_state') == 'reauth_required'
          and op('infer-admit', {'id': made})[1].get('allowed') is False, (status, body, op('get', {'id': made})[1]))
    cue(fresh, 'usage', None)

    for identifier, name in ((made, fresh), (other, refused)):
        found = target(identifier)
        status, body = op('delete', {'id': identifier})
        check('delete: the environment is gone', status == 200 and body.get('ok') is True
              and identifier not in [env['id'] for env in op('list')[1]['environments']] and name not in read_registry()['envs']
              and name not in state_daemons(root, helper), (body, name in read_registry()['envs']))
        status, kind, raw = ask('POST', found['message_path'], {'request_id': 'r', 'stream': True, 'body': {'input': 'hi'}}, control,
                                headers={'X-Kin-Internal-Token': found['token']})
        check('delete: its token is worth nothing any more', status == 404, raw[:200])
    status, body = op('delete', {'id': made})
    check('delete: what is already gone is not found', status == 404 and body['code'] == 'gemini_environment_not_found', body)

    # ---- the privileged helper itself --------------------------------------------------------------------------------

    # What its operations print is for the journal (stderr), never for the socket: so stderr is the journal here.
    journal = io.StringIO()
    with contextlib.redirect_stderr(journal):
        helper_tests(root)
    check('helper: what the operations printed went to the journal, three times', journal.getvalue().count('another proxy') == 3,
          journal.getvalue())
    adopt_tests(root)

    # ---- the check against vm2api's own client ----------------------------------------------------------------------

    facts = expand(vmcheck.EXPECTED)
    check('contract: facts as expected give nothing to report', not list(vmcheck.differences(vmcheck.EXPECTED, facts)))
    sparse = expand(vmcheck.EXPECTED)
    for wire in ('gemini', 'raw'):
        del sparse['wires'][wire]['bodyStream']        # as a measurement leaves it out: there is no such field
    check('contract: a fact nothing is expected of may be absent', not list(vmcheck.differences(vmcheck.EXPECTED, sparse)))
    changed = json.loads(json.dumps(facts))
    changed['target']['ttl'] = 30000
    changed['wires']['anthropic']['model'] = 'something-else'
    del changed['errors']['400|invalid_model|plain']
    found = sorted(where for where, _ in vmcheck.differences(vmcheck.EXPECTED, changed))
    check('contract: a changed fact is reported where it changed',
          found == ['errors.400|invalid_model|plain', 'target.ttl', 'wires.anthropic.model'], found)
    check('contract: a list is a prefix, None is anything', vmcheck._fits([403], [403, 'x']) and vmcheck._fits([None, 1], [9, 1])
          and not vmcheck._fits([400], [403]) and vmcheck._fits({'a': {'b': 1}}, {'a': {'b': 1, 'c': 2}}))

    # ---- vm2api's own client code, and its own reader of streams, against this gateway ---------------------------------

    live_contract(root, control, said)


def live_contract(root, control, said):
    """`vmhost_contract.mjs --live`: vm2api's client opens real turns on the gateway under test and, where
    vm2api's scheduler module can be loaded, its own consumer reads the streams back. Needs `node` and
    AGW_VM2API_SRC, a checkout of vm2api with its dependencies installed."""
    source, node = os.environ.get('AGW_VM2API_SRC'), shutil.which('node')
    if not (source and node):
        print('ok    vm2api\'s own client against this gateway: skipped (needs AGW_VM2API_SRC, a vm2api checkout '
              'with its dependencies installed, and node)')
        return
    for scenario, reply in (('text', 'Hello from alpha.'), ('tools', TOOL_REPLY), ('partial', 'PARTIAL_AUTH no use going on')):
        said('alpha', reply)
        done = subprocess.run([node, str(pathlib.Path(SRC) / 'agw' / 'vmhost_contract.mjs'), source, '--live', str(control),
                               '--scenario', scenario], capture_output=True, text=True, timeout=400)
        try:
            measured = json.loads(done.stdout[done.stdout.index('{'):])['live']
        except (ValueError, KeyError):
            check('vm2api\'s own client and stream reader against this gateway (%s): the probe answered' % scenario, False,
                  (done.stderr or done.stdout)[-800:])
            continue
        if os.environ.get('AGW_CONTRACT_DUMP'):
            # What was measured, to write the table down from after a vm2api upgrade.
            print(json.dumps(measured, indent=1, sort_keys=True))
        found = dict(vmcheck.differences(vmcheck.LIVE[scenario], measured))
        for where, got in sorted(found.items()):
            check('vm2api\'s own client and stream reader against this gateway (%s): %s' % (scenario, where), False,
                  'now %s' % json.dumps(got)[:300])
        if not found:
            check('vm2api\'s own client and stream reader accept what the gateway answers (%s)' % scenario, True)
    said('alpha', 'Hello from alpha.')


def op_stream(control, body):
    return ask('POST', '/infer', body, control, timeout=120)


def state_daemons(root, helper):
    """Which fake environments have a socket right now."""
    names = []
    for path in root.glob('*.sock'):
        if path.stem in ('control', 'admin'):
            continue
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
                probe.connect(str(path))
            names.append(path.stem)
        except OSError:
            pass
    return names


def expand(expected):
    """The facts as they would be measured, from the table of what is expected of them."""
    facts = {}
    for path, wanted in expected.items():
        at = facts
        keys = path.split('.')
        for key in keys[:-1]:
            at = at.setdefault(key, {})
        at[keys[-1]] = json.loads(json.dumps(wanted))
    return facts


def helper_tests(root):
    """The privileged helper with `envs` replaced: what it does for each request, and what it refuses."""
    class Envs:
        def __init__(self):
            self.calls, self.proxy, self.refuse, self.entry = [], 'http://before:1', False, {'max_workers': 2, 'memory_max': '5G', 'cpu_quota': '300%'}

        def is_valid_name(self, name):
            return bool(re.fullmatch(r'[a-z0-9][a-z0-9-]{0,23}', name or ''))

        def load_registry(self):
            return {'envs': {'alpha': dict(self.entry)}}

        def proxy_file(self, name):
            path = root / (name + '.proxy')
            path.write_text(self.proxy)
            return path

        def set_proxy(self, name, url, panel=None):
            if name not in self.load_registry()['envs']:
                raise SystemExit('no environment named %s' % name)
            self.calls.append(('proxy', name, url, panel))
            print('environment %s now leaves through another proxy' % name)
            if self.refuse:
                raise SystemExit('services did not come back')
            self.proxy = url

        def set_enabled(self, name, enabled):
            self.calls.append(('enabled', name, enabled))

        def restart(self, name):
            self.calls.append(('restart', name))

        def set_workers(self, name, limit, restart=False):
            self.calls.append(('workers', name, limit, restart))

        def vm2api_patch(self, environment, **fields):
            self.calls.append(('record', environment, fields))

        def store_identity(self, name, identity):
            self.calls.append(('identity', name, identity))

        def remove(self, name, yes=False):
            self.calls.append(('remove', name, yes))

        def create(self, name, url, **options):
            self.calls.append(('create', name, url, options))

    envs = Envs()
    answer = hostadmin.handle({'op': 'proxy', 'name': 'alpha', 'proxy_url': 'http://after:2', 'proxy_id': 'px-2', 'proxy_sha256': 'd2'}, envs)
    check('helper: a proxy change answers with what the environment used before', answer == {
        'ok': True, 'result': {'previous': 'http://before:1'}} and envs.proxy == 'http://after:2'
        and envs.calls[-1][3] == {'proxy_id': 'px-2', 'proxy_sha256': 'd2'}, answer)
    envs.refuse = True
    answer = hostadmin.handle({'op': 'proxy', 'name': 'alpha', 'proxy_url': 'http://broken:3'}, envs)
    check('helper: a refused proxy change still says what the environment used before', answer['ok'] is False
          and answer['previous'] == 'http://after:2' and 'services did not come back' in answer['error']
          and 'another proxy' not in json.dumps(answer), answer)
    envs.refuse = False
    answer = hostadmin.handle({'op': 'proxy', 'name': '../etc', 'proxy_url': 'http://x:1'}, envs)
    check('helper: a name that is not an environment\'s is refused before anything is done', answer['ok'] is False and len(envs.calls) == 2, answer)
    answer = hostadmin.handle({'op': 'proxy', 'name': 'beta', 'proxy_url': 'http://x:1'}, envs)
    check('helper: an environment that does not exist is refused', answer['ok'] is False, answer)
    answer = hostadmin.handle({'op': 'workers', 'name': 'alpha', 'max_workers': 4, 'restart': True}, envs)
    check('helper: the number of workers is passed on', answer['ok'] and envs.calls[-1] == ('workers', 'alpha', 4, True), answer)
    answer = hostadmin.handle({'op': 'workers', 'name': 'alpha', 'max_workers': 129}, envs)
    check('helper: ... within what an environment takes', answer['ok'] is False and envs.calls[-1][2] == 4, answer)
    answer = hostadmin.handle({'op': 'record', 'name': 'alpha', 'proxy_id': 'px-9', 'email': 'someone@example.com', 'telemetry': False,
                               'signed_in_at': '2026-12-11T00:00:00Z', 'identity': {'computer_profile': {'a': 1}}}, envs)
    check('helper: a record keeps what it was given and nothing else', answer['ok'] and envs.calls[-2][2] == {
        'proxy_id': 'px-9', 'email': 'someone@example.com', 'telemetry': False, 'signed_in_at': '2026-12-11T00:00:00Z'}
          and envs.calls[-1] == ('identity', 'alpha', {'computer_profile': {'a': 1}}), envs.calls[-2:])
    answer = hostadmin.handle({'op': 'record', 'name': 'alpha', 'max_sessions': 20, 'max_sessions_override': True,
                               'concurrency_override': False}, envs)
    check('helper: record accepts capacity override fields', answer['ok'] and envs.calls[-1][2] == {
        'max_sessions': 20, 'max_sessions_override': True, 'concurrency_override': False}, answer)
    answer = hostadmin.handle({'op': 'record', 'name': 'alpha', 'max_sessions': 257}, envs)
    check('helper: record refuses out-of-range max_sessions', answer['ok'] is False, answer)
    answer = hostadmin.handle({'op': 'record', 'name': 'alpha', 'email': 'two\nlines'}, envs)
    check('helper: nothing that is not one short line is recorded', answer['ok'] is False, answer)
    answer = hostadmin.handle({'op': 'enabled', 'name': 'alpha', 'enabled': False}, envs)
    check('helper: stopping an environment', answer['ok'] and envs.calls[-1] == ('enabled', 'alpha', False), answer)
    answer = hostadmin.handle({'op': 'create', 'name': 'gamma', 'proxy_url': 'http://x:1', 'max_workers': 3,
                               'identity': {'computer_profile': {}}, 'panel': {'id': 'gemini-' + 'a' * 24, 'name': 'Gamma', 'proxy_id': 'px-1'}}, envs)
    check('helper: creating passes on what vm2api sent', answer['ok'] and envs.calls[-1][3]['max_workers'] == 3
          and envs.calls[-1][3]['identity'] == {'computer_profile': {}} and envs.calls[-1][3]['panel']['id'] == 'gemini-' + 'a' * 24, answer)
    answer = hostadmin.handle({'op': 'create', 'name': 'gamma', 'proxy_url': 'http://x:1'}, envs)
    check('helper: creating needs what vm2api sent', answer['ok'] is False, answer)
    answer = hostadmin.handle({'op': 'remove', 'name': 'alpha'}, envs)
    check('helper: removing does not ask again', answer['ok'] and envs.calls[-1] == ('remove', 'alpha', True), answer)
    answer = hostadmin.handle({'op': 'restart', 'name': 'alpha'}, envs)
    check('helper: restarting', answer['ok'] and envs.calls[-1] == ('restart', 'alpha'), answer)
    answer = hostadmin.handle({'op': 'become-root', 'name': 'alpha'}, envs)
    check('helper: nothing else is done', answer['ok'] is False and 'unknown helper operation' in answer['error'], answer)
    answer = hostadmin.handle({'op': 'proxy', 'name': 'alpha', 'proxy_url': 'http://last:9'}, envs)
    check('helper: what an operation printed never ends up in the answer',
          answer == {'ok': True, 'result': {'previous': 'http://after:2'}}, answer)


def adopt_tests(root):
    """`envs.adopt`, `envs.vm2api_patch` and `envs.vm2api_forget` on a temporary registry, without root."""
    box = root / 'adopt-box'
    box.mkdir(exist_ok=True)
    reg_file = box / 'envs.json'
    state = {'envs': {'alpha': {'enabled': True, 'max_workers': 2, 'uid': 30010, 'hostname': 'agw-a', 'created': stamp()}}}
    reg_file.write_text(json.dumps(state))
    proxy_path = box / 'alpha.proxy'
    proxy_path.write_text(PROXY + '\n')
    ident_path = box / 'alpha.identity.json'
    ident_path.write_text('{"computer_profile": {}}\n')

    saved = (envs.need_root, envs.load_registry, envs.save_registry, envs.proxy_file, envs.identity_file)
    try:
        envs.need_root = lambda: None
        envs.load_registry = lambda: json.loads(reg_file.read_text())
        envs.save_registry = lambda data: reg_file.write_text(json.dumps(data))
        envs.proxy_file = lambda name: box / (name + '.proxy')
        envs.identity_file = lambda name: box / (name + '.identity.json')

        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            envs.adopt('alpha', proxy_id='px-adopt1')
        rec = json.loads(reg_file.read_text())['envs']['alpha'].get('vm2api') or {}
        check('adopt: registers the environment with its default name and proxy digest',
              rec.get('id') == vm2api_id('alpha') and rec.get('name') == 'alpha'
              and rec.get('proxy_id') == 'px-adopt1' and rec.get('proxy_sha256') == digest(PROXY), rec)

        added = rec.get('added')
        with contextlib.redirect_stdout(io.StringIO()):
            envs.adopt('alpha', display_name='Alpha Panel', proxy_id='px-adopt2')
        rec = json.loads(reg_file.read_text())['envs']['alpha'].get('vm2api') or {}
        check('adopt: updates panel display name and proxy without losing id or added',
              rec.get('id') == vm2api_id('alpha') and rec.get('added') == added
              and rec.get('name') == 'Alpha Panel' and rec.get('proxy_id') == 'px-adopt2', rec)

        patched = envs.vm2api_patch('alpha', name='Renamed', email='alpha@example.com', proxy_id=None)
        check('vm2api_patch: accepts panel name alongside environment without clashing and skips None',
              patched.get('name') == 'Renamed' and patched.get('email') == 'alpha@example.com'
              and patched.get('proxy_id') == 'px-adopt2', patched)

        for label, call in (
            ('missing env', lambda: envs.adopt('nope', proxy_id='px-1')),
            ('bad proxy id', lambda: envs.adopt('alpha', proxy_id='bad id!')),
            ('multiline display name', lambda: envs.adopt('alpha', display_name='a\nb', proxy_id='px-1')),
        ):
            try:
                call()
                check('adopt: refuses %s' % label, False)
            except SystemExit:
                check('adopt: refuses %s' % label, True)

        with contextlib.redirect_stdout(io.StringIO()):
            envs.vm2api_forget('alpha')
        after = json.loads(reg_file.read_text())['envs']['alpha']
        check('vm2api_forget: clears panel record and identity while keeping the environment',
              'vm2api' not in after and not ident_path.exists() and after.get('hostname') == 'agw-a', after)
    finally:
        envs.need_root, envs.load_registry, envs.save_registry, envs.proxy_file, envs.identity_file = saved


if __name__ == '__main__':
    main()
