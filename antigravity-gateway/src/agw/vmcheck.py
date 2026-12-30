"""`agw vm2api`: what vm2api is told about the environments, and whether the installed vm2api still talks to
its Gemini host the way this gateway answers it.

    agw vm2api status                 what the control plane gets from the gateway right now
    agw vm2api check [--source DIR]   the gateway answers on its socket; the control-plane container sees that
                                      socket; vm2api's own host client, run from the container (or from DIR, a
                                      checkout of vm2api), still behaves as the gateway expects; the panel lists
                                      what the gateway lists. Run it after every vm2api upgrade.
    agw vm2api check --dump           only print what was measured about vm2api's client

Nothing here sends a model request or touches an account. No key is printed: the panel's key is read on
the host and held in memory, and only the ids of environments are compared."""
import http.client
import json
import socket
import subprocess
import sys
from pathlib import Path

from . import VERSION
from .common import VM2API_SOCK

HERE = Path(__file__).resolve().parent
PROBE = HERE / 'vmhost_contract.mjs'
VM2API_DIR = Path('/opt/vm2api')
CONTAINER_ROOT = '/opt/vm2api'
CONTAINER_SOCKET = '/run/vm2api-gemini/control.sock'
STOCK_HOST_UNITS = ('vm2api-gemini.service', 'vm2api-gemini-maintenance.service')
IDENTIFIER = 'gemini-a1b2c3d4a1b2c3d4a1b2c3d4'

# What vm2api's control plane does, as measured by `vmhost_contract.mjs` and first written down from
# v2.0.167. Each entry is something the gateway (`vmhost.py`) depends on it to keep doing; `None` stands
# for a fact that is only reported. Measured again after every vm2api upgrade, by `agw vm2api check`
# against the installed one and by `tests/test_vmhost.py` against a checkout.
WIRES = ('anthropic', 'openai-chat', 'openai-responses', 'gemini', 'raw')
OPENAI_WIRES = ('openai-chat', 'openai-responses')
EXPECTED = {
    'host.socket': CONTAINER_SOCKET,
    'host.answered': True,
    'host.request': {'method': 'POST', 'url': '/list', 'type': 'application/json', 'body': '{"marker":1}'},
    # How a refusal from the host reaches the control plane. Codes the gateway sends are shown as they are.
    'host.refusals': {
        '429|gemini_quota_exhausted': 'gemini_quota_exhausted', '404|-': 'gemini_environment_not_found',
        '401|-': 'gemini_oauth_required', '403|-': 'gemini_account_ineligible', '409|-': 'gemini_environment_conflict',
        '504|-': 'gemini_inference_timeout', '503|-': 'gemini_host_failed',
        '400|gemini_token_refresh_unsupported': 'gemini_token_refresh_unsupported',
        '400|gemini_invalid_request': 'gemini_invalid_request', '400|Not_A_Code': 'gemini_host_failed',
    },
    'host.absent': 'gemini_host_unavailable',
    'target.kept': True, 'target.ttl': 110000, 'target.message': '/internal/%s/messages' % IDENTIFIER,
    'target.cancel': '/internal/%s/cancel' % IDENTIFIER,
    'target.wires': {name: True for name in WIRES},
    'target.relativeSocketKept': False, 'target.shortTokenKept': False, 'target.outsideInternalKept': False,
    'target.askedAgainAfterTtl': 2,
    # An environment the host does not know: a 404 from `infer-target` makes the control plane give up on
    # the direct path for every environment for five minutes; any other status only fails that request.
    # So the gateway answers 410 there, and 404 only on `infer`.
    'target.unknown': {'refused': True, 'othersAsked': False, 'asked': 1},
    'target.gone': {'refused': True, 'othersAsked': True, 'asked': 2},
    # A refused token or a missing environment makes the control plane try the host's `infer` instead;
    # an answer that is not an event stream is a failure, as the gateway only answers streams.
    'fallback.unauthorized': 'fallback', 'fallback.missing': 'fallback',
    'fallback.notAStream': 'gemini_inference_failed',
    'fallback.compactMissing': '/internal/%s/messages' % IDENTIFIER,
    'cancel': {'ok': True, 'url': '/internal/%s/cancel' % IDENTIFIER, 'tokenGiven': True, 'body': '{"request_id":"req_1"}'},
    # How a refusal before a turn has begun is understood: status, code, retryable, failoverable,
    # tripCircuit, localError.
    'errors': {
        '429|gemini_quota_exhausted|individual': [429, 'gemini_quota_exhausted', False, True, None, False],
        '429|gemini_quota_exhausted|plain': [429, 'gemini_quota_exhausted', False, False, None, False],
        '503|gemini_operation_busy|plain': [503, 'gemini_operation_busy', False, True, False, True],
        '503|native_unavailable|plain': [503, 'gemini_native_worker_unavailable', False, True, None, True],
        '503|gemini_oauth_required|plain': [401, 'gemini_oauth_required'],
        '403|gemini_account_ineligible|plain': [403, 'gemini_account_ineligible'],
        '403|gemini_account_verification_required|plain': [403, 'gemini_account_verification_required'],
        '403|gemini_account_suspended|plain': [403, 'gemini_account_suspended'],
        '403|gemini_location_unsupported|plain': [403, 'gemini_location_unsupported'],
        '403|gemini_client_unsupported|plain': [403, 'gemini_client_unsupported'],
        '504|gemini_inference_timeout|plain': [504, 'gemini_inference_timeout'],
        # The request's own fault: not retried, no other account tried, nothing held against this one.
        '400|invalid_model|plain': [400, 'gemini_invalid_request', False, False, False, True],
        '400|context_length_exceeded|plain': [400, 'gemini_invalid_request', False, False, False, True],
        '400|invalid_request|plain': [400, 'gemini_invalid_request', False, False, False, True],
        '502|gemini_inference_failed|plain': [502, 'gemini_inference_failed'],
        '499|gemini_inference_cancelled|plain': [499, 'gemini_inference_cancelled', False, False, False, False],
    },
}
for _wire, _model in (('anthropic', 'anti-claude-sonnet-5-5'), ('openai-chat', 'gemini-4-neon'), ('openai-responses', 'gemini-4-neon'),
                      ('gemini', 'gemini-4-neon'), ('raw', 'gemini-4-neon')):
    # What a turn looks like on the socket: the envelope holds the request as the client sent it, with
    # the model vm2api chose, and `stream` lifted to true for the protocols that have the field.
    EXPECTED['wires.%s' % _wire] = {
        'ok': True, 'url': '/internal/%s/messages' % IDENTIFIER, 'type': 'application/json', 'wire': _wire, 'tokenGiven': True,
        'host': 'localhost', 'providerHeader': _wire in OPENAI_WIRES, 'ephemeralHeader': False,
        'envelopeKeys': ['body', 'gateway_policy', 'request_id', 'stream'], 'stream': True, 'model': _model,
        'bodyStream': True if _wire not in ('gemini', 'raw') else None,
    }
for _wire in ('gemini', 'raw'):
    # The Gemini wire gets a body cleaned by vm2api: its own tools only, and of the generation config
    # only what it passes on. The gateway's parser relies on both.
    EXPECTED['wires.%s' % _wire].update({
        'bodyKeys': ['contents', 'generationConfig', 'model', 'systemInstruction', 'toolConfig', 'tools'],
        'tools': '[{"functionDeclarations":[{"name":"f","parameters":{"type":"object"}}]},{"googleSearch":{}}]',
        'generationConfig': '{"thinkingConfig":{"thinkingLevel":"high"}}',
    })

# What `tests/test_vmhost.py` measures against a gateway running on stand-in environments: a turn in
# each wire protocol, opened by vm2api's own client and read back by the scheduler's own consumer of
# these streams. Written down from v2.0.167 as well; `None` stands for "no failure was reported".
# The stand-in environment always reports 120 input tokens, which is how it is checked that the usage
# of a turn reaches vm2api on every wire.
LIVE = {
    scenario: {'consumer': 'ok', 'target': True}
    for scenario in ('text', 'tools', 'partial')
}
for _wire in WIRES:
    LIVE['text'][_wire] = {'opened': True, 'framesAreJson': True, 'ended': True, 'consumed': True, 'text': 'Hello from alpha.',
                           'finish': 'stop', 'toolCalls': [], 'usageInput': 120, 'failure': None}
    LIVE['tools'][_wire] = {'opened': True, 'framesAreJson': True, 'ended': True, 'consumed': True, 'text': '',
                            'finish': 'tool', 'toolCalls': [['get_weather', '{"city":"Paris"}']], 'usageInput': 120, 'failure': None}
    # Text first, then the environment gives out for want of a sign-in: what vm2api makes of the error
    # frame the gateway puts into the stream then.
    LIVE['partial'][_wire] = {'opened': True, 'ended': False, 'consumed': False, 'failure': [401, 'gemini_oauth_required']}


class _Unix(http.client.HTTPConnection):
    """HTTP over a Unix socket, for the gateway's own sockets."""

    def __init__(self, path, timeout=30):
        super().__init__('localhost', timeout=timeout)
        self.target = str(path)

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.target)


def ask(method, path, body=None, target=VM2API_SOCK, timeout=30):
    """One request to the gateway's socket for vm2api: the status and the parsed JSON, or None."""
    connection = _Unix(target, timeout)
    try:
        connection.request(method, path, body=json.dumps(body).encode() if body is not None else None,
                           headers={'Content-Type': 'application/json'})
        response = connection.getresponse()
        data = response.read()
    finally:
        connection.close()
    try:
        return response.status, json.loads(data) if data else None
    except ValueError:
        return response.status, None


def listed():
    """What the gateway tells vm2api, read from its socket: the environments, or a refusal."""
    status, view = ask('POST', '/list')
    if status != 200 or not isinstance(view, dict) or not isinstance(view.get('environments'), list):
        raise SystemExit('the gateway does not answer as vm2api\'s Gemini host on %s (HTTP %s): %s' % (
            VM2API_SOCK, status, json.dumps(view, ensure_ascii=False)[:300] if view is not None else 'no answer'))
    return view


def status():
    view = listed()
    if not view['environments']:
        print('vm2api is told about no environment. Make one in its panel, or: agw vm2api adopt <name> --proxy-id <id>')
        return
    print('%-32s %-22s %-15s %-6s %-6s %-9s %s' % ('id in vm2api', 'shown as', 'sign-in', 'daemon', 'models', 'proxy', 'last turn'))
    for env in view['environments']:
        last = env.get('last_inference') or {}
        print('%-32s %-22s %-15s %-6s %-6d %-9s %s' % (
            env.get('id'), str(env.get('name'))[:22], env.get('auth_state'), 'up' if env.get('runtime_ready') else 'down',
            len(env.get('models') or []), env.get('proxy_id'), (last.get('state') or '-') + (' ' + last['model'] if last.get('model') else '')))
    print('socket %s; the control-plane container sees it as %s' % (VM2API_SOCK, CONTAINER_SOCKET))


def _env_value(name, default=None):
    path = VM2API_DIR / '.env'
    if not path.is_file():
        return default
    for line in path.read_text().splitlines():
        if line.startswith(name + '='):
            return line.split('=', 1)[1].strip().strip('"').strip("'") or default
    return default


def _tool(*args, stdin=None, timeout=120):
    try:
        done = subprocess.run(args, input=stdin, capture_output=True, text=True, timeout=timeout)
    except (OSError, subprocess.TimeoutExpired) as problem:
        return None, str(problem)[:200]
    return done.returncode, (done.stdout or '') + (done.stderr or '')


def _container():
    """The control-plane container, by the name its .env gives or the default; None when there is none."""
    name = _env_value('VM2API_CONTAINER_NAME', 'vm2api')
    code, out = _tool('docker', 'ps', '--filter', 'name=^/%s$' % name, '--format', '{{.ID}}')
    return (out.strip().splitlines() or [None])[0] if code == 0 else None


def measure(source=None, container=None):
    """Run vm2api's own host client against a small server: from a checkout, or inside the container."""
    if source:
        code, out = _tool('node', str(PROBE), str(source))
    elif container:
        code, out = _tool('docker', 'exec', '-i', container, 'node', '--input-type=module', '-', CONTAINER_ROOT, stdin=PROBE.read_text())
    else:
        return None, 'no control-plane container was found'
    if code != 0:
        return None, out.strip()[-400:]
    try:
        return json.loads(out), None
    except ValueError:
        return None, 'the measurement did not print JSON: ' + out.strip()[-200:]


def _is_nodeless_container_error(detail):
    text = str(detail or '')
    return ('不含 Node.js' in text) or ('node: not found' in text) or ('No such file or directory' in text and 'node' in text)


def _at(facts, path):
    value = facts
    for key in path.split('.'):
        if not isinstance(value, dict) or key not in value:
            return None, False
        value = value[key]
    return value, True


def _fits(expected, actual):
    """Whether `actual` carries `expected`: a list is a prefix (None in it matches anything), a dict is a
    subset, anything else has to be equal."""
    if expected is None:
        return True
    if isinstance(expected, dict):
        return isinstance(actual, dict) and all(key in actual and _fits(wanted, actual[key]) for key, wanted in expected.items())
    if isinstance(expected, list):
        return isinstance(actual, list) and len(actual) >= len(expected) and all(_fits(wanted, got) for wanted, got in zip(expected, actual))
    return expected == actual


def differences(expected, facts, prefix=''):
    """Every fact that is not as expected, as (where, what was measured instead; None when absent).
    An expected table that is itself a table is gone into, so that each fact is named on its own.
    A fact of which nothing particular is expected (None) is not reported, whether it was measured or not:
    a measurement leaves out what does not apply, such as the `stream` field of a Gemini turn body."""
    for path, wanted in expected.items():
        if wanted is None:
            continue
        got, present = _at(facts, path)
        where = prefix + path
        if not present:
            yield where, None
        elif isinstance(wanted, dict):
            if isinstance(got, dict):
                yield from differences(wanted, got, where + '.')
            else:
                yield where, got
        elif not _fits(wanted, got):
            yield where, got


def leaves(expected):
    """How many single facts an expected table holds."""
    return sum(leaves(value) if isinstance(value, dict) else 1 for value in expected.values())


def check(source=None, dump=False):
    good, bad = 0, 0

    def say(ok, what, detail=None):
        nonlocal good, bad
        good, bad = good + ok, bad + (not ok)
        print('%s  %s%s' % ('PASS' if ok else 'FAIL', what, ': ' + str(detail) if detail is not None and not ok else ''))

    code, view = ask('GET', '/', timeout=10)
    say(code == 200 and isinstance(view, dict) and str(view.get('service', '')).startswith('antigravity-gateway'),
        'the gateway answers vm2api on %s' % VM2API_SOCK, 'HTTP %s' % code)
    try:
        view = listed()
    except SystemExit as problem:
        say(False, 'the gateway lists environments', problem)
        view = {'environments': []}
    if view['environments']:
        say(all(env.get('id') and env.get('proxy_id') for env in view['environments']),
            'every environment has an id and a proxy as vm2api needs them')
    container = _container()
    if container is None:
        say(False, 'the control-plane container is running', 'no container named %s' % _env_value('VM2API_CONTAINER_NAME', 'vm2api'))
    else:
        code, out = _tool('docker', 'exec', container, 'sh', '-c',
                          'test -S "${KIN_GEMINI_HOST_SOCKET:-%s}"' % CONTAINER_SOCKET)
        say(code == 0, 'the control-plane container sees the gateway\'s socket', out.strip()[-200:] or 'not found in the container')
    facts, failure = measure(source, container)
    if facts is None:
        if source is None and container is not None and _is_nodeless_container_error(failure):
            print('SKIP  vm2api\'s legacy Node.js host client probe: pure-Rust container has no Node.js (pass --source DIR on a Node checkout to run it)')
        else:
            say(False, 'vm2api\'s host client could be measured', failure)
    else:
        if dump:
            print(json.dumps(facts, indent=1, sort_keys=True))
        for path, got in differences(EXPECTED, facts):
            say(False, 'vm2api still does it the way the gateway answers', '%s is now %s' % (path, json.dumps(got)[:200]))
        say(not list(differences(EXPECTED, facts)),
            'vm2api\'s host client does everything the gateway depends on (%d facts)' % leaves(EXPECTED))
    # The panel: does the control plane list what the gateway lists? That is the wiring itself.
    key, port = _env_value('VM2API_API_KEY'), _env_value('PORT', '8787')
    ids = {env.get('id') for env in view['environments']}
    if not key:
        say(False, 'the panel lists the gateway\'s environments', 'no panel key in %s' % (VM2API_DIR / '.env'))
    else:
        connection = http.client.HTTPConnection('127.0.0.1', int(port), timeout=20)
        try:
            connection.request('GET', '/api/panel/gemini', headers={'Authorization': 'Bearer ' + key})
            response = connection.getresponse()
            body = json.loads(response.read() or b'{}')
        except (OSError, ValueError) as problem:
            say(False, 'the panel lists the gateway\'s environments', type(problem).__name__)
        else:
            connection.close()
            shown = {env.get('id') for env in (body.get('data') or {}).get('environments') or []} if response.status == 200 else None
            say(shown == ids, 'the panel lists the gateway\'s environments',
                'HTTP %s, listed %s, gateway has %s' % (response.status, sorted(shown or []), sorted(ids)))
    running = [unit for unit in STOCK_HOST_UNITS if _tool('systemctl', 'is-active', '--quiet', unit)[0] == 0]
    print('INFO  vm2api %s; gateway %s; vm2api\'s own Gemini host services running: %s' % (
        (VM2API_DIR / 'VERSION').read_text().strip() if (VM2API_DIR / 'VERSION').is_file() else 'not installed here',
        VERSION, ', '.join(running) or 'none'))
    if running:
        print('INFO  while the control plane is pointed at the gateway, the services above are not used; with'
              ' VM2API_GEMINI_HOST=gateway in its .env, the installer\'s prepare-gemini stops them and keeps them down')
    print('%d passed, %d failed' % (good, bad))
    return 1 if bad else 0
