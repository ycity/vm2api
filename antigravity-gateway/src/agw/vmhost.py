"""The part of the gateway that vm2api's control plane talks to as its "Gemini host".

vm2api keeps no Gemini environments of its own: over one Unix socket it asks a host to list, create,
sign in, bind, schedule and run them. Its own host needs a patched CLI and a paid seat; this module
answers the same calls with the gateway's environments, which run the unmodified official CLI. So the
vm2api panel lists, creates and schedules these environments, and its scheduler sends each request to
the one it chose. Nothing in vm2api is modified for this: its container is pointed here by one variable.

Two kinds of traffic arrive on the socket:
  - the host operations, JSON in and JSON out (`/list`, `/create`, `/authorize`, `/infer-target`, ...);
  - the turns themselves (`/internal/<id>/messages`): the control plane posts an envelope holding the
    request as the client sent it and reads the answer back as server-sent events in the same protocol.
    They are answered by the gateway's own protocol handlers, on the one environment vm2api named.

What is deliberately not done here: the machine identity vm2api generates for a new environment is
stored and shown back but never applied (the environment keeps the identity it was created with);
refresh tokens are never held, so there is no token refresh to serve; the calls that only make sense
for vm2api's own runtime (seat licences, payload repair, terminals, fingerprint resets, credential
export, refresh-token import) are refused by name; and the account's usage is not read from Google on
every request, because the control plane asks every minute by default. No profile file is opened
anywhere below. `tests/test_vmhost.py` pins this against a fake; `agw vm2api check` pins the other
side, the installed vm2api, after one of its upgrades."""
import asyncio
import base64
import contextlib
import functools
import hashlib
import json
import os
import queue
import re
import secrets
import socket
import threading
import time
from concurrent import futures
from http.server import ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from . import VERSION, protocols, rpc
from .api import ApiError
from .common import (ADMIN_SOCK, IDENTITY_DIR, PANEL_TITLE_RE, REMOTE_SOCK, VM2API_ID_RE, VM2API_SOCK, load_registry, log,
                     now, panel_name)

DEFAULTS = {'socket': str(VM2API_SOCK), 'admin': str(ADMIN_SOCK), 'remote': REMOTE_SOCK, 'identity_dir': str(IDENTITY_DIR),
            'probe_seconds': 0,         # 0 (asked-only): discover once on boot / after sign-in; >0 enables periodic auth probe
            'usage_seconds': 1800,      # legacy fallback key kept for compatibility with older configs
            'usage_spacing': 300,       # least time between two automatic usage queries of one environment; 0: only on request
            'ttl_ms': 110000, 'busy_seconds': 20}
TOKEN_SECONDS = 130            # the control plane keeps a target for ttl_ms and reuses its token
BUSY_RETRY_SECONDS = 60       # a quota query refused because a turn was running is asked again after this
USAGE_TIMEOUT = 30            # as long as `agy usage` is given, which is what T3 Code gives it
OPERATION = re.compile(r'^[a-z][a-z-]{0,40}$')
MODEL = re.compile(r'^[a-z0-9][a-z0-9._-]{0,99}$')
PROXY_ID = re.compile(r'^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$')
INTERNAL = re.compile(r'^/internal/(?:v1/accounts/)?(gemini-[0-9a-f]{24})/(messages|cancel|responses/compact|images/[a-z]+)$')
WIRES = ('anthropic', 'openai-chat', 'openai-responses', 'gemini', 'raw')
WIRE_MODULE = {'anthropic': protocols.anthropic, 'openai-chat': protocols.openai_chat,
               'openai-responses': protocols.openai_responses, 'gemini': protocols.gemini, 'raw': protocols.gemini}
# What the body of each wire protocol starts with, as the control plane forwards it.
WIRE_KEYS = {'anthropic': 'messages', 'openai-chat': 'messages', 'openai-responses': 'input', 'gemini': 'contents',
             'raw': 'contents'}
GOOGLE = re.compile(r'^(gemini|imagen|veo|gemma)')
CLAUDE = re.compile(r'^claude-')
STREAM_HEAD = (('Content-Type', 'text/event-stream'), ('Cache-Control', 'no-cache'), ('Connection', 'close'))
UNSUPPORTED = {
    'authorize-rt': 'refresh tokens cannot be imported: an environment is signed in only through the official Google page',
    'token-refresh': 'the official CLI renews its own sign-in; nothing here holds a token to refresh',
    'credential-json': 'credentials are never read out of an environment',
    'fingerprint-reset': 'this gateway does not change what an environment looks like to Google',
    'redeem': 'no seat or release code applies here',
    'license-machine-code': 'no seat is needed for these environments',
    'license-activate': 'no seat is needed for these environments',
    'license-status': 'no seat is needed for these environments',
    'license-clear': 'no seat is needed for these environments',
    'ensure-payload': 'the runtime is managed with: agw runtime',
    'install-payload': 'the runtime is managed with: agw runtime',
    'logout': 'to remove a sign-in, delete the environment',
    'apply-policy': 'this gateway takes no policy payload',
    'maintenance-status': 'the runtime is managed with: agw runtime',
    'maintenance-quiesce': 'the runtime is managed with: agw runtime',
    'maintenance-sandbox': 'the runtime is managed with: agw runtime',
    'test-chat': 'turns are sent through /internal/<id>/messages',
    'test-chat-cancel': 'turns are cancelled through /internal/<id>/cancel',
}
# How a refusal from the gateway's own handlers is told to vm2api, which reads the status and the code
# and decides from them whether to cool the environment down, try another one, or blame the request.
CODES = {
    'quota_exhausted': (429, 'gemini_quota_exhausted'), 'environment_busy': (503, 'gemini_operation_busy'),
    'environment_unavailable': (503, 'native_unavailable'), 'environment_unreachable': (503, 'native_unavailable'),
    'no_environment_available': (503, 'native_unavailable'), 'environment_needs_login': (503, 'gemini_oauth_required'),
    'timeout': (504, 'gemini_inference_timeout'), 'context_too_long': (400, 'context_length_exceeded'),
    'model_not_found': (400, 'invalid_model'), 'bad-request': (400, 'invalid_request'),
    'invalid_request_error': (400, 'invalid_request'),
}
# What Google said, as the official CLI reported it, and what vm2api calls each case.
REASONS = (('TOS_VIOLATION', 'ineligible', 'gemini_account_ineligible'),
           ('ACCOUNT_SUSPENDED', 'ineligible', 'gemini_account_suspended'),
           ('ACCOUNT_INELIGIBLE', 'ineligible', 'gemini_account_ineligible'),
           ('SUBSCRIPTION_REQUIRED', 'ineligible', 'gemini_account_ineligible'),
           ('VALIDATION_REQUIRED', 'verification_required', 'gemini_account_verification_required'),
           ('LOCATION_INELIGIBLE', 'location_unsupported', 'gemini_location_unsupported'),
           ('UNSUPPORTED_CLIENT', 'client_unsupported', 'gemini_client_unsupported'))
USAGE_AUTH_EXPIRED = re.compile(
    r'please\s+sign\s+in|authentication\s+expired|not\s+signed\s+in|invalid_grant|token\s+has\s+been\s+expired|log\s+back\s+in|re-?authenticate',
    re.I,
)
MAX_TERMINAL_OUTPUT = 16 * 1024
TERMINAL_IDLE_SECONDS = 600
ANSI_PASTE = re.compile(r'\x1b\[20[01]~')
CODE_PART = re.compile(r'^[A-Za-z0-9._~+/%=-]+$')


def extract_oauth_code(raw):
    """Normalize an authorization code or full callback URL pasted into `/complete` or the WebUI
    login terminal. Rejects accidentally pasted Google authorize URLs and callback error URLs."""
    text = str(raw or '').strip()
    if not text or len(text) > 3500 or '\n' in text or '\r' in text:
        return ''
    if re.match(r'^https?://', text, re.I):
        if any(ch.isspace() for ch in text):
            return ''
        try:
            parsed = urlsplit(text)
        except ValueError:
            return ''
        if parsed.username or parsed.password:
            return ''
        if parsed.hostname == 'accounts.google.com' and parsed.path == '/o/oauth2/auth':
            return ''
        params = parse_qs(parsed.query, keep_blank_values=False)
        if 'error' in params or len(params.get('code') or []) != 1:
            return ''
        code = params['code'][0].strip()
        return code if 4 <= len(code) <= 2048 and CODE_PART.match(code) else ''
    if 'code=' in text:
        query = text.split('?', 1)[1] if '?' in text else text
        params = parse_qs(query, keep_blank_values=False)
        if 'error' in params or len(params.get('code') or []) != 1:
            return ''
        code = params['code'][0].strip()
        return code if 4 <= len(code) <= 2048 and CODE_PART.match(code) else ''
    return text if 4 <= len(text) <= 2048 and CODE_PART.match(text) else ''


def usage_auth_expired(answer):
    """True when `agy usage --json` explicitly failed because the account sign-in is gone."""
    return bool(isinstance(answer, dict) and not answer.get('ok') and answer.get('code') == 'usage_failed'
                and USAGE_AUTH_EXPIRED.search(str(answer.get('message') or '')))


class Problem(Exception):
    """A refusal in the form the control plane understands: an HTTP status and a `gemini_…` code."""

    def __init__(self, status, code, message):
        super().__init__(message)
        self.status, self.code = status, code


def _base(model):
    """Strip vm2api's Antigravity routing prefix (`anti-` for Claude, `ag-` for other 3P models)."""
    if model.startswith('anti-claude-'):
        return model[5:]
    if model.startswith('ag-'):
        return model[3:]
    return model


def public(model):
    """A model as vm2api names it: Google's models as they are, Claude with `anti-`, and any other maker's with `ag-`."""
    if GOOGLE.match(model):
        return model
    if CLAUDE.match(model):
        return 'anti-' + model
    return 'ag-' + model


def shown(model):
    """The name vm2api gives a model a caller asked for by any of the names it has here: its own, or
    one already carrying `anti-` / legacy `ag-` (which must not get a second prefix)."""
    return public(_base(model))


def catalog_entry(model):
    base = _base(model)
    if GOOGLE.match(base):
        return {'id': model, 'provider': 'google', 'quota_group': 'gemini-argon-wtu' if 'argon' in base else 'gemini'}
    if CLAUDE.match(base):
        return {'id': model, 'provider': 'anthropic', 'quota_group': '3p'}
    return {'id': model, 'provider': 'openai', 'quota_group': '3p'}


def reason_in(text):
    return next((found for found in REASONS if found[0] in text.upper()), None)


def told(problem):
    """Status and code for a refusal from a protocol handler, in the shape vm2api's direct client maps."""
    found = reason_in(str(problem)) if problem.kind == 'environment_needs_login' else None
    if found:
        return 403, found[2]
    status, code = CODES.get(problem.kind) or ((502, 'gemini_inference_failed') if problem.status >= 500
                                                else (problem.status, 'invalid_request'))
    return status, code


def wording(problem):
    """The refusal as the control plane reads it. It fails over to another account only for a quota that
    says so in so many words, and an account's quota being used up is exactly that."""
    text = str(problem)
    if problem.kind != 'quota_exhausted':
        return text
    if 'individual quota reached' in text.lower():
        return text
    return 'Individual quota reached on this account: ' + text


def stamp(when):
    return time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(when)) if when else ''


def marked(stream, problem):
    """The stream's own error frame, with the status and the code added where the control plane reads them."""
    head, _, data = stream.error(problem).partition(b'data: ')
    payload = json.loads(data)
    payload.update(zip(('status', 'code'), told(problem)))
    return head + b'data: ' + json.dumps(payload, ensure_ascii=False).encode() + b'\n\n'


class Login:
    def __init__(self, attempt, name, client, inputs):
        self.attempt, self.name, self.client, self.inputs = attempt, name, client, inputs
        self.task, self.link, self.email, self.tail = None, None, None, []
        self.ready = asyncio.Event()


class TerminalLogin:
    """Virtual login-only terminal session backing vm2api's WebUI `agy CLI` OAuth modal.
    Never spawns a shell: it bridges `terminal-start(login=true)` / `terminal-io` / `terminal-stop`
    directly onto the environment daemon's official `login` RPC (`agy acp --login`)."""

    def __init__(self, session_id, name, client, inputs):
        self.session_id, self.name, self.client, self.inputs = session_id, name, client, inputs
        self.task, self.link, self.email, self.tail = None, None, None, []
        self.ready = asyncio.Event()
        self.out = bytearray()
        self.in_buf = ''
        self.submitted = False
        self.last_io = time.monotonic()

    def push(self, text):
        if text:
            self.out.extend(text.encode('utf-8', errors='replace'))

    def pop_chunk(self):
        if not self.out:
            return ''
        chunk = bytes(self.out[:MAX_TERMINAL_OUTPUT])
        del self.out[:len(chunk)]
        return base64.b64encode(chunk).decode('ascii')


class Host:
    """Answers the host operations; keeps in memory what vm2api is told between two calls."""

    def __init__(self, gateway):
        self.gateway = gateway
        self.settings = dict(DEFAULTS)
        self.settings.update({key: value for key, value in (gateway.config.get('vm2api') or {}).items()
                              # An empty value leaves the default, except explicit 0 for spacing or probe_seconds.
                              if value or (key in ('usage_spacing', 'probe_seconds') and isinstance(value, (int, float))
                                           and not isinstance(value, bool) and value == 0)})
        spacing = self.settings['usage_spacing']
        if not isinstance(spacing, (int, float)) or isinstance(spacing, bool) or spacing < 0:
            self.settings['usage_spacing'] = DEFAULTS['usage_spacing']
        probe = self.settings['probe_seconds']
        if not isinstance(probe, (int, float)) or isinstance(probe, bool) or probe < 0:
            self.settings['probe_seconds'] = DEFAULTS['probe_seconds']
        self.loop = asyncio.get_running_loop()
        self.lock = threading.Lock()
        self.auth = {}        # name -> {'signed_in': True | False | None, 'at': when that was learned, 'eligibility', 'reason'}
        self.reach = {}       # name -> [the daemon answers, when that was last checked]
        self.emails = {}      # name -> account name the CLI printed when it signed in
        self.quotas = {}      # name -> the official CLI's last answer about the account's usage, and when it was last asked
        self.turns = {}       # name -> how many turns have ended on the environment
        self.reading = {}     # name -> the future an automatic usage query completes when it is done
        self.urge = set()     # environments whose quota is read at once: a turn there has just run out of it
        self.refreshed = {}   # name -> when the panel last asked about the environment
        self.last = {}        # name -> the environment's last turn, as the panel shows it
        self.next_check = {}  # name -> when the background check may run again
        self.logins = {}      # attempt id -> Login
        self.terminals = {}   # session id -> TerminalLogin (WebUI login-only virtual terminal)
        self.tokens = {}      # token -> [name, expires]
        self.pool_token = secrets.token_urlsafe(32)
        self._manifest_ids = None
        self.runs = {}        # request id -> the future of a turn in progress
        self.busy = set()     # environments with a background check under way
        self.wanted = {}      # name -> (url, proxy id, digest) vm2api sent for the proxy, not applied yet
        self.rebinding = set()
        self.force = set()       # environments to ask about their sign-in at the next turn of the loop
        self.logins_done = {}    # name -> when the environment's daemon last saw a sign-in end
        self.stop = asyncio.Event()
        self.checks = asyncio.Semaphore(1)
        self.complained = set()
        # Told of every turn, also one sent to the gateway's own API rather than through vm2api.
        gateway.pool.turned = self.turned

    # ---- what vm2api is told -------------------------------------------------------------------------------

    @staticmethod
    def entries():
        """Every environment vm2api knows, by gateway name, with its registry entry."""
        registry = load_registry()
        return {name: entry for name, entry in (registry.get('envs') or {}).items()
                if isinstance(entry, dict) and isinstance(entry.get('vm2api'), dict)}

    def locate(self, identifier):
        for name, entry in self.entries().items():
            if entry['vm2api'].get('id') == identifier:
                return name
        return None

    def env(self, body):
        wanted = str(body.get('id') or body.get('account_id') or '')
        name = self.locate(wanted)
        if name is None:
            raise Problem(404, 'gemini_environment_not_found', 'no environment has the id %s' % wanted)
        return name

    def daemon(self, name):
        env = self.gateway.pool.envs.get(name)
        if env is None:
            raise Problem(503, 'native_unavailable', 'environment %s is not loaded by the gateway' % name)
        return env

    def signing_in(self, name):
        return (any(login.name == name and (login.task is None or not login.task.done()) for login in self.logins.values())
                or any(term.name == name and (term.task is None or not term.task.done()) for term in self.terminals.values()))

    def identity(self, name):
        try:
            return json.loads((Path(self.settings['identity_dir']) / (name + '.identity.json')).read_text())
        except (OSError, ValueError):
            return None

    def view(self, name):
        entry = self.entries().get(name)
        if entry is None:
            raise Problem(404, 'gemini_environment_not_found', 'no environment named %s is known to vm2api' % name)
        record = entry['vm2api']
        with self.lock:
            auth = dict(self.auth.get(name) or {})
            reached = self.reach.get(name, [False, 0])[0]
            email = self.emails.get(name) or record.get('email') or ''
            quota, last = self.quotas.get(name), dict(self.last.get(name) or {})
        signed = auth.get('signed_in')
        if not entry.get('enabled', True):
            state = 'disabled'
        elif self.signing_in(name):
            state = 'authorizing'
        elif signed is True or (signed is None and record.get('signed_in_at')):
            state = 'authorized'
        elif signed is False:
            state = 'reauth_required' if record.get('signed_in_at') else 'unverified'
        else:
            state = 'unverified'
        env = self.gateway.pool.envs.get(name)
        models = [model for model in ((env.knowledge or {}).get('models') or []) if MODEL.match(public(model))] if env else []
        learned = auth.get('at') or 0
        checked_at = stamp(learned) or record.get('signed_in_at') or ''
        account = {'state': 'ok' if state in ('authorized', 'disabled') else
                   'reauth_required' if state == 'reauth_required' else 'partial',
                   'checked_at': checked_at, 'data_at': checked_at, 'email': email, 'expires_at': '',
                   # Named as `models` is: vm2api looks each of those up here for its maker and quota group.
                   'model_catalog': [catalog_entry(public(model)) for model in models], 'quotas': [],
                   'quota_groups': (quota or {}).get('groups', []), 'usage_source': 'agy_usage' if quota and quota['ok'] else '',
                   'usage_probed_at': stamp(quota['at']) if quota and quota['ok'] else ''}
        if auth.get('eligibility'):
            found = reason_in(str(auth.get('reason')))
            account.update({'eligibility': auth['eligibility'], 'upstream_reason': found[0] if found else '',
                            'error_message': str(auth.get('reason') or '')[:240]})
        capacity = max(1, int(entry.get('max_workers') or 1))
        conc_override = record.get('concurrency_override')
        if not isinstance(conc_override, bool):
            conc_override = True
        stored_sessions = record.get('max_sessions')
        sessions_override = (
            record.get('max_sessions_override') is True
            and isinstance(stored_sessions, int)
            and not isinstance(stored_sessions, bool)
            and 1 <= stored_sessions <= 256
        )
        view = {
            'id': record.get('id'), 'name': record.get('name') or name, 'proxy_id': record.get('proxy_id'),
            'auth_state': state, 'auth_method': 'oauth', 'runtime_ready': bool(reached),
            'max_concurrency': capacity, 'concurrency_override': conc_override,
            'max_sessions_override': sessions_override, 'active_slots': env.in_flight if env else 0,
            'capabilities': [], 'kernel_version': ((env.knowledge or {}).get('agent') if env and env.knowledge else None) or VERSION,
            'models': [public(model) for model in models], 'models_discovered': bool(models),
            'account': account, 'telemetry_enabled': bool(record.get('telemetry', True)),
            'created_at': entry.get('created') or record.get('added') or '',
            'updated_at': entry.get('changed') or entry.get('created') or record.get('added') or '',
        }
        if sessions_override:
            view['max_sessions'] = int(stored_sessions)
        if last:
            view['last_inference'] = last
            view['last_inference_proxy_sha256'] = record.get('proxy_sha256') or ''
        stored = self.identity(name)
        if isinstance(stored, dict) and isinstance(stored.get('computer_profile'), dict):
            # vm2api's record of the environment, kept as received. It is not what the environment uses.
            view['computer_profile'] = stored['computer_profile']
        return view

    def sync_direct_manifest(self):
        """Publish `<socket_dir>/d/pool/kernel.json` so pure-Rust vm2api (`v2.0.237+`) discovers
        host-managed Gemini environments directly via `scan_direct_runtime_root`."""
        ids = sorted(
            record['id']
            for entry in self.entries().values()
            for record in [entry.get('vm2api') or {}]
            if VM2API_ID_RE.match(str(record.get('id') or ''))
        )
        with self.lock:
            if ids == self._manifest_ids:
                return
        pool_dir = Path(self.settings['socket']).parent / 'd' / 'pool'
        try:
            pool_dir.mkdir(mode=0o750, parents=True, exist_ok=True)
            payload = json.dumps({
                'internal_token': self.pool_token,
                'accounts': [{'account_id': eid, 'env_id': eid} for eid in ids],
            }) + '\n'
            tmp = pool_dir / '.kernel.json.tmp'
            tmp.write_text(payload, encoding='utf-8')
            os.chmod(tmp, 0o640)
            os.replace(tmp, pool_dir / 'kernel.json')
            with self.lock:
                self._manifest_ids = ids
        except OSError as failure:
            log('vmhost', 'could not update direct runtime manifest: %s' % failure)

    def inventory(self):
        self.sync_direct_manifest()
        shown = []
        for name in sorted(self.entries()):
            view = self.view(name)
            # One entry vm2api cannot parse would take the whole list down with it.
            if VM2API_ID_RE.match(str(view.get('id') or '')) and PROXY_ID.match(str(view.get('proxy_id') or '')):
                shown.append(view)
            elif name not in self.complained:
                self.complained.add(name)
                log('vmhost', 'environment %s is not shown to vm2api: it needs an id and a proxy there (agw vm2api adopt)' % name)
        return {'payload_state': 'installed', 'payload_issue': None, 'release_activated': True, 'oauth_runtime_issue': None,
                'kernel_version': VERSION, 'environments': shown}

    # ---- the privileged helper ------------------------------------------------------------------------------

    @staticmethod
    def admin(path, op, fields, timeout=420):
        """One request to the helper: one connection, one line there, one line back."""
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
            client.settimeout(timeout)
            client.connect(path)
            client.sendall(json.dumps(dict(fields, op=op)).encode() + b'\n')
            client.shutdown(socket.SHUT_WR)
            chunks = b''
            while not chunks.endswith(b'\n'):
                part = client.recv(65536)
                if not part:
                    break
                chunks += part
        try:
            answer = json.loads(chunks or b'{}')
        except ValueError:
            answer = {}
        if not isinstance(answer, dict):
            answer = {}
        if not answer.get('ok'):
            problem = Problem(500, 'gemini_host_failed', str(answer.get('error') or 'the privileged helper did not answer')[:300])
            problem.answer = answer
            raise problem
        return answer.get('result')

    def ask(self, op, **fields):
        """The same, from the event loop, without blocking it."""
        return self.loop.run_in_executor(None, functools.partial(self.admin, self.settings['admin'], op, fields))

    async def quietly(self, op, **fields):
        """A privileged request whose result nobody waits for."""
        try:
            return await self.ask(op, **fields)
        except (Problem, OSError, ValueError) as failure:
            log('vmhost', 'could not have the helper run %s for %s: %s' % (op, fields.get('name', ''), failure))

    # ---- state that outlives a call ---------------------------------------------------------------------------

    def prove(self, name, force_record=False):
        """A turn or a sign-in check showed that the environment is signed in."""
        with self.lock:
            self.auth[name] = {'signed_in': True, 'at': time.time(), 'eligibility': None, 'reason': ''}
            email = self.emails.get(name)
        if force_record or not ((self.entries().get(name) or {}).get('vm2api') or {}).get('signed_in_at'):
            # Kept in the registry, so that the panel need not wait for a check after a gateway restart.
            self.loop.call_soon_threadsafe(lambda: self.loop.create_task(
                self.quietly('record', name=name, signed_in_at=now(), email=email)))

    def mark_signed_out(self, name, reason):
        """Mark an environment as signed out / reauth-required immediately across both vmhost and pool."""
        text = str(reason or 'sign-in required')[:240]
        found = reason_in(text)
        with self.lock:
            self.auth[name] = {'signed_in': False, 'at': time.time(), 'eligibility': found[1] if found else None, 'reason': text}
        env = self.gateway.pool.envs.get(name)
        if env is not None:
            env.sessions.clear()
            env.hold('needs_login', 365 * 24 * 3600, text)

    def blame(self, name, problem):
        """A turn failed because the account is not usable as it is."""
        if problem.kind != 'environment_needs_login':
            return
        self.mark_signed_out(name, str(problem))

    async def _finish_signin(self, name, email=None):
        """Post-login convergence shared by `/complete` and WebUI `terminal-io`: record sign-in,
        clear stale quota/sessions, and refresh the environment's model catalog immediately."""
        if email:
            with self.lock:
                self.emails[name] = email
        self.prove(name, force_record=True)
        env = self.gateway.pool.envs.get(name)
        if env is not None:
            if env.state in ('needs_login', 'cooldown', 'offline'):
                env.state, env.reason = 'idle', ''
            env.sessions.clear()
            env.knowledge, env.known_at = None, 0.0
            try:
                await asyncio.wait_for(self.gateway.knowledge(env), 20)
            except Exception as failure:
                log('vmhost', 'post-login model refresh of %s failed: %s' % (name, failure))
        with self.lock:
            # Signed in again, whether to the same account or another: what was read of the quota before
            # says nothing about it now. T3 Code forgets it on a sign-in, and so is it read anew here.
            self.quotas.pop(name, None)
        log('vmhost', 'environment %s: signed in' % name)

    def forget(self, name):
        with self.lock:
            for table in (self.auth, self.reach, self.emails, self.quotas, self.turns, self.last, self.next_check,
                          self.wanted, self.refreshed):
                table.pop(name, None)
            for group in (self.force, self.urge):
                group.discard(name)
            self.logins_done.pop(name, None)
            for token, (owner, _) in list(self.tokens.items()):
                if owner == name:
                    del self.tokens[token]

    async def wait_daemon(self, name, seconds):
        """Until the environment's daemon answers, as after it was created or restarted."""
        deadline = time.monotonic() + max(1, seconds)
        while time.monotonic() < deadline:
            self.gateway.refresh()
            env = self.gateway.pool.envs.get(name)
            if env is not None:
                try:
                    await self.gateway._call(env, 'ping', timeout=5)
                    with self.lock:
                        self.reach[name] = [True, time.time()]
                    return True
                except (rpc.RpcError, OSError, asyncio.TimeoutError):
                    env.forget()
            await asyncio.sleep(1)
        return False

    async def through(self, name, seconds=20):
        """Whether the environment can make one encrypted request through its whole egress."""
        try:
            probe = await self.gateway._call(self.daemon(name), 'probe', {'quick': True}, timeout=seconds)
            return str((probe or {}).get('https') or '').startswith('ok')
        except (rpc.RpcError, OSError, asyncio.TimeoutError, asyncio.CancelledError, Problem) as failure:
            log('vmhost', 'environment %s: egress check failed (%s)' % (name, failure))
            return False

    async def rebind(self, name, url, proxy_id, digest):
        """Give the environment another proxy and keep it only if the environment can still reach the web."""
        record = dict((self.entries().get(name) or {}).get('vm2api') or {})
        self.rebinding.add(name)
        try:
            try:
                answer = await self.ask('proxy', name=name, proxy_url=url, proxy_id=proxy_id, proxy_sha256=digest) or {}
            except Problem as failure:
                answer, previous = getattr(failure, 'answer', {}), getattr(failure, 'answer', {}).get('previous')
                if previous:
                    await self.quietly('proxy', name=name, proxy_url=previous, proxy_id=record.get('proxy_id'),
                                       proxy_sha256=record.get('proxy_sha256'))
                raise Problem(502, 'gemini_proxy_error', 'environment %s cannot be moved to that proxy (%s)%s' % (
                    name, failure, '; its previous one is back' if previous else '')) from None
            self.gateway.refresh()
            if await self.wait_daemon(name, 60) and await self.through(name):
                return
            previous = answer.get('previous')
            if previous:
                await self.quietly('proxy', name=name, proxy_url=previous, proxy_id=record.get('proxy_id'),
                                   proxy_sha256=record.get('proxy_sha256'))
                self.gateway.refresh()
            raise Problem(502, 'gemini_proxy_error', 'environment %s cannot reach the web through that proxy%s' % (
                name, '; its previous one is back' if previous else ''))
        finally:
            self.rebinding.discard(name)

    @staticmethod
    def binding(name, body):
        """The proxy vm2api sends an environment with: its url, its id there and the digest of the url."""
        url = str(body.get('proxy_url') or '').strip()
        if not url or len(url) > 2048:
            return None
        record = (Host.entries().get(name) or {}).get('vm2api') or {}
        return url, body.get('proxy_id') or record.get('proxy_id'), hashlib.sha256(url.encode()).hexdigest()

    def relabel(self, name, body, record):
        """The same proxy under another id in vm2api: nothing is moved, only the id is kept for the panel."""
        if body.get('proxy_id') and body.get('proxy_id') != record.get('proxy_id'):
            self.loop.call_soon_threadsafe(lambda: self.loop.create_task(
                self.quietly('record', name=name, proxy_id=body['proxy_id'])))

    def note(self, name, body):
        """vm2api sends the proxy an environment is bound to with most calls. A proxy other than the
        environment's is remembered, and the background loop moves it there once it is idle. What the
        environment leaves through is the url alone, so an id that differs while the url is the same
        (or is missing from the call) is not a reason to restart it."""
        binding = self.binding(name, body)
        if binding is None:
            return
        url, proxy_id, digest = binding
        record = (self.entries().get(name) or {}).get('vm2api') or {}
        if record.get('proxy_sha256') == digest:
            self.relabel(name, body, record)
            return
        with self.lock:
            self.wanted[name] = (url, proxy_id, digest)
        self.settle(name)

    async def follow(self, name, body):
        """The same, applied now: for the calls whose subject is the proxy, or that start something in the
        environment and must not have it restarted under them."""
        binding = self.binding(name, body)
        if binding is None:
            return
        url, proxy_id, digest = binding
        record = (self.entries().get(name) or {}).get('vm2api') or {}
        with self.lock:
            self.wanted.pop(name, None)
        if record.get('proxy_sha256') != digest:
            await self.rebind(name, url, proxy_id, digest)
        elif body.get('proxy_id') and body.get('proxy_id') != record.get('proxy_id'):
            await self.quietly('record', name=name, proxy_id=body['proxy_id'])

    def idle(self, name):
        env = self.gateway.pool.envs.get(name)
        return env is not None and env.in_flight == 0 and not self.signing_in(name) and name not in self.rebinding

    def settle(self, name):
        """Apply a remembered proxy binding, if the environment is idle and no other change is under way."""
        if not self.idle(name):
            return
        with self.lock:
            wanted = self.wanted.pop(name, None)
        if wanted is None:
            return

        async def apply():
            self.rebinding.add(name)
            try:
                await self.rebind(name, *wanted)
            except Problem as failure:
                log('vmhost', 'environment %s keeps its previous proxy: %s' % (name, failure))
            except OSError as failure:
                log('vmhost', 'environment %s: proxy not changed (%s)' % (name, failure))
            finally:
                self.rebinding.discard(name)

        asyncio.create_task(apply())

    # ---- the operations ---------------------------------------------------------------------------------------

    async def handle(self, operation, body):
        if not isinstance(body, dict):
            raise Problem(400, 'gemini_invalid_request', 'a JSON object is expected')
        handler = getattr(self, 'op_' + operation.replace('-', '_'), None) if OPERATION.match(str(operation)) else None
        if handler is None:
            if operation in UNSUPPORTED:
                raise Problem(400, 'gemini_%s_unsupported' % operation.replace('-', '_'), UNSUPPORTED[operation])
            raise Problem(404, 'gemini_unknown_operation', 'unknown operation %s' % operation)
        return await handler(body)

    async def op_list(self, body):
        return self.inventory()

    async def op_get(self, body):
        return self.view(self.env(body))

    async def op_warm(self, body):
        # Nothing to warm: a worker is started with the first turn, in about as long as this answer takes.
        return self.view(self.env(body))

    async def op_create(self, body):
        if body.get('auth_method') not in (None, 'oauth') or body.get('api_key') or body.get('oauth_account'):
            raise Problem(400, 'gemini_invalid_environment',
                          'only environments signed in through the official Google page can be made here (no API key, no refresh token)')
        identifier = str(body.get('id') or 'gemini-' + secrets.token_hex(12))
        # What the panel shows for the environment; any writing will do, it is only kept and shown back.
        title = str(body.get('name') or '').strip() or panel_name(identifier)
        url = str(body.get('proxy_url') or '').strip()
        proxy_id = str(body.get('proxy_id') or '')
        if not VM2API_ID_RE.match(identifier) or not PANEL_TITLE_RE.match(title) or not PROXY_ID.match(proxy_id) \
                or not url or len(url) > 2048:
            raise Problem(400, 'gemini_invalid_environment',
                          'a name, a proxy and an id of the form gemini-<24 hex> are needed')
        raw_conc = body.get('max_concurrency')
        has_conc = isinstance(raw_conc, int) and not isinstance(raw_conc, bool)
        if raw_conc is not None and (not has_conc or not 1 <= raw_conc <= 128):
            raise Problem(400, 'gemini_invalid_request', 'max_concurrency must be a whole number from 1 to 128')
        limit = raw_conc if has_conc else 2
        raw_sessions = body.get('max_sessions')
        has_sessions = isinstance(raw_sessions, int) and not isinstance(raw_sessions, bool)
        if raw_sessions is not None and (not has_sessions or not 1 <= raw_sessions <= 256):
            raise Problem(400, 'gemini_invalid_request', 'max_sessions must be a whole number from 1 to 256')
        identity = {key: body[key] for key in ('computer_profile', 'system_files') if isinstance(body.get(key), dict)} or None
        name = panel_name(identifier)
        if name in (load_registry().get('envs') or {}):
            raise Problem(409, 'gemini_environment_conflict', 'an environment with that id already exists')
        # The control plane gives a create sixty seconds, and deletes what it is not told about.
        deadline = time.monotonic() + 50
        panel_meta = {'id': identifier, 'name': title, 'proxy_id': proxy_id,
                      'telemetry': body.get('telemetry_enabled', True),
                      'concurrency_override': has_conc}
        if has_sessions:
            panel_meta['max_sessions'] = raw_sessions
            panel_meta['max_sessions_override'] = True
        try:
            await asyncio.wait_for(self.ask('create', name=name, proxy_url=url, max_workers=limit, identity=identity,
                                            panel=panel_meta), 44)
        except asyncio.TimeoutError:
            raise Problem(504, 'gemini_inference_timeout', 'creating the environment took too long') from None
        self.gateway.refresh()
        await self.wait_daemon(name, deadline - time.monotonic())
        with self.lock:
            self.next_check[name] = 0
        log('vmhost', 'environment %s created at vm2api\'s request, shown there as %s' % (name, title))
        return self.view(name)

    async def op_delete(self, body):
        name = self.env(body)
        for login in [login for login in self.logins.values() if login.name == name]:
            login.task.cancel()
        for sid, term in [(sid, term) for sid, term in self.terminals.items() if term.name == name]:
            self.terminals.pop(sid, None)
            if term.task:
                term.task.cancel()
            term.client.close()
        self.forget(name)
        await self.ask('remove', name=name)
        self.gateway.refresh()
        log('vmhost', 'environment %s removed at vm2api\'s request' % name)
        return {'ok': True, 'id': body.get('id')}

    async def op_license_release_candidate(self, body):
        """vm2api asks before deleting or disabling an environment whether a seat permit must be released.
        This gateway holds no seat permits, so there is never one to release."""
        self.env(body)
        return {'ok': True, 'id': body.get('id'), 'permit_sha256': None}

    async def op_enable(self, body):
        name = self.env(body)
        await self.follow(name, body)
        await self.ask('enabled', name=name, enabled=True)
        self.gateway.refresh()
        await self.wait_daemon(name, 20)
        with self.lock:
            self.next_check[name] = 0
        return self.view(name)

    async def op_disable(self, body):
        name = self.env(body)
        await self.ask('enabled', name=name, enabled=False)
        self.gateway.refresh()
        return self.view(name)

    async def op_refresh(self, body):
        # Never waits for the environment: the background check keeps the sign-in state current, and
        # the control plane allows half a minute for this call.
        name = self.env(body)
        self.note(name, body)
        if not body.get('periodic'):
            # Asked from the panel rather than on the control plane's rounds: as after a check T3 Code
            # makes, the account's quota is read next, unless it was read a moment ago.
            with self.lock:
                self.refreshed[name] = time.time()
        return self.view(name)

    async def op_models(self, body):
        name = self.env(body)
        self.note(name, body)
        env = self.daemon(name)
        if env.knowledge is None or body.get('force'):
            before = env.knowledge
            env.known_at = 0
            try:
                await asyncio.wait_for(self.gateway.knowledge(env), 25)
            except asyncio.TimeoutError:
                pass
            if before is not None and not ((env.knowledge or {}).get('models')):
                # The environment would not say now; what it said before is better than nothing.
                env.knowledge, env.known_at = before, time.time()
        return self.view(name)

    async def op_authorize(self, body):
        name = self.env(body)
        await self.follow(name, body)
        env = self.daemon(name)
        if self.signing_in(name):
            raise Problem(409, 'gemini_environment_conflict', 'a sign-in is already under way for this environment')
        try:
            client = await rpc.Client.connect(env.path, timeout=10)
        except (OSError, asyncio.TimeoutError) as failure:
            raise Problem(503, 'native_unavailable', 'environment %s cannot be reached (%s)' % (name, failure)) from None
        attempt, inputs = 'gemini-' + secrets.token_hex(12), asyncio.Queue()
        login = Login(attempt, name, client, inputs)

        def on_event(event):
            kind = event.get('type')
            if kind == 'url' and login.link is None:
                login.link = str(event.get('url') or '')
                login.ready.set()
            elif kind == 'account' and login.email is None:
                login.email = str(event.get('email') or '')[:254]
            elif kind == 'line':
                login.tail = (login.tail + [str(event.get('text') or '')])[-6:]

        async def sign_in():
            try:
                return await client.call('login', {}, on_event=on_event, inputs=inputs, exclusive=True)
            except asyncio.CancelledError:
                raise
            except Exception as failure:             # the daemon refused, or went away
                return {'failure': str(failure)}
            finally:
                client.close()

        login.task = asyncio.create_task(sign_in())
        self.logins[attempt] = login
        try:
            # The control plane allows thirty seconds for this call.
            await asyncio.wait_for(login.ready.wait(), 24)
        except asyncio.TimeoutError:
            pass
        if not login.link:
            login.task.cancel()
            self.logins.pop(attempt, None)
            raise Problem(503, 'gemini_host_failed', 'the official CLI printed no sign-in link in time')
        log('vmhost', 'environment %s: sign-in started' % name)
        return {'url': login.link, 'attempt_id': attempt}

    async def op_complete(self, body):
        name = self.env(body)
        login = self.logins.get(str(body.get('attempt_id') or ''))
        if login is None or login.name != name:
            raise Problem(409, 'gemini_environment_conflict', 'that sign-in attempt has ended; start it again')
        code = extract_oauth_code(body.get('code'))
        if not code:
            raise Problem(400, 'gemini_invalid_request', 'the authorization code is missing')
        login.inputs.put_nowait(code)
        try:
            result = await asyncio.wait_for(asyncio.shield(login.task), 25)
        except asyncio.TimeoutError:
            # The official CLI is still finishing; whether it did is seen at the next refresh.
            raise Problem(504, 'gemini_inference_timeout',
                          'the sign-in is still being completed; look at the environment in a moment') from None
        self.logins.pop(login.attempt, None)
        if ((result or {}).get('auth') or {}).get('signed_in') is not True:
            with self.lock:
                self.auth[name] = {'signed_in': False, 'at': time.time(), 'eligibility': None, 'reason': 'the sign-in was not completed'}
            raise Problem(400, 'gemini_oauth_required', (login.tail or ['the sign-in was not completed'])[-1][:240])
        await self._finish_signin(name, login.email)
        return self.view(name)

    async def op_terminal_start(self, body):
        if body.get('login') is not True:
            raise Problem(400, 'gemini_terminal_start_unsupported',
                          'interactive terminals into an environment are not provided; only login terminals are supported')
        name = self.env(body)
        session_id = str(body.get('session_id') or '').strip()
        if not session_id or len(session_id) > 128:
            raise Problem(400, 'gemini_invalid_request', 'session_id is required')
        await self.follow(name, body)
        env = self.daemon(name)
        # Allow WebUI "restart terminal" to replace an existing login terminal for the same environment.
        for old_sid, old_term in [(s, t) for s, t in self.terminals.items() if t.name == name]:
            self.terminals.pop(old_sid, None)
            if old_term.task:
                old_term.task.cancel()
            old_term.client.close()
        if any(login.name == name and (login.task is None or not login.task.done()) for login in self.logins.values()):
            raise Problem(409, 'gemini_environment_conflict', 'a sign-in is already under way for this environment')
        try:
            client = await rpc.Client.connect(env.path, timeout=10)
        except (OSError, asyncio.TimeoutError) as failure:
            raise Problem(503, 'native_unavailable', 'environment %s cannot be reached (%s)' % (name, failure)) from None
        inputs = asyncio.Queue()
        term = TerminalLogin(session_id, name, client, inputs)

        def on_event(event):
            kind = event.get('type')
            if kind == 'url' and term.link is None:
                term.link = str(event.get('url') or '')
                term.push('\r\nOpen the following URL in your browser to authorize:\r\n'
                          + term.link
                          + '\r\n\r\nPaste the authorization code or callback URL and press Enter:\r\n')
                term.ready.set()
            elif kind == 'account' and term.email is None:
                term.email = str(event.get('email') or '')[:254]
            elif kind == 'line':
                text = str(event.get('text') or '').strip()
                if text:
                    term.tail = (term.tail + [text])[-6:]

        async def sign_in():
            try:
                return await client.call('login', {}, on_event=on_event, inputs=inputs, exclusive=True)
            except asyncio.CancelledError:
                raise
            except Exception as failure:
                return {'failure': str(failure)}
            finally:
                client.close()

        term.task = asyncio.create_task(sign_in())
        self.terminals[session_id] = term
        ready_wait = asyncio.create_task(term.ready.wait())
        try:
            await asyncio.wait({ready_wait, term.task}, timeout=24, return_when=asyncio.FIRST_COMPLETED)
        finally:
            ready_wait.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await ready_wait
        if not term.link:
            self.terminals.pop(session_id, None)
            if not term.task.done():
                term.task.cancel()
            client.close()
            reason = (term.tail or ['the official CLI printed no sign-in link in time'])[-1][:240]
            raise Problem(503, 'gemini_host_failed', reason)
        log('vmhost', 'environment %s: WebUI login terminal started' % name)
        return {'ok': True}

    async def op_terminal_io(self, body):
        name = self.env(body)
        session_id = str(body.get('session_id') or '').strip()
        term = self.terminals.get(session_id)
        if term is None or term.name != name:
            return {'data': '', 'closed': True}
        term.last_io = time.monotonic()
        raw_input = body.get('input')
        if isinstance(raw_input, str) and raw_input:
            cleaned = ANSI_PASTE.sub('', raw_input)
            if '\x03' in cleaned or '\x04' in cleaned:
                self.terminals.pop(session_id, None)
                if term.task and not term.task.done():
                    term.task.cancel()
                term.client.close()
                term.push('\r\nCancelled.\r\n')
                return {'data': term.pop_chunk(), 'closed': True}
            for ch in cleaned:
                if ch in ('\r', '\n'):
                    line = term.in_buf
                    term.in_buf = ''
                    if not line.strip() or term.submitted:
                        continue
                    code = extract_oauth_code(line)
                    if code:
                        term.submitted = True
                        term.inputs.put_nowait(code)
                        term.push('\r\nAuthorization code received. Completing sign-in...\r\n')
                    else:
                        term.push('\r\nInvalid authorization code or callback URL. Please paste again:\r\n')
                elif ch in ('\x7f', '\x08'):
                    term.in_buf = term.in_buf[:-1]
                elif ch >= ' ' and len(term.in_buf) < 4096:
                    term.in_buf += ch
        if term.task.done():
            self.terminals.pop(session_id, None)
            try:
                result = term.task.result()
            except (asyncio.CancelledError, Exception) as failure:
                result = {'failure': str(failure)}
            if ((result or {}).get('auth') or {}).get('signed_in') is True:
                await self._finish_signin(name, term.email)
                term.push('\r\nSign-in completed.\r\n')
                return {'login_complete': True, 'data': term.pop_chunk(), 'environment': self.view(name)}
            reason = (term.tail or [str((result or {}).get('failure') or 'the sign-in was not completed')])[-1][:240]
            with self.lock:
                self.auth[name] = {'signed_in': False, 'at': time.time(), 'eligibility': None, 'reason': reason}
            term.push('\r\nSign-in failed: %s\r\n' % reason)
            return {'data': term.pop_chunk(), 'closed': True}
        return {'data': term.pop_chunk(), 'closed': False}

    async def op_terminal_stop(self, body):
        session_id = str(body.get('session_id') or '').strip()
        term = self.terminals.pop(session_id, None)
        if term is not None:
            if term.task and not term.task.done():
                term.task.cancel()
            term.client.close()
        return {'ok': True}

    async def op_proxy_bind(self, body):
        name = self.env(body)
        if not str(body.get('proxy_url') or '').strip() or len(str(body.get('proxy_url'))) > 2048:
            raise Problem(400, 'gemini_invalid_environment', 'no proxy was given')
        identity = {key: body[key] for key in ('computer_profile', 'system_files') if isinstance(body.get(key), dict)}
        if identity:
            # Kept as vm2api's record of the environment and shown back to it; never applied to the environment.
            await self.quietly('record', name=name, identity=identity)
        await self.follow(name, body)
        return self.view(name)

    async def op_proxy_probe(self, body):
        name = self.env(body)
        started = time.monotonic()
        ok = await self.through(name, 20)
        return {'ok': ok, 'latency_ms': int((time.monotonic() - started) * 1000)}

    async def op_concurrency_set(self, body):
        name = self.env(body)
        has_conc = 'max_concurrency' in body
        has_sessions = 'max_sessions' in body
        if not has_conc and not has_sessions:
            raise Problem(400, 'gemini_invalid_request', 'max_concurrency or max_sessions is required')
        conc_val = body.get('max_concurrency') if has_conc else None
        if has_conc and conc_val is not None:
            if not isinstance(conc_val, int) or isinstance(conc_val, bool) or not 1 <= conc_val <= 128:
                raise Problem(400, 'gemini_invalid_request', 'max_concurrency must be a whole number from 1 to 128')
        sessions_val = body.get('max_sessions') if has_sessions else None
        if has_sessions and sessions_val is not None:
            if not isinstance(sessions_val, int) or isinstance(sessions_val, bool) or not 1 <= sessions_val <= 256:
                raise Problem(400, 'gemini_invalid_request', 'max_sessions must be a whole number from 1 to 256')
        record_patch = {}
        if has_sessions:
            if sessions_val is None:
                record_patch['max_sessions_override'] = False
            else:
                record_patch['max_sessions'] = sessions_val
                record_patch['max_sessions_override'] = True
        if has_conc:
            if conc_val is None:
                record_patch['concurrency_override'] = False
            else:
                current_rec = (self.entries().get(name) or {}).get('vm2api') or {}
                if current_rec.get('concurrency_override') is False or record_patch:
                    record_patch['concurrency_override'] = True
        if record_patch:
            await self.ask('record', name=name, **record_patch)
        if has_conc and conc_val is not None:
            idle = self.idle(name)
            await self.ask('workers', name=name, max_workers=conc_val, restart=idle)
            self.gateway.refresh()
            if idle:
                await self.wait_daemon(name, 20)
        else:
            self.gateway.refresh()
        return self.view(name)

    async def op_telemetry_set(self, body):
        if 'id' not in body:
            # A global default was saved; each environment keeps the setting it was made with.
            return {'ok': True, 'applied': 0}
        name = self.env(body)
        flag = body.get('telemetry_enabled')
        await self.ask('record', name=name, telemetry=True if flag is None else bool(flag))
        self.gateway.refresh()
        return self.view(name)

    def usage_state(self, name):
        """What is kept about the environment's quota, and how many turns have ended on it."""
        with self.lock:
            return self.quotas.get(name), self.turns.get(name, 0)

    @staticmethod
    def usage_record(answer, asked, turns):
        """One answer of the official CLI's quota command as it is kept: `at` is when what it says was
        true, `tried` when the CLI was last asked, and `turns` how many turns had ended by then."""
        return {'at': asked, 'tried': asked, 'turns': turns, 'ok': bool(answer.get('ok')),
                'groups': answer.get('quota_groups') or [],
                'message': str(answer.get('message') or 'the official CLI did not report usage')[:240]}

    async def ask_usage(self, name, limit):
        """One run of the official CLI's quota command in this environment, as its daemon answers it. The
        daemon runs it beside no turn: with one under way it answers `busy` at once."""
        env = self.daemon(name)
        try:
            answer = await self.gateway._call(env, 'usage', {}, timeout=limit)
        except (rpc.RpcError, OSError, asyncio.TimeoutError) as failure:
            answer = {'ok': False, 'message': str(failure)[:240]}
        return answer if isinstance(answer, dict) else {'ok': False, 'message': 'the environment daemon gave no answer'}

    async def op_usage_probe(self, body):
        name = self.env(body)
        self.note(name, body)
        allowed = int(body.get('timeout_ms') or 20000) / 1000 - 3
        with self.lock:
            quota, running = self.quotas.get(name), self.reading.get(name)
        if running is not None:
            # The background loop is asking the CLI at this very moment: that answer is this call's.
            with contextlib.suppress(Exception):
                await asyncio.wait_for(asyncio.shield(running), max(3, allowed))
            quota, _ = self.usage_state(name)
        elif not (quota and time.time() - quota['tried'] < self.settings['usage_seconds']):
            _, turns = self.usage_state(name)
            with self.lock:
                self.quotas[name] = dict(self.usage_record({}, time.time(), turns), message='the usage query is still running')
            answer = await self.ask_usage(name, max(3, min(90, allowed)))
            quota = self.usage_record(answer, time.time(), turns)
            if answer.get('code') == 'busy':
                # A turn was still open; the next call in a minute asks again rather than waiting the full spacing.
                quota['tried'] -= max(0, self.settings['usage_spacing'] - BUSY_RETRY_SECONDS)
            if usage_auth_expired(answer):
                self.mark_signed_out(name, answer.get('message'))
                log('vmhost', 'environment %s: sign-in expired (detected by usage-probe: %s)' % (
                    name, str(answer.get('message') or '')[:160]))
            with self.lock:
                self.quotas[name] = quota
        # A query that is not due is not run: the last answer stands, with its true time.
        if not quota or not quota['ok']:
            raise Problem(502, 'gemini_usage_probe_failed', (quota or {}).get('message') or 'the official CLI did not report usage')
        return {'ok': True, 'id': body.get('id'), 'source': 'agy_usage', 'usage_probed_at': stamp(quota['at']),
                'quota_groups': quota['groups'], 'environment': self.view(name)}

    def usage_due(self, name):
        """Whether the background loop reads this environment's quota now. As in T3 Code the quota
        follows use rather than the clock: it is read once when nothing is known about it, then at most
        every `usage_spacing` seconds while turns end on the environment or after the panel asked about
        it, and at once after a turn there ran out of it. An environment at rest is left alone, and so
        is one known to be signed out."""
        spacing = self.settings['usage_spacing']
        if spacing <= 0:
            return False
        entry = self.entries().get(name)
        if not entry or not entry.get('enabled', True):
            return False
        with self.lock:
            quota, turns = self.quotas.get(name), self.turns.get(name, 0)
            urged = name in self.urge
            asked = self.refreshed.get(name, 0) > ((quota or {}).get('tried') or 0)
            # A sign-in has ended since the CLI was last asked: what it said then was about the sign-in before.
            signed = bool(quota) and self.logins_done.get(name, 0) > quota['tried']
            refused = (self.auth.get(name) or {}).get('signed_in') is False
            reached = self.reach.get(name, [False, 0])[0]
            settled = name in self.reading or name in self.busy
        now = time.time()
        if (settled or refused or not reached
                or self.gateway.pool.envs.get(name) is None or not self.idle(name)):
            return False
        if urged or signed:
            return True
        # Nothing known, or the panel has asked since the CLI was last asked.
        if quota is None or asked:
            return quota is None or now - quota['tried'] >= spacing
        # A turn has ended since the CLI was last asked: what it said then no longer describes the quota.
        return turns > quota['turns'] and now - quota['tried'] >= spacing

    async def read_usage(self, name):
        """One automatic usage query, which no call waits for. A query that fails leaves the last good
        answer where it is, with its own time, as T3 Code keeps a published reading over a failed one."""
        with self.lock:
            if name in self.reading:
                return
            done = self.reading[name] = self.loop.create_future()
            before = dict(self.quotas.get(name) or {})
            urged = name in self.urge
        started = time.time()
        try:
            try:
                # One at a time with the background checks, so that no two CLI processes are started together.
                async with self.checks:
                    answer = await self.ask_usage(name, USAGE_TIMEOUT)
            except Problem as failure:
                answer = {'ok': False, 'message': str(failure)[:240]}
            _, turns = self.usage_state(name)
            asked = time.time()
            if answer.get('ok'):
                quota = self.usage_record(answer, asked, turns)
            else:
                quota = dict(before, tried=asked, turns=turns)
                if not before.get('ok'):
                    quota.update(self.usage_record(answer, asked, turns))
            if answer.get('code') == 'busy':
                # A turn was still open; the last answer stands and this comes round again in a minute.
                quota['tried'] -= max(0, self.settings['usage_spacing'] - BUSY_RETRY_SECONDS)
            kept = bool(self.entries().get(name))
            with self.lock:
                self.reading.pop(name, None)
                self.urge.discard(name)
                # A sign-in that ended while the CLI was asked makes the answer one of the sign-in before it,
                # and an environment removed meanwhile is kept nothing of.
                if kept and self.logins_done.get(name, 0) <= started:
                    self.quotas[name] = quota
                done.set_result(quota)
            if answer.get('ok'):
                log('vmhost', 'usage of %s read by the background loop%s: %d group(s)' % (
                    name, ' after a turn ran out of quota' if urged else '', len(quota['groups'])))
            elif usage_auth_expired(answer):
                if kept and self.logins_done.get(name, 0) <= started:
                    self.mark_signed_out(name, answer.get('message'))
                log('vmhost', 'environment %s: sign-in expired (detected by usage: %s)' % (
                    name, str(answer.get('message') or '')[:160]))
            else:
                reason = str(answer.get('message') or quota.get('message') or '')[:120]
                log('vmhost', 'usage of %s: the background loop was not told (%s)' % (name, reason))
        except BaseException:
            with self.lock:
                self.reading.pop(name, None)
                if not done.done():
                    done.set_result(None)
            raise

    async def op_daemon_status(self, body):
        return {'available': True, 'runtime': 'antigravity-gateway', 'version': VERSION,
                'shards': [], 'environments': [{'id': entry['vm2api'].get('id'), 'name': name,
                                                'reachable': self.reach.get(name, [False])[0]}
                                               for name, entry in sorted(self.entries().items())]}

    async def op_daemon_action(self, body):
        if body.get('action') == 'restart':
            name = self.env(body)
            await self.ask('restart', name=name)
            self.gateway.refresh()
            await self.wait_daemon(name, 20)
            return {'ok': True}
        if body.get('action') == 'account_lifecycle' and body.get('lifecycle_action') == 'reset_circuit':
            name = self.env(body)
            env = self.gateway.pool.envs.get(name)
            if env is not None and env.state in ('cooldown', 'offline'):
                env.state, env.reason = 'idle', ''
            return {'ok': True}
        raise Problem(400, 'gemini_daemon_action_unsupported', 'this gateway only restarts environments and resets their cooldowns')

    async def op_clear_eligibility(self, body):
        name = self.env(body)
        with self.lock:
            auth = self.auth.setdefault(name, {})
            held = bool(auth.get('eligibility'))
            if held or body.get('verified') is True:
                # A turn has since gone through, or the operator asked for a fresh start: drop what was
                # last held against the account. Whether it is signed in is then checked again.
                auth.update({'eligibility': None, 'reason': ''})
                # Whether it is signed in is not guessed: the environment is asked again now, and until it
                # has answered the panel keeps showing what was last learned.
                if body.get('verified') is True:
                    self.force.add(name)
            self.next_check[name] = 0
        return dict(self.view(name), cleared=held or body.get('verified') is True)

    def issue(self, name):
        token = secrets.token_urlsafe(32)
        with self.lock:
            self.tokens[token] = [name, time.time() + TOKEN_SECONDS]
        return token

    def token_ok(self, name, token):
        if token and secrets.compare_digest(token, self.pool_token):
            return True
        with self.lock:
            found = self.tokens.get(token or '')
            return bool(found) and found[0] == name and found[1] > time.time()

    async def op_infer_admit(self, body):
        name = self.env(body)
        view = self.view(name)
        return {'allowed': view.get('auth_state') == 'authorized', 'id': view.get('id'),
                'auth_state': view.get('auth_state')}

    async def op_infer_target(self, body):
        wanted = str(body.get('id') or body.get('account_id') or '')
        name = self.locate(wanted)
        if name is None:
            # Not a 404: that makes the control plane give up on the direct path for every environment
            # for five minutes. Any other status only fails this request, which then comes back
            # through `infer` and is told there that this one environment is not found.
            raise Problem(410, 'gemini_environment_gone', 'no environment has the id %s' % wanted)
        self.note(name, body)
        identifier = str(body.get('id') or body.get('account_id'))
        return {'direct': True, 'socket_path': self.settings['remote'], 'token': self.issue(name),
                'message_path': '/internal/%s/messages' % identifier, 'cancel_path': '/internal/%s/cancel' % identifier,
                'protocol_capabilities': {'internal_wire_protocols': list(WIRES)},
                'ttl_ms': self.settings['ttl_ms'], 'epoch': ''}

    async def op_infer_cancel(self, body):
        self.env(body)
        return {'ok': True, 'cancelled': self.cancel(str(body.get('request_id') or ''))}

    # ---- turns -------------------------------------------------------------------------------------------------

    def cancel(self, request_id):
        future = self.runs.get(request_id)
        return bool(future and future.cancel())

    def follow_run(self, name, request_id, model, future):
        with self.lock:
            self.runs[request_id] = future
            self.last[name] = {'state': 'running', 'model': shown(model) if model else '', 'started_at': stamp(time.time())}
        future.add_done_callback(functools.partial(self.finished, name, model))

    def turned(self, name, kind):
        """A turn has ended on the environment, whoever sent it. One that ran out of the account's quota
        is followed by a read of it at once, as it is in T3 Code; any other only makes a read due."""
        with self.lock:
            self.turns[name] = self.turns.get(name, 0) + 1
            if kind == 'quota_exhausted':
                self.urge.add(name)

    def finished(self, name, model, future):
        with self.lock:
            self.runs.pop(next((key for key, run in self.runs.items() if run is future), ''), None)
            last = dict(self.last.get(name) or {})
        try:
            future.result()
        except futures.CancelledError:
            state, code = 'cancelled', 'gemini_inference_cancelled'
        except ApiError as problem:
            state, code = 'failed', told(problem)[1]
            self.blame(name, problem)
        except Exception as failure:
            state, code = 'failed', 'gemini_inference_failed'
            log('vmhost', 'a turn on %s: %s: %s' % (name, type(failure).__name__, failure))
        else:
            state, code = 'completed', None
            self.prove(name)
        with self.lock:
            self.last[name] = dict(last, state=state, model=last.get('model') or (shown(model) if model else ''),
                                  started_at=last.get('started_at') or stamp(time.time()), finished_at=stamp(time.time()),
                                  error_code=code)

    # ---- the background loop -----------------------------------------------------------------------------------

    async def watch(self):
        """Keeps what the panel shows current without any call having to wait for an environment:
        whether each daemon answers, what models it offers, and whether it is still signed in."""

        async def ping(name):
            env = self.gateway.pool.envs.get(name)
            if env is None:
                return
            try:
                answer = await self.gateway._call(env, 'ping', timeout=8) or {}
                with self.lock:
                    self.reach[name] = [True, time.time()]
                    self.logins_done[name] = answer.get('login') or 0
            except (rpc.RpcError, OSError, asyncio.TimeoutError):
                env.forget()
                with self.lock:
                    self.reach[name] = [False, time.time()]

        async def examine(name, env, forced=False):
            """One check at a time for the whole gateway, so that no two environments start a CLI process together."""
            answered = True
            async with self.checks:
                try:
                    if env.knowledge is None or forced:
                        if forced:
                            env.known_at = 0
                        await self.gateway.knowledge(env)
                    with self.lock:
                        learned = (self.auth.get(name) or {}).get('at') or 0
                        probe_interval = self.settings['probe_seconds']
                        stale = forced or learned == 0 or (probe_interval > 0 and time.time() - learned >= probe_interval)
                    if stale:
                        # The official CLI's own answer to `authenticate`; it never touches a token file.
                        state = (await self.gateway._call(env, 'status', {'auth': True}, timeout=120) or {}).get('auth') or {}
                        if state.get('signed_in') is True:
                            self.prove(name)
                        elif state.get('signed_in') is False:
                            with self.lock:
                                self.auth[name] = {'signed_in': False, 'at': time.time(), 'eligibility': None,
                                                   'reason': str(state.get('message') or state.get('code') or '')[:240]}
                except (rpc.RpcError, OSError, asyncio.TimeoutError):
                    answered, env.known_at = False, 0
                    env.forget()
                except Exception as failure:
                    log('vmhost', 'background check of %s: %s: %s' % (name, type(failure).__name__, failure))
                finally:
                    self.busy.discard(name)
                    with self.lock:
                        probe_interval = self.settings['probe_seconds']
                        if not answered:
                            self.next_check[name] = time.time() + 60
                        elif probe_interval > 0:
                            self.next_check[name] = time.time() + probe_interval
                        else:
                            # Asked-only: never poll an idle environment again on a clock until forced (login/refresh).
                            self.next_check[name] = float('inf')

        while not self.stop.is_set():
            try:
                self.gateway.refresh()
                entries = self.entries()
                names = sorted(entries)
                await asyncio.gather(*(ping(name) for name in names))
                for name in names:
                    entry = entries.get(name) or {}
                    env = self.gateway.pool.envs.get(name)
                    with self.lock:
                        reachable = self.reach.get(name, [False, 0])[0]
                        # An environment known to be signed out is not asked again on its own: nothing can
                        # have changed but a sign-in, and one that was made from the command line rather
                        # than through vm2api shows in what its daemon remembers.
                        learned = (self.auth.get(name) or {}).get('at') or 0
                        forced = name in self.force or self.logins_done.get(name, 0) > learned
                        refused = (self.auth.get(name) or {}).get('signed_in') is False and not forced
                        wanted = name in self.wanted
                        due = forced or time.time() >= self.next_check.get(name, 0)
                    if wanted:
                        self.settle(name)
                    if not entry.get('enabled', True):
                        continue
                    if env is None or not reachable or not due or refused or name in self.busy or env.in_flight \
                            or self.signing_in(name):
                        continue
                    self.busy.add(name)
                    self.force.discard(name)
                    asyncio.create_task(examine(name, env, forced))
                # The quota of an environment is read when its use calls for it, never on a round of its own.
                self.sync_direct_manifest()
                for name in names:
                    if self.usage_due(name):
                        asyncio.create_task(self.read_usage(name))
                for attempt, login in list(self.logins.items()):
                    if login.task.done():
                        self.logins.pop(attempt, None)
                now_mono = time.monotonic()
                for sid, term in list(self.terminals.items()):
                    stale = now_mono - term.last_io > (60 if term.task and term.task.done() else TERMINAL_IDLE_SECONDS)
                    if stale:
                        self.terminals.pop(sid, None)
                        if term.task and not term.task.done():
                            term.task.cancel()
                        term.client.close()
                with self.lock:
                    for token, (_, expires) in list(self.tokens.items()):
                        if expires < time.time():
                            del self.tokens[token]
            except Exception as failure:
                log('vmhost', 'watch: %s: %s' % (type(failure).__name__, failure))
            await asyncio.sleep(2)


class Server(ThreadingHTTPServer):
    address_family = socket.AF_UNIX
    daemon_threads = True
    request_queue_size = 64

    def server_bind(self):
        if os.path.exists(self.server_address):
            os.unlink(self.server_address)                 # left behind by the previous gateway process
        self.socket.bind(self.server_address)
        os.chmod(self.server_address, 0o660)
        self.server_name, self.server_port = 'antigravity-gateway', 0

    def server_close(self):
        super().server_close()
        with contextlib.suppress(OSError):
            os.unlink(self.server_address)


class HostCalls:
    """What arrives on the socket for vm2api; mixed into the gateway's request handler.
    Its `_dispatch` has to be bound here again: the handler class binds `do_POST` to its own function."""

    host = None
    timeout = 65                  # closes connections the control plane keeps idle; a turn never waits on reads

    def _dispatch(self):
        self.answered, self.pinned, self.turn = False, None, None
        try:
            self._host_handle()
        except (BrokenPipeError, ConnectionResetError, futures.CancelledError):
            pass
        except Exception as failure:
            log('vmhost', '%s %s: %s: %s' % (self.command, self.path.split('?')[0], type(failure).__name__, failure))
            if not self.answered:
                try:
                    self._send(*self._json(500, {'code': 'gemini_host_failed', 'message': 'internal host error (%s)' % type(failure).__name__}))
                except OSError:
                    pass

    do_POST = _dispatch
    do_GET = _dispatch

    def _peer_gone(self):
        """True once the caller closed its side; nothing is consumed while looking.
        These connections have a timeout (see `timeout`), and on a socket that has one Python waits
        that timeout out on a silent socket whatever flag is passed with the call. So the socket is
        made non-blocking for the look alone, and put back as it was."""
        was = self.connection.gettimeout()
        self.connection.setblocking(False)
        try:
            return self.connection.recv(1, socket.MSG_PEEK | socket.MSG_DONTWAIT) == b''
        except BlockingIOError:
            return False
        except OSError:
            return True
        finally:
            self.connection.settimeout(was)

    def _refuse(self, status, code, message):
        self._send(*self._json(status, {'code': code, 'message': str(message)[:400]}))

    def _host_handle(self):
        path = urlsplit(self.path).path
        if self.command == 'GET' and path in ('/', '/healthz'):
            return self._send(*self._json(200, {'status': 'ok', 'service': 'antigravity-gateway %s' % VERSION}))
        if self.command == 'GET' and path == '/internal/health':
            tok = self.headers.get('X-Kin-Internal-Token') or ''
            if tok and not secrets.compare_digest(tok, self.host.pool_token):
                return self._refuse(401, 'unauthorized', 'an unknown internal token')
            return self._send(*self._json(200, {
                'ok': True,
                'service': 'antigravity-gateway %s' % VERSION,
                'capabilities': ['streaming'],
                'protocol_capabilities': {'internal_wire_protocols': list(WIRES)},
            }))
        found = INTERNAL.match(path)
        if found:
            return self._internal(found)
        if self.command != 'POST':
            return self._refuse(405, 'gemini_host_protocol_error', 'POST with a JSON body is expected')
        try:
            body = json.loads(self._body() or b'{}')
        except ApiError as problem:
            return self._refuse(problem.status, 'gemini_invalid_request', problem)
        except ValueError as failure:
            return self._refuse(400, 'gemini_host_protocol_error', 'the body is not JSON: %s' % failure)
        operation = path.strip('/')
        if operation == 'infer' and isinstance(body, dict) and isinstance(body.get('body'), dict):
            # What the control plane falls back to when it cannot use the direct path. The same turn,
            # on this socket, with the caller already being the control plane.
            name = self.host.locate(str(body.get('id') or ''))
            if name is None:
                return self._refuse(404, 'gemini_environment_not_found', 'no environment has the id %s' % body.get('id'))
            self.host.note(name, body)
            ephemeral = bool(body.get('compact') or body.get('ephemeral'))
            return self._turn(name, {'request_id': body.get('request_id'), 'stream': True, 'body': body['body']},
                             body.get('wire_protocol'), ephemeral=ephemeral)
        try:
            payload = asyncio.run_coroutine_threadsafe(self.host.handle(operation, body), self.host.loop).result(290)
        except futures.TimeoutError:
            return self._refuse(504, 'gemini_inference_timeout', '%s did not finish in time' % operation)
        except Problem as problem:
            return self._refuse(problem.status, problem.code, problem)
        except Exception as failure:
            log('vmhost', '%s: %s: %s' % (operation, type(failure).__name__, failure))
            return self._refuse(500, 'gemini_host_failed', '%s failed (%s)' % (operation, type(failure).__name__))
        self._send(*self._json(200, payload))

    def _internal(self, found):
        identifier, action = found.group(1), found.group(2)
        host = self.host
        name = host.locate(identifier)
        raw = self._body()
        if name is None:
            # What tells the control plane that the target it cached no longer exists.
            return self._refuse(404, 'gemini_environment_not_found', 'no environment has the id %s' % identifier)
        if not host.token_ok(name, self.headers.get('X-Kin-Internal-Token') or ''):
            return self._refuse(401, 'unauthorized', 'an unknown or expired internal token')
        try:
            envelope = json.loads(raw or b'{}')
        except ValueError:
            return self._refuse(400, 'invalid_json', 'the body is not JSON')
        if not isinstance(envelope, dict) or not isinstance(envelope.get('request_id'), str) or not envelope['request_id']:
            return self._refuse(400, 'invalid_envelope', 'request_id is missing')
        if action == 'cancel':
            return self._send(*self._json(200, {'ok': True, 'cancelled': host.cancel(envelope['request_id'])}))
        if action not in ('messages', 'responses/compact'):
            return self._refuse(400, 'gemini_unsupported_turn', 'only whole turns are served here')
        if not isinstance(envelope.get('body'), dict):
            return self._refuse(400, 'invalid_envelope', 'body is missing')
        body = envelope['body']
        wire = (self.headers.get('X-Craggemini-Wire-Protocol') or '').strip().lower()
        if not wire:
            wire = next((name for name, key in (('openai-responses', 'input'), ('gemini', 'contents')) if key in body),
                        'anthropic' if 'system' in body or 'max_tokens' in body else 'openai-chat')
        compact = (action == 'responses/compact'
                   or str(self.headers.get('X-Craggemini-Compact') or '').strip().lower() in ('1', 'true'))
        ephemeral = (compact
                     or str(self.headers.get('X-Craggemini-Session-Ephemeral') or '').strip().lower() in ('1', 'true'))
        self._turn(name, envelope, wire, ephemeral=ephemeral)

    def _turn(self, name, envelope, wire, ephemeral=False):
        wire = str(wire or '').strip().lower()
        module, body = WIRE_MODULE.get(wire), envelope.get('body')
        if module is None or not isinstance(body, dict) or WIRE_KEYS.get(wire) not in body:
            return self._refuse(400, 'gemini_unsupported_turn', 'the wire protocol %r does not fit the body' % wire)
        try:
            if module is protocols.gemini:
                # The model travels in the body here; on the public API it is in the path.
                request, options = module.parse(body, {'mode': 'stream', 'model': str(body.get('model') or '')}, {'alt': ['sse']})
            else:
                # The control plane always takes a stream, also for a caller that asked for a whole answer.
                request, options = module.parse(body, {'mode': 'chat'}, {})
                options['stream'] = True
                if module is protocols.openai_chat:
                    # It takes the usage from the chunk that carries it whoever the caller was, and keeps
                    # that chunk from a caller who did not ask for it: so the chunk is always sent here.
                    options['usage'] = True
        except ApiError as problem:
            return self._refuse(*told(problem), wording(problem))
        except (ValueError, TypeError, KeyError, AttributeError, IndexError) as problem:
            return self._refuse(400, 'invalid_request', 'malformed request: %s' % problem)
        if ephemeral:
            request['ephemeral'] = True
        self.pinned, self.turn = name, (name, envelope.get('request_id') or '', request.get('model') or '')
        self._relay(module.Stream(request, request.get('model') or '', options), request)

    def _relay(self, stream, request):
        """Stream one turn for the control plane. Nothing is sent until the answer has begun or the turn is
        over: a failure before any output is then a plain HTTP error, which the control plane maps exactly
        (busy, not signed in, the request's own fault), instead of an error frame inside a stream it has
        already accepted. It also keeps the control plane's silence clock, which starts with the headers,
        from running while the model is still thinking."""
        inbox = queue.Queue()
        future = self._start(request, lambda kind, value: self.loop.call_soon_threadsafe(inbox.put_nowait, (kind, value)), live=True)

        def gone():
            # A caller that hangs up before anything is sent would otherwise never be noticed.
            if self._peer_gone():
                future.cancel()
                log('vmhost', 'the control plane went away while %s was answering; the turn was cancelled' % self.pinned)
                return True
            return False

        def until_end(held):
            """See the turn through until the answer has begun (or the turn is over); what is under way
            is held back. Returns whether the answer has begun, or None if the caller went away."""
            while True:
                try:
                    item = inbox.get(timeout=0.5)
                except queue.Empty:
                    if gone():
                        return None
                    continue
                if item[0] == 'end':
                    return False
                data = stream.event(*item)
                if data:
                    held.append(data)
                if item[0] in ('text', 'tool_calls') or (item[0] == 'thought' and data):
                    return True

        def forward():
            """From then on everything is sent as it arrives."""
            while True:
                try:
                    item = inbox.get(timeout=0.5)
                except queue.Empty:
                    if gone():
                        return False
                    continue
                if item[0] == 'end':
                    return True
                data = stream.event(*item)
                if data:
                    self.wfile.write(data)
                    self.wfile.flush()

        try:
            held = [stream.start()]
            begun = until_end(held)
            if begun is None:
                return
            if not begun:
                try:
                    held.append(stream.end(future.result()))
                except ApiError as problem:
                    return self._refuse(*told(problem), wording(problem))
                except futures.CancelledError:
                    return self._refuse(499, 'gemini_inference_cancelled', 'the turn was cancelled')
            self.close_connection = True
            self.answered = True
            self.send_response(200)
            for header, value in STREAM_HEAD:
                self.send_header(header, value)
            self.end_headers()
            for data in held:
                self.wfile.write(data)
            self.wfile.flush()
            if begun and not forward():
                return
            if begun:
                try:
                    self.wfile.write(stream.end(future.result()))
                except futures.CancelledError:
                    return
                except ApiError as problem:
                    self.wfile.write(marked(stream, problem))
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            future.cancel()
            log('vmhost', 'the control plane closed the connection while %s was answering; the turn was cancelled' % self.pinned)
        except Exception as failure:
            future.cancel()
            log('vmhost', 'a turn could not be streamed: %s: %s' % (type(failure).__name__, failure))
            try:
                if self.answered:
                    self.wfile.write(marked(stream, ApiError(500, 'internal gateway error', 'api_error')))
                    self.wfile.flush()
                else:
                    self._refuse(500, 'gemini_host_failed', 'the turn could not be run (%s)' % type(failure).__name__)
            except OSError:
                pass

    def _start(self, request, emit, live=False):
        future = super()._start(request, emit, live)
        if self.turn:
            self.host.follow_run(*self.turn, future)
        return future


async def serve(gateway, handler):
    """Start answering vm2api on the configured socket; returns once the socket listens."""
    host = Host(gateway)
    combined = type('HostHandler', (HostCalls, handler), {})
    combined.host = host
    Path(host.settings['socket']).parent.mkdir(mode=0o750, parents=True, exist_ok=True)
    server = Server(host.settings['socket'], combined)
    threading.Thread(target=server.serve_forever, kwargs={'poll_interval': 0.5}, daemon=True).start()
    pool_dir = Path(host.settings['socket']).parent / 'd' / 'pool'
    pool_dir.mkdir(mode=0o750, parents=True, exist_ok=True)
    host.sync_direct_manifest()
    direct_server = Server(str(pool_dir / 'kernel.sock'), combined)
    threading.Thread(target=direct_server.serve_forever, kwargs={'poll_interval': 0.5}, daemon=True).start()
    server.direct_server = direct_server
    gateway.host = host
    asyncio.create_task(host.watch())
    log('vmhost', 'answering vm2api on %s (direct pool %s; its container sees %s); privileged helper at %s' % (
        host.settings['socket'], pool_dir / 'kernel.sock', host.settings['remote'], host.settings['admin']))
    return server
