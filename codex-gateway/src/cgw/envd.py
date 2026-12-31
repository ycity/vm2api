"""Isolated environment daemon (`codex-env-<name>.service`).

Runs inside `PrivateNetwork=yes` under `cgw-<name>`:
1. Takes the environment's private UTS hostname and drops all Linux capabilities.
2. Verifies the official unpatched `codex` binary SHA-256 against the runtime manifest.
3. Starts the loopback HTTP CONNECT + SOCKS5 relay bridging to `egress.sock`.
4. Keeps a model catalog without the official CLI's own tool surface on disk (see model_catalog)
   and starts every worker with it, so only client-supplied tools exist and are called directly.
5. Manages resident `codex app-server --stdio` workers with stateful thread + parked tool-call
   reuse, clean cancellation, interactive login, quota/model queries, and credential reload."""
import asyncio
import base64
import contextlib
import ctypes
import hashlib
import http.client
import json
import os
import platform
import re
import socket
import ssl
import subprocess
import sys
import time
import uuid
from pathlib import Path
from urllib.parse import urlsplit

from . import codex_rpc, model_catalog, relay, rpc, runtime
from .common import (GW_GROUP, GW_USER, MAX_WORKERS_LIMIT, PYTHON, RELAY_HTTP_PORT, RELAY_SOCKS_PORT,
                     WORKER_IDLE_SECONDS, WORKER_START_TIMEOUT, check_name, codex_home,
                     egress_sock, env_home, env_sock, env_tmp, env_work, gid_of, log, uid_of)

def _capset_syscall(machine=None):
    arch = (machine if machine is not None else platform.machine()).lower()
    if arch in ('aarch64', 'arm64'):
        return 91   # Linux aarch64 __NR_capset
    return 126      # Linux x86_64 __NR_capset


CAPSET = _capset_syscall()
CAPABILITY_VERSION = 0x20080522
PR_CAP_AMBIENT, PR_CAP_AMBIENT_CLEAR_ALL = 47, 4
ZERO_CAPS = '0000000000000000'
CAP_FIELDS = ('CapEff:', 'CapPrm:', 'CapAmb:', 'CapInh:')

REAP_INTERVAL = 30
THREAD_IDLE_SECONDS = 3600
SESSION_WAIT_SECONDS = max(0.0, float(os.environ.get('CGW_SESSION_WAIT_SECONDS', '25')))
ACTIVE_THREAD_PROTECT_SECONDS = max(0.0, float(os.environ.get('CGW_ACTIVE_THREAD_PROTECT_SECONDS', '300')))
MAX_CACHED_THREADS = 64
TOOL_BATCH_MS = max(10, int(os.environ.get('CGW_TOOL_BATCH_MS', '60')))
TOOL_USAGE_GRACE_MS = max(0, int(os.environ.get('CGW_TOOL_USAGE_GRACE_MS', '250')))
PRESERVE_OFFICIAL_BASE = os.environ.get('CGW_PRESERVE_OFFICIAL_BASE', '1').strip().lower() not in ('0', 'false', 'no', 'off')
LOGIN_TIMEOUT = 15 * 60
CODEX_SEARCH_HOST = 'chatgpt.com'
CODEX_SEARCH_PORT = 443
CODEX_SEARCH_PATH = '/backend-api/codex/alpha/search'
CODEX_SEARCH_TIMEOUT = 45
MAX_SEARCH_RESPONSE_BYTES = 16 * 1024 * 1024
_SEARCH_FWD_REQ_HEADERS = frozenset({'x-codex-turn-metadata', 'x-codex-beta-features'})
_SEARCH_FWD_RESP_HEADERS = frozenset({
    'retry-after',
    'x-request-id',
    'openai-processing-ms',
    'x-codex-plan-type',
    'x-codex-primary-used-percent',
    'x-codex-primary-window-minutes',
    'x-codex-primary-reset-after-seconds',
    'x-codex-secondary-used-percent',
    'x-codex-secondary-window-minutes',
    'x-codex-secondary-reset-after-seconds',
    'x-codex-credits-has-credits',
    'x-codex-credits-unlimited',
    'x-codex-credits-balance',
    'x-codex-safety-buffering-enabled',
})
_REVOKED_RE = re.compile(
    r'token_revoked|oauth_revoked|refresh_token_reused|invalidated oauth token|account_deactivated|invalid_grant',
    re.I,
)


def _decode_jwt_account_id(token):
    parts = str(token or '').split('.')
    if len(parts) < 2:
        return ''
    try:
        pad = '=' * (-len(parts[1]) % 4)
        claims = json.loads(base64.urlsafe_b64decode(parts[1] + pad).decode('utf-8'))
        auth_ns = claims.get('https://api.openai.com/auth') if isinstance(claims, dict) else None
        if isinstance(auth_ns, dict) and auth_ns.get('chatgpt_account_id'):
            return str(auth_ns['chatgpt_account_id']).strip()
    except Exception:
        pass
    return ''


def _codex_cli_version(runtime_info):
    for key in ('version', 'banner'):
        raw = str((runtime_info or {}).get(key) or '').strip()
        m = re.search(r'(\d+\.\d+\.\d+(?:[-+][A-Za-z0-9._-]+)?)', raw)
        if m:
            return m.group(1)
    return '0.177.3'


def _looks_like_official_codex_base(text):
    head = str(text or '').strip()[:600].lower()
    if not head:
        return False
    return (
        'you are codex' in head
        or 'running in the codex cli' in head
        or 'codex cli, a terminal-based coding' in head
    )


def resolve_thread_instructions(base_instructions, developer_instructions, preserve_official=None):
    """Preserve official Codex built-in `model.base_instructions` for non-Codex clients.

    If a client already supplies official Codex base instructions, pass them through as
    `baseInstructions` to avoid duplicating ~5K tokens. Otherwise omit `baseInstructions` so the
    official CLI emits its authentic built-in prompt and place the client's system prompt in
    `developerInstructions` (the standard Codex role for project/user instructions)."""
    base = str(base_instructions or '').strip() or None
    dev = str(developer_instructions or '').strip() or None
    if preserve_official is None:
        preserve_official = PRESERVE_OFFICIAL_BASE
    if not base or not preserve_official or _looks_like_official_codex_base(base):
        return base, dev
    combined_dev = (base + '\n\n' + dev) if dev else base
    return None, combined_dev

DISABLED_BUILTIN_FEATURES = {
    'shell_tool': False,
    # Only honoured together with the managed pin: the official CLI re-enables unified_exec
    # unless a requirements layer pins it off (see managed_requirements_pinned).
    'unified_exec': False,
    'multi_agent_v2': False,
    'default_mode_request_user_input': False,
    'send_message_to_user_async': False,
    'current_time_reminder': False,
    'browser_use': False,
    'computer_use': False,
    'apps': False,
    'skill_search': False,
    'sleep_tool': False,
    'view_image': False,
    'goals': False,
    'tool_suggest': False,
    'daemon_auto_start': False,
    'multi_agent': False,
    'plugins': False,
    'image_generation': False,
    'hooks': False,
    'pets': False,
}

APPROVAL_METHODS = {
    'item/commandExecution/requestApproval',
    'item/fileChange/requestApproval',
    'item/permissions/requestApproval',
    'item/tool/requestUserInput',
}


def _proc_status_field(field):
    try:
        with open('/proc/self/status', 'r', encoding='utf-8') as fh:
            for line in fh:
                if line.startswith(field):
                    return line.split()[1]
    except OSError:
        pass
    return None


def _verify_zero_capabilities():
    left = {f[:-1]: _proc_status_field(f) for f in CAP_FIELDS}
    if any(val != ZERO_CAPS for val in left.values()):
        raise SystemExit('refusing to run: capabilities not fully cleared: %s' % left)


def _read_os_release():
    info = {}
    try:
        with open('/etc/os-release', 'r', encoding='utf-8') as fh:
            for raw in fh:
                line = raw.strip()
                if not line or line.startswith('#') or '=' not in line:
                    continue
                k, v = line.split('=', 1)
                info[k.strip()] = v.strip().strip('"').strip("'")
    except OSError:
        pass
    return info


def _os_user_agent_token():
    info = _read_os_release()
    distro = info.get('NAME') or info.get('ID') or 'Ubuntu'
    if distro.lower().startswith('debian'):
        distro = 'Debian'
    elif distro.lower().startswith('ubuntu'):
        distro = 'Ubuntu'
    ver = info.get('VERSION_ID') or '24.04'
    arch = platform.machine() or 'x86_64'
    return '%s %s; %s' % (distro, ver, arch)


def _drop_capabilities():
    class Header(ctypes.Structure):
        _fields_ = [('version', ctypes.c_uint32), ('pid', ctypes.c_int)]

    class Data(ctypes.Structure):
        _fields_ = [(name, ctypes.c_uint32) for name in ('effective', 'permitted', 'inheritable') * 2]

    header = Header(CAPABILITY_VERSION, 0)
    data = Data()
    ctypes.memset(ctypes.byref(data), 0, ctypes.sizeof(data))
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.syscall(CAPSET, ctypes.byref(header), ctypes.byref(data)) != 0:
        raise SystemExit('refusing to run: cannot drop capabilities (%s)' % os.strerror(ctypes.get_errno()))
    if libc.prctl(PR_CAP_AMBIENT, PR_CAP_AMBIENT_CLEAR_ALL, 0, 0, 0) != 0:
        raise SystemExit('refusing to run: cannot clear ambient capabilities (%s)' % os.strerror(ctypes.get_errno()))
    _verify_zero_capabilities()


def _take_private_hostname():
    if os.environ.get('CGW_CONTAINER') == '1':
        _verify_zero_capabilities()
        hostname = socket.gethostname().strip()
        if not 0 < len(hostname) <= 63:
            raise SystemExit('refusing to run: container has no valid hostname')
        return hostname
    hostname = open('/etc/hostname', 'r', encoding='utf-8').read().strip()
    if not 0 < len(hostname) <= 63:
        raise SystemExit('refusing to run: environment has no private hostname')
    try:
        os.unshare(os.CLONE_NEWUTS)
        socket.sethostname(hostname)
    except OSError as err:
        raise SystemExit('refusing to run: cannot set private hostname (%s)' % err)
    _drop_capabilities()
    if socket.gethostname() != hostname:
        raise SystemExit('refusing to run: private hostname did not take effect')
    return hostname


def _build_thread_config(web_search_mode='disabled'):
    return {
        'cli_auth_credentials_store': 'file',
        'check_for_update_on_startup': False,
        'analytics': {'enabled': False},
        'web_search': web_search_mode if web_search_mode in ('disabled', 'cached', 'live') else 'disabled',
        'features': dict(DISABLED_BUILTIN_FEATURES),
        # A client that sends `request_user_input` must get the model's question forwarded; the
        # built-in tool of that name would be answered inside the sandbox instead.
        'tools': {'experimental_request_user_input': {'enabled': False}},
    }


MANAGED_REQUIREMENTS_PATH = Path('/etc/codex/requirements.toml')


def managed_requirements_pinned(text):
    """True when the managed requirements pin `unified_exec = false` inside their `[features]` table.

    The official CLI ignores this flag from config and per-thread overrides; the pin keeps its
    built-in shell implementation off, so nothing but client tools can act inside the sandbox
    (see model_catalog for why client tools are called directly at all)."""
    table = None
    for raw in str(text or '').splitlines():
        line = raw.strip()
        if not line or line.startswith('#'):
            continue
        if line.startswith('['):
            table = line
            continue
        if table == '[features]' and re.match(r'^unified_exec\s*=\s*false\s*(#.*)?$', line):
            return True
    return False


def _require_managed_requirements(path=MANAGED_REQUIREMENTS_PATH):
    try:
        text = Path(path).read_text(encoding='utf-8')
    except OSError as err:
        raise SystemExit('refusing to run: cannot read managed requirements %s (%s)' % (
            path, err.strerror or type(err).__name__))
    if not managed_requirements_pinned(text):
        raise SystemExit('refusing to run: %s does not pin "unified_exec = false" under [features]; '
                         'the official CLI could run its built-in shell inside the sandbox' % path)


def _extract_usage(token_usage):
    if not isinstance(token_usage, dict):
        return None
    part = token_usage.get('last') if isinstance(token_usage.get('last'), dict) else token_usage
    inp = int(part.get('inputTokens') or part.get('input_tokens') or 0)
    cached = int(part.get('cachedInputTokens') or part.get('cached_input_tokens') or 0)
    cache_write = int(part.get('cacheWriteInputTokens') or part.get('cache_write_input_tokens') or 0)
    out = int(part.get('outputTokens') or part.get('output_tokens') or 0)
    reasoning = int(part.get('reasoningOutputTokens') or part.get('reasoning_output_tokens') or 0)
    total = int(part.get('totalTokens') or part.get('total_tokens') or (inp + out))
    return {
        'input_tokens': inp,
        'cached_tokens': cached,
        'cache_write_tokens': cache_write,
        'output_tokens': out,
        'reasoning_tokens': reasoning,
        'total_tokens': total,
    }


def _extract_embedded_error(*texts):
    """Parse an upstream JSON error embedded in a turn error message or details.

    `codex app-server` surfaces some upstream HTTP/WS 4xx responses under `codexErrorInfo: "other"`
    with the raw JSON body in `message` (for example `{"type":"error","error":{"type":"invalid_request_error",...},"status":400}`).
    """
    for raw in texts:
        if not isinstance(raw, str):
            continue
        s = raw.strip()
        if not s:
            continue
        candidates = [s]
        brace = s.find('{')
        if brace > 0:
            candidates.append(s[brace:])
        for cand in candidates:
            try:
                obj = json.loads(cand)
            except ValueError:
                continue
            if not isinstance(obj, dict):
                continue
            err = obj.get('error') if isinstance(obj.get('error'), dict) else {}
            status = obj.get('status')
            if not (isinstance(status, int) and not isinstance(status, bool) and 400 <= status < 600):
                err_status = err.get('status')
                status = (err_status if (isinstance(err_status, int) and not isinstance(err_status, bool)
                                         and 400 <= err_status < 600) else None)
            err_type = str(err.get('type') or '').strip()
            raw_code = err.get('code')
            err_code = str(raw_code).strip() if raw_code else ''
            if status is not None or err_type or err_code:
                return status, err_type, err_code
    return None, '', ''


def _classify_turn_error(turn_error):
    if not isinstance(turn_error, dict):
        return {'status': 502, 'code': 'codex_turn_failed', 'message': str(turn_error or 'turn failed')}
    message = str(turn_error.get('message') or 'turn failed')
    info = turn_error.get('codexErrorInfo')
    info_key = ''
    http_status = None
    if isinstance(info, str):
        info_key = info
    elif isinstance(info, dict) and info:
        info_key = next(iter(info.keys()))
        sub = info.get(info_key)
        if isinstance(sub, dict) and isinstance(sub.get('httpStatusCode'), int):
            http_status = sub['httpStatusCode']
    emb_status, emb_type, emb_code = _extract_embedded_error(message, turn_error.get('additionalDetails'))
    if http_status is None and emb_status is not None:
        http_status = emb_status
    lower_msg = message.lower()
    if info_key == 'unauthorized' or http_status == 401 or 'unauthorized' in lower_msg or 'token_revoked' in lower_msg or 'reauth' in lower_msg:
        return {'status': 401, 'code': 'reauth_required', 'message': message}
    if info_key == 'usageLimitExceeded' or http_status == 429 or 'rate limit' in lower_msg or 'usage limit' in lower_msg:
        return {'status': 429, 'code': 'usage_limit_reached', 'message': message}
    if info_key == 'contextWindowExceeded' or 'context length' in lower_msg or 'context window' in lower_msg:
        return {'status': 400, 'code': 'context_length_exceeded', 'message': message}
    if info_key == 'modelNotFound' or 'not supported when using codex' in lower_msg or 'model_not_found' in lower_msg:
        return {'status': 400, 'code': 'model_not_found', 'message': message}
    if info_key == 'badRequest' or http_status == 400 or emb_type == 'invalid_request_error':
        return {'status': 400, 'code': emb_code or 'invalid_request', 'message': message}
    if info_key in ('httpConnectionFailed', 'responseStreamConnectionFailed', 'responseStreamDisconnected',
                    'responseTooManyFailedAttempts', 'serverOverloaded'):
        return {'status': http_status if http_status and http_status >= 400 else 502,
                'code': 'upstream_transport', 'message': message}
    if http_status and http_status >= 400:
        return {'status': http_status, 'code': emb_code or info_key or ('http_%d' % http_status), 'message': message}
    return {'status': 502, 'code': info_key or 'codex_turn_failed', 'message': message}


def _transcript_fallback(history_items):
    """Compact textual fallback if `thread/inject_items` is rejected by a CLI build."""
    lines = ['[Prior conversation history]']
    for item in history_items:
        if not isinstance(item, dict):
            continue
        kind = item.get('type')
        if kind == 'message':
            role = item.get('role') or 'user'
            parts = []
            content = item.get('content')
            if isinstance(content, str):
                parts.append(content)
            elif isinstance(content, list):
                for p in content:
                    if isinstance(p, dict) and p.get('text'):
                        parts.append(str(p['text']))
            if parts:
                lines.append('%s: %s' % (role.upper(), '\n'.join(parts)))
        elif kind == 'function_call':
            lines.append('ASSISTANT_TOOL_CALL %s(%s) [id=%s]' % (
                item.get('name', ''), str(item.get('arguments', ''))[:4000], item.get('call_id', '')))
        elif kind == 'function_call_output':
            lines.append('TOOL_RESULT [id=%s]: %s' % (
                item.get('call_id', ''), str(item.get('output', ''))[:8000]))
    return '\n\n'.join(lines)


class CachedThread:
    def __init__(self, thread_id, config_hash, developer_instructions=None):
        self.thread_id = thread_id
        self.config_hash = config_hash
        self.developer_instructions = developer_instructions or ''
        self.committed_hashes = []
        self.parked_calls = {}   # call_id -> {'req_id': ..., 'tool': ..., 'namespace': ..., 'turn_id': ...}
        self.active_turn_id = None
        self.last_usage = None
        self.last_used = time.monotonic()


def _usage_signature(usage):
    if not isinstance(usage, dict):
        return None
    return (
        int(usage.get('input_tokens') or 0),
        int(usage.get('cached_tokens') or 0),
        int(usage.get('output_tokens') or 0),
        int(usage.get('reasoning_tokens') or 0),
        int(usage.get('cache_write_tokens') or 0),
    )


class ActiveTurn:
    """Tracks one in-flight streaming turn on a worker."""

    def __init__(self, run_id, thread_id, emit, loop, mode='cold', prev_usage=None):
        self.run_id = run_id
        self.thread_id = thread_id
        self.turn_id = None
        self.emit = emit
        self.loop = loop
        self.mode = mode
        self.prev_usage_sig = _usage_signature(prev_usage) if mode == 'tool_resume' else None
        self.step_responded = (mode != 'tool_resume')
        self.usage_authoritative = False
        self.done = loop.create_future()
        self.tool_calls = []
        self.parked = {}
        self._tool_timer = None
        self._awaiting_tool_usage = False
        self.usage = None
        self.text_parts = []
        self.reasoning_parts = []
        self.reasoning_summary_parts = []
        self.error = None
        self.status = None
        self.upstream_sent = False

    def _has_fresh_usage(self):
        if self.usage is None:
            return False
        if self.usage_authoritative or self.prev_usage_sig is None:
            return True
        return _usage_signature(self.usage) != self.prev_usage_sig

    def schedule_tool_flush(self):
        if self._tool_timer is not None:
            self._tool_timer.cancel()
        self._awaiting_tool_usage = False
        self._tool_timer = self.loop.call_later(TOOL_BATCH_MS / 1000.0, self._on_tool_batch_timer)

    def _on_tool_batch_timer(self):
        self._tool_timer = None
        if self.done.done() or not self.tool_calls:
            return
        if not self._has_fresh_usage() and TOOL_USAGE_GRACE_MS > 0:
            self._awaiting_tool_usage = True
            self._tool_timer = self.loop.call_later(TOOL_USAGE_GRACE_MS / 1000.0, self._flush_tools)
            return
        self._flush_tools()

    def note_usage(self, usage, authoritative=False):
        if not usage:
            return
        if not authoritative and not self.step_responded:
            return
        self.usage = usage
        if authoritative:
            self.usage_authoritative = True
        if self._has_fresh_usage():
            self.emit({'type': 'usage', 'usage': usage})
        if self._awaiting_tool_usage and self._has_fresh_usage() and self.tool_calls and not self.done.done():
            self._awaiting_tool_usage = False
            if self._tool_timer is not None:
                self._tool_timer.cancel()
                self._tool_timer = None
            self._flush_tools()

    def _flush_tools(self):
        self._tool_timer = None
        self._awaiting_tool_usage = False
        if not self.done.done() and self.tool_calls:
            self.done.set_result({
                'stop_reason': 'tool_use',
                'turn_id': self.turn_id,
                'tool_calls': list(self.tool_calls),
                'parked': dict(self.parked),
                'usage': self.usage,
                'text': ''.join(self.text_parts),
                'reasoning': ''.join(self.reasoning_parts),
                'reasoning_summary': ''.join(self.reasoning_summary_parts),
            })

    def finish(self, result):
        if self._tool_timer is not None:
            self._tool_timer.cancel()
            self._tool_timer = None
        if not self.done.done():
            self.done.set_result(result)

    def fail(self, exc):
        if self._tool_timer is not None:
            self._tool_timer.cancel()
            self._tool_timer = None
        if not self.done.done():
            self.done.set_exception(exc)


class Worker:
    def __init__(self, number, daemon):
        self.number = number
        self.daemon = daemon
        self.client = None
        self.busy = False
        self.starting = False
        self.stale_auth = False
        self.idle_since = time.monotonic()
        self.spawned = 0
        self.model_catalog = False  # This worker process was started with the gateway catalog
        self.threads = {}        # session_key -> CachedThread
        self.pending_evict = []  # stale CachedThread objects to clean when idle
        self.waiters = 0
        self.active_turn = None  # ActiveTurn currently streaming on this worker
        self.login_waiter = None

    @property
    def usable(self):
        return self.client is not None and self.client.alive and not self.stale_auth

    def describe(self):
        info = self.client.server_info if self.client else {}
        return {
            'number': self.number,
            'state': 'starting' if self.starting else 'busy' if self.busy else 'idle',
            'pid': self.client.process.pid if (self.client and self.client.process) else None,
            'user_agent': info.get('userAgent') or info.get('serverInfo', {}).get('version'),
            'model_catalog': self.model_catalog,
            'spawned': self.spawned,
            'cached_threads': len(self.threads),
            'waiters': self.waiters,
            'idle_seconds': 0 if self.busy or self.starting else int(time.monotonic() - self.idle_since),
        }

    async def ensure_started(self):
        if self.usable:
            return self.client
        await self.close()
        self.starting = True
        try:
            cmd = codex_rpc.build_command(runtime.binary())
            self.model_catalog = await self.daemon.ensure_model_catalog()
            if self.model_catalog:
                cmd += model_catalog.override_args(self.daemon.codex_dir)
            client_info = codex_rpc.default_client_info((self.daemon.runtime_info or {}).get('version'))
            client = codex_rpc.CodexClient(
                cmd,
                self.daemon.child_env(),
                self.daemon.work,
                on_notification=self._on_notification,
                on_request=self._on_request,
                client_info=client_info,
            )
            await client.start(timeout=WORKER_START_TIMEOUT)
            self.client = client
            self.stale_auth = False
            self.spawned += 1
            self.daemon.stats['spawned'] += 1
            return client
        finally:
            self.starting = False

    async def close(self):
        self.threads.clear()
        self.pending_evict.clear()
        if self.active_turn is not None:
            self.active_turn.fail(rpc.RpcError('worker_closed', 'codex worker closed'))
            self.active_turn = None
        if self.client is not None:
            client, self.client = self.client, None
            await client.close()

    def _on_notification(self, method, params):
        params = params if isinstance(params, dict) else {}
        if method == 'account/rateLimits/updated':
            self.daemon.last_rate_limits = params.get('rateLimits') or params
            return
        if method == 'account/login/completed':
            if self.login_waiter is not None and not self.login_waiter.done():
                self.login_waiter.set_result(params)
            return
        turn = self.active_turn
        if turn is None:
            return
        tid = params.get('threadId')
        if tid and turn.thread_id and tid != turn.thread_id:
            return
        if method == 'turn/started':
            t_obj = params.get('turn') or {}
            if isinstance(t_obj, dict) and t_obj.get('id'):
                turn.turn_id = t_obj['id']
            turn.step_responded = True
            turn.upstream_sent = True
            turn.emit({'type': 'turn_started', 'thread_id': turn.thread_id, 'turn_id': turn.turn_id})
        elif method == 'item/agentMessage/delta':
            delta = params.get('delta') or ''
            if delta:
                turn.step_responded = True
                turn.upstream_sent = True
                turn.text_parts.append(delta)
                turn.emit({'type': 'text_delta', 'delta': delta, 'item_id': params.get('itemId')})
        elif method == 'item/reasoning/summaryTextDelta':
            delta = params.get('delta') or ''
            if delta:
                turn.step_responded = True
                turn.upstream_sent = True
                turn.reasoning_summary_parts.append(delta)
                turn.emit({'type': 'reasoning_summary_delta', 'delta': delta,
                           'item_id': params.get('itemId'), 'summary_index': params.get('summaryIndex', 0)})
        elif method == 'item/reasoning/textDelta':
            delta = params.get('delta') or ''
            if delta:
                turn.step_responded = True
                turn.upstream_sent = True
                turn.reasoning_parts.append(delta)
                turn.emit({'type': 'reasoning_delta', 'delta': delta,
                           'item_id': params.get('itemId'), 'content_index': params.get('contentIndex', 0)})
        elif method == 'thread/tokenUsage/updated':
            usage = _extract_usage(params.get('tokenUsage'))
            if usage:
                turn.note_usage(usage, authoritative=False)
        elif method == 'rawResponse/completed':
            turn.step_responded = True
            usage = _extract_usage(params.get('usage'))
            if usage:
                turn.note_usage(usage, authoritative=True)
        elif method == 'error':
            will_retry = bool(params.get('willRetry'))
            err_info = _classify_turn_error(params.get('error'))
            turn.emit({'type': 'notice', 'will_retry': will_retry, 'error': err_info})
            if not will_retry:
                turn.error = err_info
        elif method == 'turn/completed':
            turn.step_responded = True
            t_obj = params.get('turn') if isinstance(params.get('turn'), dict) else {}
            status = str(t_obj.get('status') or 'completed')
            turn.status = status
            if t_obj.get('error'):
                turn.error = _classify_turn_error(t_obj['error'])
            # Extract final text from turn.items if no deltas were streamed (e.g. non-streaming edge)
            if not turn.text_parts and isinstance(t_obj.get('items'), list):
                for item in t_obj['items']:
                    if isinstance(item, dict) and item.get('type') == 'agentMessage' and item.get('text'):
                        turn.text_parts.append(str(item['text']))
                        turn.emit({'type': 'text_delta', 'delta': str(item['text']), 'item_id': item.get('id')})
            if status == 'failed' or turn.error:
                err = turn.error or {'status': 502, 'code': 'codex_turn_failed', 'message': 'codex turn failed'}
                turn.finish({
                    'stop_reason': 'error',
                    'turn_id': t_obj.get('id') or turn.turn_id,
                    'error': err,
                    'usage': turn.usage,
                    'text': ''.join(turn.text_parts),
                    'reasoning': ''.join(turn.reasoning_parts),
                    'reasoning_summary': ''.join(turn.reasoning_summary_parts),
                    'upstream_sent': turn.upstream_sent,
                })
            elif status == 'interrupted':
                turn.finish({
                    'stop_reason': 'cancelled',
                    'turn_id': t_obj.get('id') or turn.turn_id,
                    'usage': turn.usage,
                    'text': ''.join(turn.text_parts),
                    'reasoning': ''.join(turn.reasoning_parts),
                    'reasoning_summary': ''.join(turn.reasoning_summary_parts),
                    'upstream_sent': turn.upstream_sent,
                })
            else:
                turn.finish({
                    'stop_reason': 'end_turn',
                    'turn_id': t_obj.get('id') or turn.turn_id,
                    'usage': turn.usage,
                    'text': ''.join(turn.text_parts),
                    'reasoning': ''.join(turn.reasoning_parts),
                    'reasoning_summary': ''.join(turn.reasoning_summary_parts),
                    'upstream_sent': True,
                })

    async def _on_request(self, client, req_id, method, params):
        if method == 'item/tool/call':
            turn = self.active_turn
            tid = params.get('threadId')
            if turn is None or (tid and turn.thread_id and tid != turn.thread_id):
                await client.respond(req_id, {
                    'contentItems': [{'type': 'inputText', 'text': 'Tool call rejected: no active turn'}],
                    'success': False,
                })
                return
            call_id = str(params.get('callId') or ('call_' + uuid.uuid4().hex[:12]))
            tool_name = str(params.get('tool') or '')
            namespace = params.get('namespace')
            arguments = params.get('arguments')
            if not isinstance(arguments, str):
                arguments_str = json.dumps(arguments if arguments is not None else {}, ensure_ascii=False)
            else:
                arguments_str = arguments
            call = {
                'call_id': call_id,
                'name': tool_name,
                'namespace': namespace,
                'arguments': arguments_str,
            }
            turn.step_responded = True
            turn.upstream_sent = True
            turn.tool_calls.append(call)
            turn.parked[call_id] = {
                'req_id': req_id,
                'tool': tool_name,
                'namespace': namespace,
                'turn_id': params.get('turnId') or turn.turn_id,
            }
            turn.emit({'type': 'tool_call', 'call': call})
            turn.schedule_tool_flush()
            return
        if method in APPROVAL_METHODS:
            # Never permit built-in shell execution or filesystem edits inside the gateway sandbox.
            if method == 'item/tool/requestUserInput':
                await client.respond(req_id, {'answers': {}})
            elif method == 'item/permissions/requestApproval':
                await client.respond(req_id, {'permissions': {}, 'scope': 'turn'})
            else:
                await client.respond(req_id, {'decision': 'decline'})
            return
        await client.respond_error(req_id, -32601, 'unsupported server request: %s' % method)


class Daemon:
    def __init__(self, name, sock_path=None, egress_path=None, home_dir=None, tmp_dir=None, work_dir=None,
                 http_port=RELAY_HTTP_PORT, socks_port=RELAY_SOCKS_PORT, test_mode=False):
        self.name = name
        self.test_mode = bool(test_mode or os.environ.get('CGW_TEST_MODE') == '1')
        self.home = Path(home_dir) if home_dir else Path(os.environ.get('CGW_HOME_DIR') or env_home(name))
        self.codex_dir = self.home / '.codex'
        self.tmp = Path(tmp_dir) if tmp_dir else Path(os.environ.get('CGW_TMP_DIR') or env_tmp(name))
        self.work = Path(work_dir) if work_dir else Path(os.environ.get('CGW_WORKSPACE_DIR') or env_work(name))
        self.sock_path = Path(sock_path) if sock_path else Path(os.environ.get('CGW_ENV_SOCK') or env_sock(name))
        self.egress_path = Path(egress_path) if egress_path else Path(os.environ.get('CGW_EGRESS_SOCK') or egress_sock(name))
        self.http_port = int(http_port)
        self.socks_port = int(socks_port)
        self.max_workers = max(1, min(MAX_WORKERS_LIMIT, int(os.environ.get('CGW_MAX_WORKERS', '2'))))
        self.worker_idle_seconds = max(60, int(os.environ.get('CGW_WORKER_IDLE_SECONDS', str(WORKER_IDLE_SECONDS))))
        self.thread_idle_seconds = max(30, int(os.environ.get('CGW_THREAD_IDLE_SECONDS', str(THREAD_IDLE_SECONDS))))
        self.session_wait_seconds = max(0.0, float(os.environ.get('CGW_SESSION_WAIT_SECONDS', str(SESSION_WAIT_SECONDS))))
        self.active_thread_protect_seconds = max(
            0.0, float(os.environ.get('CGW_ACTIVE_THREAD_PROTECT_SECONDS', str(ACTIVE_THREAD_PROTECT_SECONDS)))
        )
        self.workers = []
        self.next_number = 0
        self.changed = asyncio.Event()
        self.active_runs = {}   # run_id -> (worker, active_turn)
        self.started = time.time()
        self.hostname = socket.gethostname()
        self.runtime_info = {}
        self.last_rate_limits = None
        self.stats = {'spawned': 0, 'runs': 0, 'failed': 0}
        self.servers = []
        self.model_catalog = None          # Last model_catalog.sync() state
        self._catalog_lock = asyncio.Lock()
        self._catalog_attempt = 0.0
        self._catalog_error = None

    def child_env(self):
        proxy_http = 'http://127.0.0.1:%d' % self.http_port
        proxy_socks = 'socks5h://127.0.0.1:%d' % self.socks_port
        env = {
            'PATH': '/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin',
            'HOME': str(self.home),
            'CODEX_HOME': str(self.codex_dir),
            'TMPDIR': str(self.tmp),
            'HTTP_PROXY': proxy_http,
            'HTTPS_PROXY': proxy_http,
            'http_proxy': proxy_http,
            'https_proxy': proxy_http,
            'ALL_PROXY': proxy_socks,
            'all_proxy': proxy_socks,
            'NO_PROXY': '127.0.0.1,localhost',
            'no_proxy': '127.0.0.1,localhost',
            'NO_COLOR': '1',
            'TERM': 'xterm-256color',
            'TERM_PROGRAM': 'xterm-256color',
            'LANG': os.environ.get('LANG') or 'en_US.UTF-8',
            'LC_ALL': os.environ.get('LC_ALL') or 'en_US.UTF-8',
            'PYTHONUNBUFFERED': '1',
        }
        tz = str(os.environ.get('TZ') or '').strip()
        if tz:
            env['TZ'] = tz
        return env

    async def ensure_model_catalog(self, force=False):
        """Make sure the gateway model catalog is on disk, refreshing the official CLI's cached
        account catalog first when it is stale. True when a worker should be started with it."""
        async with self._catalog_lock:
            now = time.time()
            stamp = model_catalog.fetched_at(model_catalog.read_cache(self.codex_dir))
            stale = stamp is None or now - stamp > model_catalog.CACHE_TTL_SECONDS
            has_auth = (self.codex_dir / 'auth.json').is_file()
            if has_auth and (force or stale) and now - self._catalog_attempt >= model_catalog.RETRY_SECONDS:
                self._catalog_attempt = now
                self._catalog_error = None
                try:
                    await self._refresh_model_catalog()
                except Exception as err:
                    self._catalog_error = '%s: %s' % (type(err).__name__, str(err)[:160])
                    log('envd', 'model catalog refresh failed (%s); %s' % (self._catalog_error, 'keeping the previous catalog'
                        if model_catalog.catalog_path(self.codex_dir).is_file() else 'the official catalog stays in use'))
            self.model_catalog = model_catalog.sync(self.codex_dir)
            if self._catalog_error:
                self.model_catalog['error'] = self._catalog_error
            return self.model_catalog['models'] > 0

    async def _refresh_model_catalog(self):
        """Have a short-lived official app-server started without the catalog override fetch the
        account catalog: `model/list` refreshes the official cache whenever it is stale."""
        client = codex_rpc.CodexClient(
            codex_rpc.build_command(runtime.binary()),
            self.child_env(),
            self.work,
            client_info=codex_rpc.default_client_info((self.runtime_info or {}).get('version')),
        )
        try:
            await client.start(timeout=WORKER_START_TIMEOUT)
            await client.model_list(include_hidden=True, timeout=30)
        finally:
            await client.close()

    async def _warm_model_catalog(self):
        with contextlib.suppress(Exception):
            await self.ensure_model_catalog()

    def _find_session_owner(self, session_key):
        """Return the worker holding the freshest live thread for `session_key`."""
        if not session_key:
            return None
        candidates = [
            w for w in self.workers
            if not w.stale_auth and (w.usable or w.starting) and session_key in w.threads
        ]
        if not candidates:
            return None
        return max(candidates, key=lambda w: w.threads[session_key].last_used)

    def _has_protected_thread(self, worker, now_m):
        for t in worker.threads.values():
            if t.parked_calls or (now_m - t.last_used) <= self.active_thread_protect_seconds:
                return True
        return False

    def _worker_priority_key(self, worker, now_m):
        has_parked = 1 if any(t.parked_calls for t in worker.threads.values()) else 0
        active_cnt = sum(
            1 for t in worker.threads.values()
            if (now_m - t.last_used) <= self.active_thread_protect_seconds
        )
        return (worker.waiters, has_parked, active_cnt, len(worker.threads), worker.idle_since)

    async def _acquire_worker(self, session_key=None, timeout=120, prefer_dedicated=False):
        started = time.monotonic()
        deadline = started + max(5, timeout)
        wait_limit = max(0.0, float(getattr(self, 'session_wait_seconds', SESSION_WAIT_SECONDS)))
        owner_deadline = started + min(wait_limit, max(0.0, timeout))
        waited_on = None
        allow_cold_fallback = False
        try:
            while True:
                now_m = time.monotonic()
                # 1. Prefer the worker holding the freshest warm thread / parked tool call for this session.
                if session_key and not allow_cold_fallback:
                    owner = self._find_session_owner(session_key)
                    if owner is not None:
                        if not owner.busy and not owner.starting:
                            owner.busy = True
                            waited = now_m - started
                            if waited >= 0.5:
                                log('envd', 'session %s waited %.1fs for worker %d and reused warm thread' % (
                                    session_key, waited, owner.number))
                            return owner
                        if waited_on is not owner:
                            if waited_on is not None:
                                waited_on.waiters = max(0, waited_on.waiters - 1)
                            owner.waiters += 1
                            waited_on = owner
                        other_capacity = (
                            any(not w.busy and not w.starting for w in self.workers)
                            or len(self.workers) < self.max_workers
                        )
                        rem_total = deadline - now_m
                        if rem_total <= 0:
                            raise rpc.RpcError('busy', 'all codex workers in environment %s are busy' % self.name)
                        rem_owner = owner_deadline - now_m
                        if rem_owner > 0 or not other_capacity:
                            self.changed.clear()
                            wait_step = min(1.0, rem_owner if other_capacity else rem_total)
                            with contextlib.suppress(asyncio.TimeoutError):
                                await asyncio.wait_for(self.changed.wait(), max(0.01, wait_step))
                            continue
                        # Owner stayed busy past session_wait_seconds while another worker can serve.
                        log('envd', 'session %s waited %.1fs on busy worker %d; falling back to another worker' % (
                            session_key, wait_limit, owner.number))
                        waited_on.waiters = max(0, waited_on.waiters - 1)
                        waited_on = None
                        allow_cold_fallback = True
                    elif waited_on is not None:
                        waited_on.waiters = max(0, waited_on.waiters - 1)
                        waited_on = None

                idle_usable = [w for w in self.workers if not w.busy and not w.starting and w.usable]
                idle_any = [w for w in self.workers if not w.busy and not w.starting]
                for w in idle_any:
                    if not w.usable and w.threads:
                        w.threads.clear()
                        w.pending_evict.clear()

                # 2. Pick an uncontended idle usable worker without colliding with protected warm threads.
                unclaimed_usable = [
                    w for w in idle_usable
                    if w.waiters == 0 and (not prefer_dedicated or not self._has_protected_thread(w, now_m))
                ]
                if unclaimed_usable:
                    w = min(unclaimed_usable, key=lambda item: self._worker_priority_key(item, now_m))
                    w.busy = True
                    return w

                # 3. Reuse an uncontended stopped/empty worker slot before appending a new one.
                empty_stopped = [
                    w for w in idle_any
                    if not w.usable and w.waiters == 0 and not w.threads
                ]
                if empty_stopped:
                    w = min(empty_stopped, key=lambda item: item.idle_since)
                    w.busy = True
                    return w

                # 4. Scale out a dedicated worker up to max_workers so concurrent sessions do not collide.
                if len(self.workers) < self.max_workers:
                    self.next_number += 1
                    w = Worker(self.next_number, self)
                    w.busy = True
                    self.workers.append(w)
                    return w

                # 5. Pool is at max_workers: pick the least-contended idle worker (avoiding waiters/parked first).
                if idle_usable:
                    w = min(idle_usable, key=lambda item: self._worker_priority_key(item, now_m))
                    w.busy = True
                    return w
                if idle_any:
                    w = min(idle_any, key=lambda item: self._worker_priority_key(item, now_m))
                    w.busy = True
                    return w

                remaining = deadline - now_m
                if remaining <= 0:
                    raise rpc.RpcError('busy', 'all codex workers in environment %s are busy' % self.name)
                self.changed.clear()
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(self.changed.wait(), min(1.0, remaining))
        finally:
            if waited_on is not None:
                waited_on.waiters = max(0, waited_on.waiters - 1)

    def _release_worker(self, worker):
        worker.busy = False
        worker.idle_since = time.monotonic()
        self.changed.set()
        if worker.stale_auth:
            asyncio.create_task(worker.close())

    async def _evict_parked(self, worker, cached):
        """Decline any abandoned parked tool calls and interrupt the parked turn cleanly."""
        if not cached.parked_calls or not worker.usable:
            cached.parked_calls.clear()
            return
        for info in list(cached.parked_calls.values()):
            with contextlib.suppress(Exception):
                await worker.client.respond(info['req_id'], {
                    'contentItems': [{'type': 'inputText', 'text': 'Tool loop superseded by a new turn'}],
                    'success': False,
                })
        cached.parked_calls.clear()
        if cached.active_turn_id:
            with contextlib.suppress(Exception):
                await worker.client.turn_interrupt(cached.thread_id, cached.active_turn_id, timeout=5)
            cached.active_turn_id = None

    async def _prune_threads(self, worker):
        while worker.pending_evict:
            stale = worker.pending_evict.pop(0)
            await self._evict_parked(worker, stale)
        now_m = time.monotonic()
        expired = [k for k, t in worker.threads.items() if now_m - t.last_used > self.thread_idle_seconds]
        for k in expired:
            cached = worker.threads.pop(k, None)
            if cached:
                await self._evict_parked(worker, cached)
        while len(worker.threads) > MAX_CACHED_THREADS:
            oldest_key = min(worker.threads, key=lambda k: worker.threads[k].last_used)
            cached = worker.threads.pop(oldest_key, None)
            if cached:
                await self._evict_parked(worker, cached)

    async def _clear_duplicate_session_threads(self, owner_worker, session_key):
        """Enforce single-owner invariant so stale threads on other workers never hijack future turns."""
        if not session_key:
            return
        for other in list(self.workers):
            if other is owner_worker or session_key not in other.threads:
                continue
            stale = other.threads.pop(session_key, None)
            if stale is None:
                continue
            if stale.parked_calls:
                if not other.busy and not other.starting and other.usable:
                    other.busy = True
                    try:
                        await self._evict_parked(other, stale)
                    finally:
                        other.busy = False
                        self.changed.set()
                else:
                    other.pending_evict.append(stale)

    async def _reaper(self):
        while True:
            await asyncio.sleep(REAP_INTERVAL)
            now_m = time.monotonic()
            for w in list(self.workers):
                if w.busy or w.starting:
                    continue
                await self._prune_threads(w)
                if w.client is not None and not w.threads and (now_m - w.idle_since) > self.worker_idle_seconds:
                    await w.close()

    async def _run_turn(self, params, emit):
        run_id = str(params.get('run_id') or ('run_' + uuid.uuid4().hex[:12]))
        session_key = params.get('session_key')
        model = params.get('model') or None
        base_instructions, developer_instructions = resolve_thread_instructions(
            params.get('base_instructions'),
            params.get('developer_instructions'),
        )
        dynamic_tools = params.get('dynamic_tools') or []
        web_search_mode = params.get('web_search') or 'disabled'
        effort = params.get('effort') or None
        summary = params.get('summary') or None
        service_tier = params.get('service_tier') or None
        output_schema = params.get('output_schema')
        history_items = params.get('history_items') or []
        user_inputs = params.get('user_inputs') or []
        tool_outputs = params.get('tool_outputs') or []
        item_hashes = params.get('item_hashes') or []
        timeout = max(10, int(params.get('timeout') or 600))

        canon_tools = sorted(
            dynamic_tools,
            key=lambda t: (str(t.get('name') or ''), str(t.get('type') or '')) if isinstance(t, dict) else ('', ''),
        )
        # Keep structural thread config in cfg_hash; track developer_instructions separately so
        # minor per-turn updates (e.g. dynamic timestamps or appended reminders) can be injected
        # onto the live warm thread without busting prompt cache!
        cfg_hash = hashlib.sha256(json.dumps({
            'model': model,
            'base_instructions': base_instructions,
            'dynamic_tools': canon_tools,
            'web_search': web_search_mode,
        }, sort_keys=True, ensure_ascii=False).encode('utf-8')).hexdigest()
        eff_dev = developer_instructions or ''

        worker = await self._acquire_worker(
            session_key=session_key,
            timeout=min(120, timeout),
            prefer_dedicated=bool(session_key),
        )
        self.stats['runs'] += 1
        loop = asyncio.get_running_loop()
        turn = None
        try:
            client = await worker.ensure_started()
            await self._prune_threads(worker)
            cached = worker.threads.get(session_key) if session_key else None
            mode = 'cold'

            # Path A: Resume parked dynamic tool calls on the live turn!
            if (cached is not None and cached.parked_calls and cached.config_hash == cfg_hash and tool_outputs):
                by_id = {str(o.get('call_id')): o for o in tool_outputs if isinstance(o, dict) and o.get('call_id')}
                matched_ids = [cid for cid in cached.parked_calls if cid in by_id]
                if matched_ids and len(matched_ids) == len(cached.parked_calls):
                    mode = 'tool_resume'
                    turn = ActiveTurn(run_id, cached.thread_id, emit, loop, mode=mode, prev_usage=cached.last_usage)
                    turn.turn_id = cached.active_turn_id
                    turn.upstream_sent = True
                    worker.active_turn = turn
                    self.active_runs[run_id] = (worker, turn)
                    emit({'type': 'started', 'mode': mode, 'worker': worker.number,
                          'thread_id': cached.thread_id, 'model': model})
                    for cid in matched_ids:
                        pinfo = cached.parked_calls.pop(cid)
                        out_item = by_id[cid]
                        content_items = out_item.get('content_items') or [
                            {'type': 'inputText', 'text': str(out_item.get('text') or '')}
                        ]
                        await client.respond(pinfo['req_id'], {
                            'contentItems': content_items,
                            'success': bool(out_item.get('success', True)),
                        })
                    result = await asyncio.wait_for(turn.done, timeout)
                else:
                    await self._evict_parked(worker, cached)
                    worker.threads.pop(session_key, None)
                    cached = None

            # Path B: Warm stateful follow-up turn on an existing thread!
            if mode == 'cold' and cached is not None and not cached.parked_calls and cached.config_hash == cfg_hash:
                prev_len = len(cached.committed_hashes)
                dev_changed = (eff_dev != cached.developer_instructions)
                dev_injectable = (
                    not dev_changed
                    or (eff_dev and cached.developer_instructions and eff_dev.startswith(cached.developer_instructions))
                    or (eff_dev and len(eff_dev) <= 4096)
                )
                if (prev_len > 0 and len(item_hashes) > prev_len
                        and item_hashes[:prev_len] == cached.committed_hashes
                        and user_inputs and dev_injectable and not params.get('force_cold')):
                    # Collect any incremental developer updates or mid-conversation developer items
                    # (e.g. <system-reminder>) that appeared after the last committed prefix.
                    warm_inject = []
                    if dev_changed and eff_dev:
                        if cached.developer_instructions and eff_dev.startswith(cached.developer_instructions):
                            delta_dev = eff_dev[len(cached.developer_instructions):].strip()
                        else:
                            delta_dev = eff_dev
                        if delta_dev:
                            warm_inject.append({
                                'type': 'message',
                                'role': 'developer',
                                'content': [{'type': 'input_text', 'text': delta_dev}],
                            })
                    for it in history_items[prev_len:]:
                        if isinstance(it, dict) and it.get('type') == 'message' and it.get('role') == 'developer':
                            warm_inject.append(it)
                    inject_ok = True
                    if warm_inject:
                        try:
                            await client.thread_inject_items(cached.thread_id, warm_inject, timeout=30)
                        except codex_rpc.CodexRpcError as err:
                            log('envd', 'warm thread/inject_items failed (%s), falling back to cold thread' % err.message[:120])
                            inject_ok = False
                    if inject_ok:
                        if dev_changed:
                            cached.developer_instructions = eff_dev
                        mode = 'warm_followup'
                        turn = ActiveTurn(run_id, cached.thread_id, emit, loop, mode=mode)
                        worker.active_turn = turn
                        self.active_runs[run_id] = (worker, turn)
                        emit({'type': 'started', 'mode': mode, 'worker': worker.number,
                              'thread_id': cached.thread_id, 'model': model})
                        turn_params = {
                            'threadId': cached.thread_id,
                            'input': user_inputs,
                            'approvalPolicy': 'never',
                        }
                        if model:
                            turn_params['model'] = model
                        if effort:
                            turn_params['effort'] = effort
                        if summary:
                            turn_params['summary'] = summary
                        if service_tier:
                            turn_params['serviceTier'] = service_tier
                        if output_schema is not None:
                            turn_params['outputSchema'] = output_schema
                        started = await client.turn_start(turn_params, timeout=30)
                        if isinstance(started, dict) and isinstance(started.get('turn'), dict):
                            turn.turn_id = started['turn'].get('id')
                        turn.upstream_sent = True
                        result = await asyncio.wait_for(turn.done, timeout)

            # Path C: Cold ephemeral thread (with thread/inject_items + transcript fallback for prior history).
            if mode == 'cold':
                if cached is not None:
                    await self._evict_parked(worker, cached)
                    worker.threads.pop(session_key, None)
                t_params = {
                    'cwd': str(self.work),
                    'ephemeral': True,
                    'sandbox': 'read-only',
                    'approvalPolicy': 'never',
                    'experimentalRawEvents': True,
                    'config': _build_thread_config(web_search_mode),
                }
                if model:
                    t_params['model'] = model
                if base_instructions:
                    t_params['baseInstructions'] = base_instructions
                if developer_instructions:
                    t_params['developerInstructions'] = developer_instructions
                if dynamic_tools:
                    t_params['dynamicTools'] = dynamic_tools
                if service_tier:
                    t_params['serviceTier'] = service_tier

                started_thread = await client.thread_start(t_params, timeout=30)
                thread_obj = started_thread.get('thread') if isinstance(started_thread, dict) else {}
                thread_id = str((thread_obj or {}).get('id') or '')
                if not thread_id:
                    raise rpc.RpcError('codex_protocol_error', 'thread/start returned no thread id')

                if history_items:
                    try:
                        await client.thread_inject_items(thread_id, history_items, timeout=30)
                    except codex_rpc.CodexRpcError as err:
                        log('envd', 'thread/inject_items fallback (%s): embedding history in developerInstructions' % err.message[:120])
                        fallback_dev = ((developer_instructions + '\n\n') if developer_instructions else '') + _transcript_fallback(history_items)
                        t_params['developerInstructions'] = fallback_dev
                        started_thread = await client.thread_start(t_params, timeout=30)
                        thread_id = str(((started_thread or {}).get('thread') or {}).get('id') or '')
                        if not thread_id:
                            raise rpc.RpcError('codex_protocol_error', 'thread/start fallback returned no thread id')

                cached = CachedThread(thread_id, cfg_hash, developer_instructions=eff_dev)
                turn = ActiveTurn(run_id, thread_id, emit, loop)
                worker.active_turn = turn
                self.active_runs[run_id] = (worker, turn)
                emit({'type': 'started', 'mode': mode, 'worker': worker.number,
                      'thread_id': thread_id, 'model': model})

                final_inputs = user_inputs or [{'type': 'text', 'text': 'Continue.'}]
                turn_params = {
                    'threadId': thread_id,
                    'input': final_inputs,
                    'approvalPolicy': 'never',
                }
                if model:
                    turn_params['model'] = model
                if effort:
                    turn_params['effort'] = effort
                if summary:
                    turn_params['summary'] = summary
                if service_tier:
                    turn_params['serviceTier'] = service_tier
                if output_schema is not None:
                    turn_params['outputSchema'] = output_schema

                started = await client.turn_start(turn_params, timeout=30)
                if isinstance(started, dict) and isinstance(started.get('turn'), dict):
                    turn.turn_id = started['turn'].get('id')
                turn.upstream_sent = True
                result = await asyncio.wait_for(turn.done, timeout)

            # Update cached thread state on success / parked tool call
            if session_key and cached is not None:
                cached.last_used = time.monotonic()
                if isinstance(result.get('usage'), dict):
                    cached.last_usage = dict(result['usage'])
                if result.get('stop_reason') == 'tool_use':
                    cached.parked_calls = dict(result.get('parked') or {})
                    cached.active_turn_id = result.get('turn_id') or turn.turn_id
                    cached.committed_hashes = list(item_hashes)
                    worker.threads[session_key] = cached
                    await self._clear_duplicate_session_threads(worker, session_key)
                elif result.get('stop_reason') == 'end_turn':
                    cached.parked_calls.clear()
                    cached.active_turn_id = None
                    cached.committed_hashes = list(item_hashes)
                    worker.threads[session_key] = cached
                    await self._clear_duplicate_session_threads(worker, session_key)
                else:
                    worker.threads.pop(session_key, None)

            if self.last_rate_limits is not None:
                result['rate_limits'] = self.last_rate_limits
            result['thread_id'] = turn.thread_id
            result['mode'] = mode
            return result
        except asyncio.TimeoutError:
            self.stats['failed'] += 1
            if turn is not None and turn.turn_id and worker.usable:
                with contextlib.suppress(Exception):
                    await worker.client.turn_interrupt(turn.thread_id, turn.turn_id, timeout=5)
            raise rpc.RpcError('timeout', 'codex turn timed out after %ds' % timeout) from None
        except asyncio.CancelledError:
            if turn is not None and turn.turn_id and worker.usable:
                with contextlib.suppress(Exception):
                    await worker.client.turn_interrupt(turn.thread_id, turn.turn_id, timeout=5)
            raise
        except codex_rpc.CodexRpcError as err:
            self.stats['failed'] += 1
            raise rpc.RpcError('codex_rpc_error', err.message) from None
        finally:
            self.active_runs.pop(run_id, None)
            if worker.active_turn is turn:
                worker.active_turn = None
            self._release_worker(worker)

    async def _cancel_run(self, run_id):
        pair = self.active_runs.get(run_id)
        if not pair:
            return {'cancelled': False}
        worker, turn = pair
        if turn.turn_id and worker.usable:
            with contextlib.suppress(Exception):
                await worker.client.turn_interrupt(turn.thread_id, turn.turn_id, timeout=5)
        turn.finish({
            'stop_reason': 'cancelled',
            'turn_id': turn.turn_id,
            'usage': turn.usage,
            'text': ''.join(turn.text_parts),
            'reasoning': ''.join(turn.reasoning_parts),
            'reasoning_summary': ''.join(turn.reasoning_summary_parts),
            'upstream_sent': turn.upstream_sent,
        })
        return {'cancelled': True}

    async def _quick_rpc(self, fn, timeout=45):
        worker = await self._acquire_worker(timeout=min(30, timeout))
        try:
            client = await worker.ensure_started()
            return await fn(client)
        except codex_rpc.CodexRpcError as err:
            raise rpc.RpcError('codex_rpc_error', err.message) from None
        finally:
            self._release_worker(worker)

    async def _do_login(self, params, emit):
        method = str(params.get('method') or 'device').strip().lower()
        worker = await self._acquire_worker(timeout=30)
        loop = asyncio.get_running_loop()
        login_id = None
        try:
            client = await worker.ensure_started()
            worker.login_waiter = loop.create_future()
            if method == 'browser':
                res = await client.account_login_start({'type': 'chatgpt'}, timeout=30)
                login_id = res.get('loginId')
                emit({'type': 'browser_url', 'url': res.get('authUrl'), 'login_id': login_id})
            else:
                res = await client.account_login_start({'type': 'chatgptDeviceCode'}, timeout=30)
                login_id = res.get('loginId')
                emit({'type': 'device_code', 'verification_url': res.get('verificationUrl'),
                      'user_code': res.get('userCode'), 'login_id': login_id})
            completed = await asyncio.wait_for(worker.login_waiter, LOGIN_TIMEOUT)
            acct = await client.account_read(refresh_token=False, timeout=20)
            # The account catalog exists only once signed in: fetch it now, and let this worker be
            # respawned with the catalog override at its next use.
            self._catalog_attempt = 0.0
            if await self.ensure_model_catalog(force=True):
                worker.stale_auth = True
            return {'login': completed, 'account': acct}
        except asyncio.TimeoutError:
            if login_id and worker.usable:
                with contextlib.suppress(Exception):
                    await worker.client.account_login_cancel(login_id, timeout=10)
            raise rpc.RpcError('login_timeout', 'ChatGPT login timed out') from None
        except codex_rpc.CodexRpcError as err:
            raise rpc.RpcError('login_failed', err.message) from None
        finally:
            worker.login_waiter = None
            self._release_worker(worker)

    async def _probe(self):
        env = self.child_env()
        https_code = (
            "import http.client\n"
            "c = http.client.HTTPSConnection('127.0.0.1', %d, timeout=25)\n"
            "c.set_tunnel('chatgpt.com', 443)\n"
            "c.request('HEAD', '/', headers={'User-Agent': 'curl/8.5.0'})\n"
            "r = c.getresponse()\n"
            "print(r.status)\n" % self.http_port
        )
        exit_code = (
            "import http.client, re\n"
            "c = http.client.HTTPSConnection('127.0.0.1', %d, timeout=25)\n"
            "c.set_tunnel('www.cloudflare.com', 443)\n"
            "c.request('GET', '/cdn-cgi/trace')\n"
            "m = re.search(r'^ip=(\\S+)$', c.getresponse().read().decode('ascii', 'replace'), re.M)\n"
            "print(m.group(1) if m else '')\n" % self.http_port
        )
        loop = asyncio.get_running_loop()

        def run_py(script):
            try:
                p = subprocess.run([PYTHON, '-I', '-c', script], env=env, capture_output=True, text=True, timeout=30)
                return p.returncode, (p.stdout or '').strip(), (p.stderr or '').strip()
            except Exception as err:
                return 1, '', str(err)

        rc1, out1, err1 = await loop.run_in_executor(None, run_py, https_code)
        rc2, out2, err2 = await loop.run_in_executor(None, run_py, exit_code)
        direct_blocked = False
        try:
            s = socket.create_connection(('1.1.1.1', 443), timeout=3)
            s.close()
        except OSError:
            direct_blocked = True
        return {
            'name': self.name,
            'hostname': socket.gethostname(),
            'uid': os.getuid(),
            'direct_blocked': direct_blocked,
            'https': ('ok (%s)' % out1) if rc1 == 0 and out1 else ('error: %s' % (err1 or out1)[:180]),
            'exit_ip': out2 if rc2 == 0 and out2 else None,
            'exit_error': None if (rc2 == 0 and out2) else (err2 or 'unreachable')[:180],
        }

    def _read_auth_tokens(self):
        """Read access_token and account_id from this environment's private `$CODEX_HOME/auth.json`.
        Tokens stay strictly inside `envd` and are never logged or returned over RPC."""
        path = self.codex_dir / 'auth.json'
        try:
            doc = json.loads(path.read_text(encoding='utf-8'))
        except (OSError, ValueError):
            return '', '', False
        tokens = doc.get('tokens') if isinstance(doc, dict) else None
        if not isinstance(tokens, dict):
            return '', '', False
        access = str(tokens.get('access_token') or '').strip()
        refresh = bool(str(tokens.get('refresh_token') or '').strip())
        account_id = str(tokens.get('account_id') or '').strip()
        if not account_id:
            for tok in (access, tokens.get('id_token')):
                account_id = _decode_jwt_account_id(tok)
                if account_id:
                    break
        return access, account_id, refresh

    def _search_http_sync(self, payload, req_headers, access, account_id, timeout):
        ver = _codex_cli_version(self.runtime_info)
        headers = {
            'Authorization': 'Bearer ' + access,
            'Content-Type': 'application/json',
            'Accept': 'application/json',
            'Accept-Encoding': 'identity',
            'originator': codex_rpc.DEFAULT_CLIENT_NAME,
            'User-Agent': '%s/%s (%s) xterm-256color (%s; %s)' % (
                codex_rpc.DEFAULT_CLIENT_NAME, ver, _os_user_agent_token(), codex_rpc.DEFAULT_CLIENT_NAME, ver),
            'version': ver,
        }
        if account_id:
            headers['chatgpt-account-id'] = account_id
        if isinstance(req_headers, dict):
            for k, v in req_headers.items():
                lk = str(k or '').strip().lower()
                if lk in _SEARCH_FWD_REQ_HEADERS and v is not None:
                    sv = str(v).strip()
                    if sv and '\r' not in sv and '\n' not in sv:
                        headers[lk] = sv
        body_bytes = json.dumps(payload, separators=(',', ':'), ensure_ascii=False).encode('utf-8')
        override = str(os.environ.get('CGW_SEARCH_UPSTREAM_URL') or '').strip() if self.test_mode else ''
        conn = None
        sent = False
        try:
            if override:
                parsed = urlsplit(override)
                host = parsed.hostname or '127.0.0.1'
                port = parsed.port or (443 if parsed.scheme == 'https' else 80)
                path = (parsed.path or CODEX_SEARCH_PATH) + (('?' + parsed.query) if parsed.query else '')
                if parsed.scheme == 'https':
                    conn = http.client.HTTPSConnection(host, port, timeout=timeout, context=ssl.create_default_context())
                else:
                    conn = http.client.HTTPConnection(host, port, timeout=timeout)
            else:
                path = CODEX_SEARCH_PATH
                conn = http.client.HTTPSConnection(
                    '127.0.0.1', self.http_port, timeout=timeout, context=ssl.create_default_context())
                conn.set_tunnel(CODEX_SEARCH_HOST, CODEX_SEARCH_PORT)
            conn.request('POST', path, body=body_bytes, headers=headers)
            sent = True
            resp = conn.getresponse()
            raw = resp.read(MAX_SEARCH_RESPONSE_BYTES + 1)
            if len(raw) > MAX_SEARCH_RESPONSE_BYTES:
                return {
                    'status': 502,
                    'body': {'error': {'type': 'api_error', 'code': 'upstream_response_too_large',
                                       'message': 'codex search response exceeded size limit'}},
                    'headers': {},
                    'upstream_sent': True,
                    'reauth_required': False,
                }
            fwd_hdrs = {}
            for k, v in resp.getheaders():
                lk = k.lower()
                if lk in _SEARCH_FWD_RESP_HEADERS:
                    fwd_hdrs[lk] = v
            raw_text = raw.decode('utf-8', 'replace')
            try:
                parsed_body = json.loads(raw_text) if raw_text.strip() else {}
            except ValueError:
                parsed_body = {'error': {'type': 'api_error', 'code': 'upstream_invalid_body',
                                         'message': raw_text.strip()[:300] or ('upstream HTTP %d' % resp.status)}}
            return {
                'status': int(resp.status),
                'body': parsed_body,
                'headers': fwd_hdrs,
                'upstream_sent': True,
                'reauth_required': False,
            }
        except (TimeoutError, socket.timeout):
            return {
                'status': 504,
                'body': {'error': {'type': 'api_error', 'code': 'worker_timeout',
                                   'message': 'codex search upstream timed out'}},
                'headers': {},
                'upstream_sent': sent,
                'reauth_required': False,
            }
        except (OSError, http.client.HTTPException) as err:
            return {
                'status': 502,
                'body': {'error': {'type': 'api_error', 'code': 'upstream_transport',
                                   'message': 'codex search transport error: %s' % str(err)[:200]}},
                'headers': {},
                'upstream_sent': sent,
                'reauth_required': False,
            }
        finally:
            if conn is not None:
                with contextlib.suppress(Exception):
                    conn.close()

    async def _do_search(self, params):
        payload = params.get('body')
        if not isinstance(payload, dict):
            return {
                'status': 400,
                'body': {'error': {'type': 'invalid_request_error', 'code': 'invalid_request',
                                   'message': 'search body must be a JSON object'}},
                'headers': {},
                'upstream_sent': False,
                'reauth_required': False,
            }
        req_headers = params.get('headers') or {}
        timeout = max(5, min(90, int(params.get('timeout') or CODEX_SEARCH_TIMEOUT)))
        loop = asyncio.get_running_loop()
        refreshed = False

        access, account_id, has_refresh = self._read_auth_tokens()
        if not access and has_refresh:
            try:
                await self._quick_rpc(lambda c: c.account_read(refresh_token=True, timeout=25))
                refreshed = True
                access, account_id, _ = self._read_auth_tokens()
            except Exception:
                pass
        if not access:
            return {
                'status': 401,
                'body': {'error': {'type': 'authentication_error', 'code': 'reauth_required',
                                   'message': 'no ChatGPT access token available in environment'}},
                'headers': {},
                'upstream_sent': False,
                'reauth_required': True,
            }

        result = await loop.run_in_executor(
            None, self._search_http_sync, payload, req_headers, access, account_id, timeout)
        if result['status'] == 401:
            body_text = json.dumps(result.get('body') or '', ensure_ascii=False)
            if _REVOKED_RE.search(body_text):
                result['reauth_required'] = True
            elif not refreshed:
                try:
                    await self._quick_rpc(lambda c: c.account_read(refresh_token=True, timeout=25))
                    new_access, new_account_id, _ = self._read_auth_tokens()
                    if new_access and new_access != access:
                        refreshed = True
                        result = await loop.run_in_executor(
                            None, self._search_http_sync, payload, req_headers, new_access, new_account_id, timeout)
                except Exception:
                    pass
                if result['status'] == 401:
                    result['reauth_required'] = True
            else:
                result['reauth_required'] = True
        if refreshed:
            result['refreshed'] = True
        return result

    async def dispatch(self, _connection, request, emit):
        op = request.get('op')
        params = request.get('params') or {}
        if op == 'ping':
            return {'ok': True, 'name': self.name, 'hostname': self.hostname,
                    'pid': os.getpid(), 'uptime': int(time.time() - self.started)}
        if op == 'status':
            os_rel = _read_os_release()
            out = {
                'name': self.name,
                'hostname': self.hostname,
                'container': os.environ.get('CGW_CONTAINER') == '1',
                'os_release': ('%s %s' % (os_rel.get('ID', ''), os_rel.get('VERSION_ID', ''))).strip() or None,
                'workspace': str(self.work),
                'timezone': os.environ.get('TZ') or 'Etc/UTC',
                'pid': os.getpid(),
                'uptime': int(time.time() - self.started),
                'runtime': self.runtime_info,
                'max_workers': self.max_workers,
                'active_runs': len(self.active_runs),
                'workers': [w.describe() for w in self.workers],
                'stats': dict(self.stats),
                'auth_file': (self.codex_dir / 'auth.json').is_file(),
                'model_catalog': dict(self.model_catalog or {'models': 0, 'source': 'none'}),
            }
            if params.get('auth'):
                out['account'] = await self._quick_rpc(lambda c: c.account_read(refresh_token=False, timeout=25))
            return out
        if op == 'probe':
            return await self._probe()
        if op == 'search':
            return await self._do_search(params)
        if op == 'account_read':
            return await self._quick_rpc(
                lambda c: c.account_read(refresh_token=bool(params.get('refresh_token', False)), timeout=30))
        if op == 'rate_limits':
            res = await self._quick_rpc(lambda c: c.rate_limits_read(timeout=30))
            if isinstance(res, dict) and res.get('rateLimits'):
                self.last_rate_limits = res['rateLimits']
            return res
        if op == 'consume_credit':
            key = str(params.get('idempotency_key') or uuid.uuid4())
            return await self._quick_rpc(
                lambda c: c.consume_reset_credit(key, credit_id=params.get('credit_id'), timeout=30))
        if op == 'models':
            return await self._quick_rpc(
                lambda c: c.model_list(include_hidden=bool(params.get('include_hidden', True)), timeout=30))
        if op == 'reload_auth':
            for w in list(self.workers):
                w.stale_auth = True
                if not w.busy and not w.starting:
                    await w.close()
            return {'reloaded': True}
        if op == 'login':
            return await self._do_login(params, emit)
        if op == 'run':
            return await self._run_turn(params, emit)
        if op == 'cancel':
            return await self._cancel_run(str(params.get('run_id') or ''))
        raise rpc.RpcError('unknown_op', 'unsupported op: %r' % op)

    async def serve(self):
        if not self.test_mode:
            self.hostname = _take_private_hostname()
            _require_managed_requirements()
        self.runtime_info = runtime.verify()
        self.home.mkdir(parents=True, exist_ok=True)
        self.codex_dir.mkdir(parents=True, exist_ok=True)
        self.tmp.mkdir(parents=True, exist_ok=True)
        self.work.mkdir(parents=True, exist_ok=True)
        self.sock_path.parent.mkdir(parents=True, exist_ok=True)

        self.servers = await relay.serve(self.name, egress_path=self.egress_path,
                                         http_port=self.http_port, socks_port=self.socks_port)
        if self.test_mode:
            allowed = {os.getuid()}
            group_gid = None
        else:
            gw_uid = int(os.environ['CGW_GATEWAY_UID']) if os.environ.get('CGW_GATEWAY_UID') else uid_of(GW_USER)
            group_gid = int(os.environ['CGW_GATEWAY_GID']) if os.environ.get('CGW_GATEWAY_GID') else gid_of(GW_GROUP)
            allowed = {0, gw_uid}
        rpc_server = rpc.Server(self.sock_path, self.dispatch, allowed, gid=group_gid, mode=0o660)
        await rpc_server.start()
        log('envd', 'environment %s ready on %s (hostname=%s, codex=%s)' % (
            self.name, self.sock_path, self.hostname, self.runtime_info.get('version')))
        if (self.codex_dir / 'auth.json').is_file():
            asyncio.create_task(self._warm_model_catalog())
        reaper = asyncio.create_task(self._reaper())
        try:
            await asyncio.Future()
        finally:
            reaper.cancel()
            for w in list(self.workers):
                await w.close()


def main(name):
    check_name(name)
    asyncio.run(Daemon(name).serve())
