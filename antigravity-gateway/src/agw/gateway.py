"""The front gateway: model APIs on loopback, answered by the pooled environments.

It runs under its own account. It can reach the environments' control sockets and nothing else: it
cannot leave the host, and it cannot read any environment's profile or proxy binding. Per request it
picks an environment, renders the conversation into one prompt, has the environment's CLI answer it,
and turns the reply back into the caller's protocol."""
import asyncio
import hashlib
import hmac
import json
import os
import queue
import re
import socket
import threading
import time
from concurrent import futures
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

from . import VERSION, acp, mcp_bridge, protocols, rpc, vmhost
from .api import ApiError, Reply, new_id
from .common import ETC, GATEWAY_PORT, env_sock, load_registry, log
from .emulate import (ReplyParser, assistant_message, config_fingerprint, describe_parse_failure,
                      message_fingerprint, native_tool_retry_reminder, render, render_delta,
                      tool_arg_keys, unparsed_tool_retry_reminder)

CONFIG = os.environ.get('AGW_GATEWAY_CONFIG') or str(ETC / 'gateway.json')
# The official CLI (1.5.28) silently truncates any single `session/prompt` user input past 191,588 bytes.
# Measured on 2026-12-10: a prompt of 199,051 bytes lost 7,463, one of 193,016 lost 1,428.
# `_meta.antigravity.systemPrompt.append` has no such 191 KB cap (tested untruncated past 1.49 MB), and
# reusing an open ACP session keeps per-turn prompts to only the newly appended messages.
PROMPT_LIMIT = 191588
CONTEXT_LIMIT = 4 * 1024 * 1024
SESSION_TTL = 24 * 3600
MAX_GW_SESSIONS = 128
MAX_SKEY_BRANCHES = 8
DEFAULT_OPUS_REASONING_RULE = (
    "Think in English. Reply in the same language as the user's latest message "
    "unless a specific language or output format is explicitly requested."
)
DEFAULTS = {'listen': '127.0.0.1:%d' % GATEWAY_PORT, 'strategy': 'sticky', 'queue_seconds': 300, 'request_seconds': 900,
            'cooldown_seconds': 300, 'offline_seconds': 120, 'failure_limit': 3, 'sticky_wait': 60, 'busy_seconds': 20,
            'probe_seconds': 0, 'max_body': 64 * 1024 * 1024, 'prompt_limit': PROMPT_LIMIT,
            'context_limit': CONTEXT_LIMIT, 'session_reuse': True, 'session_ttl': SESSION_TTL,
            'max_skey_branches': MAX_SKEY_BRANCHES, 'disable_built_in_tools': True, 'mcp_tool_bridge': True,
            'opus_append_instruction': DEFAULT_OPUS_REASONING_RULE}
EFFORTS = {
    'minimal': 'minimal', 'min': 'minimal', 'none': 'minimal', 'off': 'minimal',
    'low': 'low',
    'medium': 'medium', 'med': 'medium',
    'high': 'high',
    'xhigh': 'xhigh', 'extra_high': 'xhigh', 'extra-high': 'xhigh', 'max': 'xhigh', 'ultra': 'xhigh',
}
THOUGHT_ORDER = ['minimal', 'low', 'medium', 'high', 'xhigh']
COMBINED = re.compile(r'^(?P<base>.+)-(?P<effort>minimal|low|medium|high|xhigh)$')
REFUSALS = {'bad-request': (400, 'invalid_request_error'), 'bad-model': (404, 'model_not_found')}
# Failures that are the request's own fault: the environment is not blamed, and no other one is tried.
REQUEST_FAULT = ('agent_tool_use', 'agent_executor_error', 'context_too_long', 'model_not_found', 'invalid_request_error')
QUOTA = re.compile(r'quota|rate.?limit|resource[ _-]?exhaust|too many requests|\b429\b|exhausted|out of credits|try again in', re.I)
AUTH = re.compile(r'authenticat|sign[ -]?in|\blog[ -]?in\b|unauthori[sz]ed|credential|verification|permission denied|forbidden', re.I)
# Official `agy 1.5.31` does not raise an ACP JSON-RPC error when its OAuth refresh token is
# revoked (`invalid_grant`) and the cached access token expires, or when the internal agent
# executor fails trajectory serialization (e.g. `no messages fit within the context token budget`):
# instead it finishes `session/prompt` with `stopReason: "end_turn"` and a short synthetic text
# chunk such as `⚠ Authentication expired. Please log back in.` or `⚠ agent executor error: ...`.
# Catch these before flushing text so neither the caller nor vm2api sees a bogus HTTP 200 or keeps
# a poisoned session cached.
AUTH_EXPIRED_REPLY = re.compile(
    r'^\s*(?:⚠\s*)?(?:authentication\s+expired\.?\s*please\s+log\s+back\s+in\.?'
    r'|please\s+sign\s+in\s+to\s+(?:continue|view\s+account|use\s+antigravity)\b[^\n]{0,120})$',
    re.I,
)
_AUTH_EXPIRED_PREFIXES = (
    'authentication expired. please log back in.',
    'please sign in to ',
)
EXECUTOR_ERROR_REPLY = re.compile(r'^\s*⚠\s*agent\s+executor\s+error:\s*(.+?)\s*$', re.I)
_EXECUTOR_ERROR_PREFIX = 'agent executor error:'
# Official `agy 1.6.x` also turns account/model quota exhaustion into a fake HTTP 200 text reply
# such as `⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 39m27s.`
# instead of raising an ACP JSON-RPC error. Intercept single-line `⚠` quota banners before flushing
# so vm2api records HTTP 429 `gemini_quota_exhausted`, applies scoped cooldown, and fails over.
QUOTA_EXHAUSTED_REPLY = re.compile(
    r'^\s*⚠\ufe0f?\s*(?:'
    r'(?:individual\s+|model\s+|account\s+|weekly\s+|daily\s+)?quota\s+(?:reached|exceeded|exhausted)\b'
    r'|you\s+have\s+(?:reached|exhausted)\s+your\s+(?:quota|capacity|usage\s+limit)\b'
    r'|(?:usage|rate)\s+limit\s+reached\b'
    r')[^\n\r]{0,360}$',
    re.I,
)
_QUOTA_EXHAUSTED_PREFIXES = (
    'individual quota reached',
    'individual quota exceeded',
    'individual quota exhausted',
    'model quota reached',
    'model quota exceeded',
    'model quota exhausted',
    'account quota reached',
    'account quota exceeded',
    'account quota exhausted',
    'weekly quota reached',
    'weekly quota exceeded',
    'weekly quota exhausted',
    'daily quota reached',
    'daily quota exceeded',
    'daily quota exhausted',
    'quota reached',
    'quota exceeded',
    'quota exhausted',
    'you have reached your quota',
    'you have reached your capacity',
    'you have reached your usage limit',
    'you have exhausted your quota',
    'you have exhausted your capacity',
    'you have exhausted your usage limit',
    'usage limit reached',
    'rate limit reached',
)
_MAX_SYNTH_LINE = 420
LIMIT = re.compile(
    r'prompt is too (?:long|large)|exceeds|too many tokens'
    r'|context (?:length|window|token\s+budget)|no\s+messages\s+fit\s+within\s+the\s+context',
    re.I,
)
LOOPBACK = ('127.0.0.1', '::1', 'localhost')
GEMINI_MODES = {'generateContent': 'chat', 'streamGenerateContent': 'stream', 'countTokens': 'count'}
FAILOVER = ('environment_needs_login', 'quota_exhausted', 'environment_failed', 'environment_unreachable')   # the environment's fault, not the request's
# How the official agent (1.5.31) reports a tool call: `tool_call` with `toolCallId`, `title` (`Run <tool>`),
# `kind` (`other` for a tool it does not have), `name`, `args`/`rawInput` and `status` — the first notice
# already says `in_progress`, also for a tool it does not have — and then how it says it has no such tool:
# `invalid tool call: unknown tool: "exec_command" — check spelling`.
NATIVE_TITLE = re.compile(r'^Run\s+(\S+)\s*$')
UNKNOWN_TOOL = re.compile(r'unknown tool|invalid tool call|no such tool|unrecogni[sz]ed tool|tool (?:\S+ )?(?:is )?not (?:defined|registered|supported|available)', re.I)
NATIVE_WAIT = 3.0     # seconds a call to a caller's tool may go without a verdict before it is taken as things stand
# Official agy 1.5.31 still injects `manage_task` into the model's function schema even under
# `--agent gateway --include-default-customizations=false` with `tools: []` and `disallowedTools`.
# When invoked before any visible answer text/tool call is streamed, cancel and retry once on a
# fresh session with an explicit corrective reminder.
LEAKED_BUILTIN_TOOLS = frozenset({'manage_task', 'list_resources', 'read_resource'})


class NativeCall(Exception):
    """The model asked for one of the caller's tools as a function call of the agent's own. The agent has
    no such tool, said so and ran nothing; what the model wanted is that tool call, which is what the
    caller gets. `arguments` is a dict for a function tool and a string for a custom one."""

    def __init__(self, name, arguments, call_id=''):
        super().__init__(name)
        self.name, self.arguments, self.call_id = name, arguments, call_id


class LeakedToolRetry(Exception):
    """The model invoked a leaked runtime built-in tool (such as `manage_task`) before any visible
    answer text or tool call was streamed; cancel the turn and retry once in a fresh session."""

    def __init__(self, tool_name, problem):
        super().__init__(tool_name)
        self.tool_name, self.problem = tool_name, problem


class UnparsedToolRetry(Exception):
    """The model emitted a malformed <tool_calls> block that remained unparseable after repair,
    before any visible answer text or tool call was streamed; retry once in a fresh session."""

    def __init__(self, reason, session_id=None):
        super().__init__(reason)
        self.reason = reason
        self.session_id = session_id


def native_tool_name(update, entry=None):
    """Identify the tool name from a native ACP `tool_call` / `tool_call_update` payload."""
    update = update or {}
    entry = entry or {}
    name = str(update.get('name') or entry.get('name') or '').strip()
    if name:
        return name
    title = str(update.get('title') or entry.get('title') or '')
    found = NATIVE_TITLE.match(title)
    return found.group(1) if found else ''


def synthetic_reply_state(buf):
    """Classify a leading un-flushed assistant buffer from the official CLI:
      'auth_expired'     — synthetic auth-expired reply;
      'quota_exhausted'  — synthetic single-line `⚠ ... quota reached` banner;
      'context_too_long' — synthetic `⚠ agent executor error:` reporting context budget exhaustion;
      'executor_error'   — other synthetic single-line `⚠ agent executor error:` banner;
      'maybe'            — still short enough to become one of the above on the next chunk;
      'normal'           — ordinary model output, flush immediately."""
    stripped = buf.strip()
    if not stripped:
        return 'maybe'
    if '\n' in stripped or '\r' in stripped or len(stripped) > _MAX_SYNTH_LINE:
        return 'normal'
    if AUTH_EXPIRED_REPLY.match(stripped):
        return 'auth_expired'
    if QUOTA_EXHAUSTED_REPLY.match(stripped):
        return 'quota_exhausted'
    matched = EXECUTOR_ERROR_REPLY.match(stripped)
    if matched:
        return 'context_too_long' if LIMIT.search(matched.group(1)) else 'executor_error'
    lower = stripped.lower()
    if lower in ('⚠', '⚠️'):
        return 'maybe'
    has_warn = lower.startswith('⚠')
    cleaned = lower.lstrip('⚠\ufe0f').lstrip()
    if not cleaned:
        return 'maybe'
    if len(stripped) <= 96 and any(prefix.startswith(cleaned) or cleaned.startswith(prefix)
                                   for prefix in _AUTH_EXPIRED_PREFIXES):
        return 'maybe'
    if has_warn and (_EXECUTOR_ERROR_PREFIX.startswith(cleaned) or cleaned.startswith(_EXECUTOR_ERROR_PREFIX)):
        return 'maybe'
    if has_warn and any(prefix.startswith(cleaned) for prefix in _QUOTA_EXHAUSTED_PREFIXES):
        return 'maybe'
    return 'normal'


def auth_expired_reply_state(buf):
    """Backwards-compatible classifier for synthetic auth-expired replies only."""
    state = synthetic_reply_state(buf)
    if state == 'auth_expired':
        return 'expired'
    if state == 'maybe':
        stripped = buf.strip()
        lower = stripped.lower()
        if not stripped or lower == '⚠':
            return 'maybe'
        cleaned = lower.lstrip('⚠').lstrip()
        if not cleaned:
            return 'maybe'
        if len(stripped) <= 96 and any(prefix.startswith(cleaned) or cleaned.startswith(prefix)
                                       for prefix in _AUTH_EXPIRED_PREFIXES):
            return 'maybe'
    return 'normal'


def said_text(value):
    """Every text a tool call update carries, whatever the nesting."""
    if isinstance(value, str):
        return value
    if isinstance(value, dict):
        return ' '.join(said_text(item) for key, item in value.items() if key in ('text', 'content'))
    if isinstance(value, list):
        return ' '.join(said_text(item) for item in value)
    return ''


def handover(value):
    """What the model asked for, as the caller takes it: an object, or the text of a custom tool; None
    when it did not say."""
    if isinstance(value, str):
        try:
            found = json.loads(value)
        except ValueError:
            return value              # the input of a custom tool is plain text
        return found if isinstance(found, dict) else value
    return value if isinstance(value, dict) else None


def native_call(update, case, names, known, now=0.0):
    """What a `tool_call` or `tool_call_update` notification means for the turn:
        None                   a call to one of the caller's tools with no verdict yet: the turn goes on;
        (name, arguments, id)  the agent rejected such a call as a tool it does not have: the caller gets it;
        'misuse'               the agent reached for a tool of its own, or the call cannot be handed over.
    `names` are the tools the caller offered; `known` keeps what earlier updates said about each call.
    Without an update it rules on the call that has waited for NATIVE_WAIT seconds: an agent that says
    nothing about such a call cannot be left waiting on a tool it does not have.
    Seen 2026-12-19/20: the first requests after a long idle time now and then come as a function call
    named after a caller tool (exec_command of the Codex CLI) instead of the <tool_calls> block."""
    if update is None:
        for call_id, entry in known.items():
            if now - entry['since'] >= NATIVE_WAIT:
                arguments = handover(entry['arguments'])
                return (entry['name'], arguments, entry['id']) if arguments is not None else 'misuse'
        return None
    title = str(update.get('title') or '')
    call_id = str(update.get('toolCallId') or '') or title
    entry = known.get(call_id)
    if entry is None:
        found = NATIVE_TITLE.match(title)
        name = str(update.get('name') or '')
        wanted = name if name in names else found.group(1) if found and found.group(1) in names else ''
        if case != 'tool_call' or not wanted:
            return 'misuse'          # not a tool the caller offered: the agent's own, or no call to tell apart
        entry = known[call_id] = {'name': wanted, 'id': str(update.get('toolCallId') or ''), 'kind': update.get('kind'),
                                  'arguments': None, 'output': False, 'since': now}
    if entry['output']:
        return 'misuse'              # it ran: whatever is said of it now, it was the agent's own tool
    if entry['arguments'] is None:
        for key in ('rawInput', 'args'):
            if isinstance(update.get(key), (dict, str)):
                entry['arguments'] = update[key]
                break
    status = str(update.get('status') or '').lower()
    said = said_text(update.get('content')) or said_text(update.get('rawOutput'))
    if UNKNOWN_TOOL.search(said) or (status == 'failed' and not entry['output']):
        arguments = handover(entry['arguments'])
        return (entry['name'], arguments, entry['id']) if arguments is not None else 'misuse'
    if status == 'completed' or update.get('rawOutput') is not None:
        entry['output'] = True
        return 'misuse'              # it ran to the end: the agent has a tool of that name of its own
    return None                      # pending or in progress, no verdict yet


def read_config():
    with open(CONFIG) as handle:
        config = json.load(handle)
    merged = dict(DEFAULTS)
    merged.update({key: value for key, value in config.items() if value is not None})
    if not merged.get('api_keys'):
        raise ValueError('%s has no API keys' % CONFIG)
    return merged


class Environment:
    def __init__(self, name, socket, limit, enabled=True):
        self.name, self.path, self.enabled = name, socket, bool(enabled)
        self.capacity = max(1, int(limit))
        self.seats = self.capacity        # the size of the semaphore in use; it follows `capacity` when nothing runs
        self.limit = asyncio.Semaphore(self.capacity)
        self.state, self.until, self.reason = 'idle', 0.0, ''
        self.client = None
        self.in_flight = 0
        self.requests = 0
        self.failed = 0
        self.streak = 0
        self.cooldown = self.offline_seconds = self.failure_limit = 0
        self.knowledge = None
        self.known_at = 0.0
        self.sessions = {}
        self.pending_closes = []

    def clear_sessions(self):
        self.sessions.clear()
        self.pending_closes.clear()

    def resize(self, limit):
        """Another number of turns at once, as the registry now says (the panel's concurrency setting
        for the environment). Taken into account at once when nothing is running, else when the last
        turn in flight has ended."""
        self.capacity = max(1, int(limit))
        self._reseat()

    def _reseat(self):
        if self.in_flight == 0 and self.seats != self.capacity:
            self.limit, self.seats = asyncio.Semaphore(self.capacity), self.capacity

    def available(self):
        if self.state in ('cooldown', 'offline') and time.time() >= self.until:
            self.state, self.reason = 'idle', ''
        return self.enabled and self.state == 'idle'

    def hold(self, state, seconds, reason):
        self.state, self.until, self.reason = state, time.time() + seconds, reason[:300]
        log('gateway', 'environment %s: %s (%s)' % (self.name, state, self.reason))

    def forget(self):
        if self.client is not None:
            self.client.close()
        self.client = None
        self.clear_sessions()

    async def connect(self):
        # A daemon that was restarted leaves a connection that looks alive; it is not.
        if self.client is not None and self.client.closed():
            self.forget()
        if self.client is None:
            self.client = await rpc.Client.connect(self.path, timeout=10)
        return self.client

    def describe(self):
        return {'name': self.name, 'state': self.state, 'reason': self.reason, 'enabled': self.enabled,
                'seconds_left': int(max(0, self.until - time.time())) if self.state in ('cooldown', 'offline') else None,
                'in_flight': self.in_flight, 'capacity': self.capacity, 'requests': self.requests,
                'failed': self.failed, 'sessions': sum(len(items) for items in self.sessions.values()),
                'agent_version': self.knowledge['agent'] if self.knowledge else None}


class Pool:
    """Chooses an environment for each request and keeps track of which ones are usable."""

    def __init__(self):
        self.envs = {}
        self.round = 0
        self.turned = None         # the vm2api host adapter sets it: turned(environment name, failure kind or None)

    def sync(self, config, registry):
        """Reconcile with the registry; the configuration may override a socket, a limit or the enabled flag."""
        wanted = {}
        for name, entry in (registry.get('envs') or {}).items():
            wanted[name] = [str(env_sock(name)), entry.get('max_workers') or 1, entry.get('enabled', True)]
        for name, extra in (config.get('environments') or {}).items():
            if name not in wanted:
                wanted[name] = [extra.get('socket'), extra.get('max_workers') or 1, extra.get('enabled', True)]
                continue
            if extra.get('socket'):
                wanted[name][0] = extra['socket']
            if extra.get('max_workers'):
                wanted[name][1] = extra['max_workers']
            if 'enabled' in extra:
                wanted[name][2] = wanted[name][2] and bool(extra['enabled'])
        for name in list(self.envs):
            if name not in wanted:
                self.envs.pop(name).forget()
        for name, (socket, limit, enabled) in wanted.items():
            if name not in self.envs:
                self.envs[name] = Environment(name, socket, limit, enabled)
            self.envs[name].enabled = bool(enabled and socket)
            self.envs[name].resize(limit)

    def summary(self):
        return ', '.join('%s: %s' % (env.name, env.reason or ('disabled' if not env.enabled else env.state))
                         for env in self.envs.values()) or 'no environments are configured'

    def _pick(self, ready, strategy, key, waited, sticky_wait):
        if strategy == 'round-robin':
            free = sorted((env for env in ready if not env.limit.locked()), key=lambda env: env.name)
            self.round += 1
            return free[self.round % len(free)] if free else None
        if strategy == 'least-load' or not key:
            return min(ready, key=lambda env: (env.limit.locked(), env.in_flight))
        target = max(ready, key=lambda env: hashlib.blake2b(('%s\0%s' % (key, env.name)).encode(), digest_size=16).digest())
        if target.limit.locked() and (waited >= sticky_wait or any(env.in_flight == 0 for env in ready)):
            # Keeping the conversation together would cost more than a short wait: take a free one.
            return min((env for env in ready if not env.limit.locked()), key=lambda env: env.in_flight, default=None)
        return target

    def spare(self, tried):
        """An environment that has not been tried for this request yet and could take it."""
        return any(env.name not in tried and env.available() for env in self.envs.values())

    async def acquire(self, key, settings, skip=frozenset(), only=None):
        """Take a free environment, skipping those in `skip`; wait while all are busy; fail only when
        none can be used at all.

        With `only`, that one environment is taken whether or not the pool would have picked it: the
        caller (vm2api, which schedules between environments itself) has already chosen it, holds its
        concurrency, and cools it down on failure, so no other one is tried in its place."""
        started = time.monotonic()
        if only is not None:
            env = self.envs.get(only)
            if env is None:
                raise ApiError(503, 'environment %s is not configured here' % only, 'environment_unavailable')
            while env.limit.locked():
                if time.monotonic() - started >= settings.get('busy_seconds', 20):
                    raise ApiError(429, 'environment %s is busy; retry later' % only, 'environment_busy')
                await asyncio.sleep(0.1)
            await env.limit.acquire()
            env.in_flight += 1
            env.requests += 1
            return env
        while True:
            ready = [env for env in self.envs.values() if env.available() and env.name not in skip]
            if not ready:
                raise ApiError(503, 'no environment can serve this request: ' + self.summary(), 'no_environment_available')
            target = self._pick(ready, settings['strategy'], key, time.monotonic() - started, settings['sticky_wait'])
            if target is not None and not target.limit.locked():
                await target.limit.acquire()
                target.in_flight += 1
                target.requests += 1
                return target
            if time.monotonic() - started >= settings['queue_seconds']:
                raise ApiError(429, 'every environment is busy; retry later', 'rate_limit_exceeded')
            await asyncio.sleep(0.2)

    def release(self, env, problem=None):
        env.in_flight -= 1
        env.limit.release()
        env._reseat()
        # Every turn has used the account, whoever sent it: the host adapter reads the quota by it.
        if self.turned is not None:
            self.turned(env.name, problem.kind if problem is not None else None)
        if problem is None:
            env.streak = 0
        elif problem.kind == 'quota_exhausted':
            env.failed += 1
            env.hold('cooldown', env.cooldown, str(problem))
        elif problem.kind == 'environment_needs_login':
            env.failed += 1
            env.clear_sessions()
            env.hold('needs_login', 365 * 24 * 3600, str(problem))
        elif problem.kind == 'environment_unreachable':
            # Not a streak: trying again costs one refused connection, and a daemon that was only
            # restarting must not keep its environment switched off.
            env.failed += 1
            env.forget()
        else:
            env.failed += 1
            env.streak += 1
            env.forget()
            if env.streak >= env.failure_limit:
                env.hold('offline', env.offline_seconds, str(problem))


def classify(message):
    """What an environment's failure means for the next request."""
    if AUTH.search(message):
        return 'environment_needs_login', 503
    if QUOTA.search(message):
        return 'quota_exhausted', 429
    if LIMIT.search(message):
        return 'context_too_long', 400
    return 'environment_failed', 502


def normalise_usage(usage):
    """ACP usage as plain counts; tolerates integers, {total: n} and snake_case keys."""
    if not isinstance(usage, dict):
        return None

    def number(*values):
        for value in values:
            if isinstance(value, (int, float)):
                return int(value)
            if isinstance(value, dict) and isinstance(value.get('total'), (int, float)):
                return int(value['total'])
        return None
    prompt = number(usage.get('inputTokens'), usage.get('input_tokens'), usage.get('promptTokens'), usage.get('prompt_tokens'))
    completion = number(usage.get('outputTokens'), usage.get('output_tokens'), usage.get('completionTokens'), usage.get('completion_tokens'))
    if prompt is None and completion is None:
        return None
    return {'prompt': prompt or 0, 'completion': completion or 0,
            'cached': number(usage.get('cacheRead'), usage.get('cache_read'), usage.get('cachedReadTokens'), usage.get('cachedTokens'),
                               usage.get('cached_tokens'), usage.get('cachedContentTokenCount')) or 0,
            'reasoning': number(usage.get('reasoning'), usage.get('reasoningTokens'), usage.get('reasoning_tokens'),
                                usage.get('thoughtTokens'), usage.get('thought_tokens')) or 0}


def sticky_key(request):
    """A conversation is identified by its first user message, so every later turn lands on the same environment."""
    for message in request.get('messages') or []:
        if message.get('role') == 'user':
            text = ''.join(part.get('text', '') for part in message.get('content') or [] if part.get('type') == 'text')
            if text.strip():
                return hashlib.blake2b(text.strip().encode(), digest_size=16).hexdigest()
    return None


def conversation_session_key(request, cfg_hash, msg_hashes):
    """Key for ACP session reuse: caller-provided prompt_cache_key when present, else config + first message."""
    cache_key = request.get('cache_key')
    if isinstance(cache_key, str) and cache_key.strip():
        return 'pk:' + hashlib.blake2b(cache_key.strip().encode(), digest_size=16).hexdigest()
    if msg_hashes:
        return 'm0:' + hashlib.blake2b(('%s\0%s' % (cfg_hash, msg_hashes[0])).encode(), digest_size=16).hexdigest()
    return None


def read_knowledge(info):
    """What an agent offers, from what its environment reports (the same as `agw env models`).

    The official CLI has one list of selectable models and one of thought levels. Its model list is
    an object whose `availableModels` names the combinations it offers, such as `gemini-4-neon-high`;
    that also tells which levels each model has. A plain list is accepted as well."""
    listed = info.get('models') or []
    if isinstance(listed, dict):
        listed = listed.get('availableModels') or []
    available = [item.get('modelId') for item in listed if isinstance(item, dict) and item.get('modelId')]

    def options(group):
        return [option.get('value') for option in ((info.get(group) or {}).get('options') or []) if option.get('value')]
    selectable = options('model')
    levels = {}
    for name in available:
        found = COMBINED.match(name)
        if found:
            levels.setdefault(found.group('base'), []).append(found.group('effort'))
    return {'models': selectable + [name for name in available if name not in selectable], 'selectable': selectable,
            'levels': levels, 'thoughts': options('thought_level'),
            'appendix': bool(info.get('system_prompt_append')), 'http_mcp': bool(info.get('http_mcp')),
            'agent': (info.get('agent') or {}).get('version')}


class Gateway:
    def __init__(self):
        self.config = read_config()
        self.pool = Pool()
        self.started = time.time()
        self.served = 0
        self.failed = 0
        self.stamp = None
        self.refresh()

    def refresh(self):
        """Pick up configuration and registry changes."""
        try:
            stamp = os.stat(CONFIG).st_mtime_ns
            if stamp != self.stamp:
                self.stamp = stamp
                self.config = read_config()
        except (OSError, ValueError) as problem:
            log('gateway', 'keeping the previous configuration: %s' % problem)
        self.pool.sync(self.config, load_registry())
        for env in self.pool.envs.values():
            env.cooldown = self.config['cooldown_seconds']
            env.offline_seconds = self.config['offline_seconds']
            env.failure_limit = self.config['failure_limit']

    def authorized(self, key):
        return bool(key) and any(hmac.compare_digest(key, known) for known in self.config['api_keys'])

    def catalogue(self):
        names = list(self.config.get('models') or {})
        for env in self.pool.envs.values():
            names += [model for model in env.knowledge['models'] if model not in names] if env.knowledge else []
        return names

    async def knowledge(self, env):
        """What the environment's agent offers: models, thought levels, extra system instructions.
        Asked-only (no hourly background polling): kept until sign-in, daemon reset, or explicit refresh."""
        if env.knowledge is not None and env.known_at > 0:
            return env.knowledge
        try:
            info = await self._call(env, 'models', timeout=300)
        except (rpc.RpcError, OSError, asyncio.TimeoutError):
            info = {}
        env.knowledge = read_knowledge(info)
        env.known_at = time.time() if info else 0.0
        return env.knowledge

    async def _call(self, env, op, params=None, **options):
        """One op on an environment. A request that could not be written never reached the daemon,
        so it is sent once more on a new connection; that is what a daemon restart looks like."""
        try:
            return await (await env.connect()).call(op, params, **options)
        except rpc.RpcError as failure:
            if failure.code != 'not-sent':
                raise
            env.forget()
            return await (await env.connect()).call(op, params, **options)

    def resolve(self, request, knowledge):
        """The agent's model and thought level for what the caller asked for, or an error naming a
        model the agent does not offer. A name such as `gemini-4-neon-high` carries its own level."""
        alias = (self.config.get('models') or {}).get(request.get('model') or '') or {}
        asked = str(alias.get('id') or request.get('model') or self.config.get('default_model') or '')
        model, level = asked, None
        if knowledge['models']:
            # How vm2api names a model of another maker: `anti-claude-…` for Claude (legacy `ag-claude-…`
            # still accepted for backward compatibility), and `ag-…` for other non-Google models.
            candidates = [asked]
            if asked.startswith('anti-claude-'):
                candidates.append(asked[5:])
            elif asked.startswith('ag-'):
                candidates.append(asked[3:])
            for stem in candidates:
                combined = COMBINED.match(stem)
                if combined and combined.group('base') in knowledge['models']:
                    model, level = combined.group('base'), combined.group('effort')
                    break
                if stem in knowledge['models']:
                    model, level = stem, None
                    break
            if model not in knowledge['models']:
                raise ApiError(404, 'model %r is not offered; see /v1/models' % asked, 'model_not_found')
        wanted = str(alias.get('effort') or request.get('effort') or level or self.config.get('default_effort') or 'medium').lower()
        efforts = {**EFFORTS, **(self.config.get('effort') or {})}
        thought = efforts.get(wanted)
        # Levels the model itself offers when the agent says so, else the agent's list for all models.
        offered = (knowledge['levels'].get(model) or []) if knowledge['levels'] else knowledge['thoughts']
        if offered and thought not in offered:
            rank = lambda value: THOUGHT_ORDER.index(value) if value in THOUGHT_ORDER else len(THOUGHT_ORDER)  # noqa: E731
            wanted_rank = rank(thought or wanted)
            thought = min(offered, key=lambda value: abs(rank(value) - wanted_rank))
        return (model or None), (thought if offered else None)

    async def _cancel(self, env, run_id):
        try:
            await asyncio.wait_for((await env.connect()).call('cancel', {'run_id': run_id}, timeout=15), 20)
        except (rpc.RpcError, OSError, asyncio.TimeoutError):
            env.forget()

    async def run(self, request, emit, live=True, only=None):
        """Answer one canonical request; `emit(kind, value)` sees the answer as it arrives. `live` says
        whether the caller watches it arrive (a stream) or gets it whole at the end.

        An environment that turns out to be unusable is set aside and the request is tried on another
        one, each environment at most once, and only while the caller has seen nothing of the answer.
        With `only` the request stays on that environment whatever happens."""
        settings = self.config
        self._fits(request, settings)
        key, tried = sticky_key(request), set()
        while True:
            env = await self.pool.acquire(key, settings, tried, only=only)
            tried.add(env.name)
            problem = tail = None
            try:
                reply, problem, tail = await self._answer(env, request, emit, live)
            finally:
                # A failure that is the request's own fault says nothing about the environment.
                self.pool.release(env, problem if problem is not None and problem.kind not in REQUEST_FAULT else None)
            if problem is None:
                self.served += 1
                return reply
            self.failed += 1
            if only is None and problem.kind in FAILOVER and not tail['shown'] and self.pool.spare(tried):
                log('gateway', 'environment %s: %s; trying another one' % (env.name, problem.kind))
                continue
            for item in tail['items']:
                emit(*item)
            raise problem

    @staticmethod
    def _fits(request, settings):
        """Refuse a conversation that exceeds the gateway's total context ceiling before any environment is touched."""
        size = len(render(request)['text'].encode('utf-8'))
        if size > settings['context_limit']:
            raise ApiError(400, 'prompt is too long: the conversation comes to %d bytes and this agent takes %d; '
                               'shorten or compact the history' % (size, settings['context_limit']), 'context_too_long')

    @staticmethod
    def _common_prefix_len(saved, incoming):
        count = 0
        for left, right in zip(saved, incoming):
            if left != right:
                break
            count += 1
        return count

    @classmethod
    def _describe_session_miss(cls, entry, cfg_hash, msg_hashes, messages, now_mono, ttl):
        """Secret-free one-line diagnosis of why a cached session could not be reused."""
        age = now_mono - entry['last_used']
        if age >= ttl:
            return 'expired(age=%ds)' % int(age)
        if entry['in_use']:
            return 'in_use'
        if entry['config_hash'] != cfg_hash:
            return 'config_hash_changed'
        saved = entry['msg_hashes']
        idx = cls._common_prefix_len(saved, msg_hashes)
        if idx < len(saved) and idx < len(msg_hashes):
            role = (messages[idx].get('role') or '?') if idx < len(messages) else '?'
            return 'mismatch@%d(role=%s,got=%d,saved=%d)' % (idx, role, len(msg_hashes), len(saved))
        return 'len(got=%d<=saved=%d)' % (len(msg_hashes), len(saved))

    @staticmethod
    def _remove_session_entry(env, skey, target):
        branches = env.sessions.get(skey)
        if not branches:
            return
        remaining = [entry for entry in branches if entry is not target]
        if remaining:
            env.sessions[skey] = remaining
        else:
            env.sessions.pop(skey, None)

    @staticmethod
    def _attach_closes(env, params, close_sids):
        """Drain explicit and previously evicted session IDs onto an envd `run` call."""
        reuse_id = params.get('reuse_session_id')
        sids = []
        for sid in (*close_sids, *env.pending_closes):
            if sid and sid != reuse_id and sid not in sids:
                sids.append(sid)
        env.pending_closes.clear()
        if sids:
            params['close_session_id'] = sids[0]
            if len(sids) > 1:
                params['close_session_ids'] = sids[1:]

    def _select_session(self, env, skey, cfg_hash, msg_hashes, messages, settings, cache_key=''):
        """Pick the best append-only warm session branch for `skey`, or preserve sibling branches
        for concurrent/branching callers (e.g. parallel `guardian` checks) while closing obsolete
        divergent sessions and logging why reuse missed."""
        branches = env.sessions.get(skey)
        if not branches:
            return None, [], False
        now_mono = time.monotonic()
        ttl = settings['session_ttl']
        to_close, kept = [], []
        expired_count = 0
        for entry in branches:
            if not entry['in_use'] and (now_mono - entry['last_used']) >= ttl:
                to_close.append(entry['session_id'])
                expired_count += 1
            else:
                kept.append(entry)
        if not kept:
            env.sessions.pop(skey, None)
            log('gateway', '%s: session reuse miss skey=%s (%d branch%s): expired -> closing %d' % (
                env.name, skey[:11], expired_count, '' if expired_count == 1 else 'es', len(to_close)))
            return None, to_close, False
        env.sessions[skey] = kept

        matches = [
            entry for entry in kept
            if not entry['in_use']
            and entry['config_hash'] == cfg_hash
            and len(msg_hashes) > len(entry['msg_hashes'])
            and msg_hashes[:len(entry['msg_hashes'])] == entry['msg_hashes']
        ]
        if matches:
            best = max(matches, key=lambda entry: (len(entry['msg_hashes']), entry['last_used']))
            return best, to_close, True

        any_in_use = any(entry['in_use'] for entry in kept)
        best_ref = max(
            kept,
            key=lambda entry: (
                entry['config_hash'] == cfg_hash,
                self._common_prefix_len(entry['msg_hashes'], msg_hashes),
                entry['last_used'],
            ),
        )
        reason = self._describe_session_miss(best_ref, cfg_hash, msg_hashes, messages, now_mono, ttl)
        is_guardian = str(cache_key or '').startswith('guardian:')
        preserved = []
        for entry in kept:
            if entry['in_use']:
                preserved.append(entry)
                continue
            common = self._common_prefix_len(entry['msg_hashes'], msg_hashes)
            is_sibling = (
                any_in_use
                or (
                    entry['config_hash'] == cfg_hash
                    and (
                        (common >= 2 and len(msg_hashes) >= len(entry['msg_hashes']) - 1)
                        or (is_guardian and (common >= 2 or (now_mono - entry['last_used']) <= 120.0))
                    )
                )
            )
            if is_sibling:
                preserved.append(entry)
            else:
                to_close.append(entry['session_id'])

        max_branches = max(1, int(settings.get('max_skey_branches', MAX_SKEY_BRANCHES)))
        while len(preserved) >= max_branches:
            idle = [entry for entry in preserved if not entry['in_use']]
            if not idle:
                break
            oldest = min(idle, key=lambda entry: entry['last_used'])
            preserved.remove(oldest)
            to_close.append(oldest['session_id'])

        if preserved:
            env.sessions[skey] = preserved
        else:
            env.sessions.pop(skey, None)

        action = (
            'closing %d, keeping %d' % (len(to_close), len(preserved))
            if to_close and preserved else
            'closing %d' % len(to_close) if to_close else
            'keeping %d sibling(s)' % len(preserved)
        )
        log('gateway', '%s: session reuse miss skey=%s (%d branch%s): %s (%s)' % (
            env.name, skey[:11], len(kept), '' if len(kept) == 1 else 'es', reason, action))
        return None, to_close, bool(preserved)

    def _save_session(self, env, skey, session_id, cfg_hash, msg_hashes, request, reply, settings,
                      parked=False, parked_call_id='', parked_tool_name='', mcp_bridge_mode=False,
                      mcp_server_name=''):
        now_mono = time.monotonic()
        asst_hash = message_fingerprint(assistant_message(reply, request.get('tool_kinds')))
        branches = env.sessions.setdefault(skey, [])
        existing = next((entry for entry in branches if entry['session_id'] == session_id), None)
        if existing is not None:
            existing['config_hash'] = cfg_hash
            existing['msg_hashes'] = list(msg_hashes) + [asst_hash]
            existing['last_used'] = now_mono
            existing['in_use'] = False
            existing['parked'] = bool(parked)
            existing['parked_call_id'] = str(parked_call_id or '')
            existing['parked_tool_name'] = str(parked_tool_name or '')
            existing['mcp_bridge'] = bool(mcp_bridge_mode)
            if mcp_server_name:
                existing['mcp_server_name'] = str(mcp_server_name)
        else:
            branches.append({
                'session_id': session_id,
                'config_hash': cfg_hash,
                'msg_hashes': list(msg_hashes) + [asst_hash],
                'last_used': now_mono,
                'in_use': False,
                'parked': bool(parked),
                'parked_call_id': str(parked_call_id or ''),
                'parked_tool_name': str(parked_tool_name or ''),
                'mcp_bridge': bool(mcp_bridge_mode),
                'mcp_server_name': str(mcp_server_name or ''),
            })
        max_branches = max(1, int(settings.get('max_skey_branches', MAX_SKEY_BRANCHES)))
        while len(branches) > max_branches:
            idle = [entry for entry in branches if not entry['in_use'] and entry['session_id'] != session_id]
            if not idle:
                break
            oldest = min(idle, key=lambda entry: entry['last_used'])
            branches.remove(oldest)
            env.pending_closes.append(oldest['session_id'])
        ttl = settings['session_ttl']
        for key in list(env.sessions):
            kept = []
            for entry in env.sessions[key]:
                if not entry['in_use'] and (now_mono - entry['last_used']) > ttl:
                    env.pending_closes.append(entry['session_id'])
                else:
                    kept.append(entry)
            if kept:
                env.sessions[key] = kept
            else:
                env.sessions.pop(key, None)
        while sum(len(items) for items in env.sessions.values()) > MAX_GW_SESSIONS:
            candidates = [
                (key, entry)
                for key, items in env.sessions.items()
                for entry in items
                if not entry['in_use'] and entry['session_id'] != session_id
            ]
            if not candidates:
                break
            evict_key, oldest = min(candidates, key=lambda pair: pair[1]['last_used'])
            env.sessions[evict_key].remove(oldest)
            if not env.sessions[evict_key]:
                env.sessions.pop(evict_key, None)
            env.pending_closes.append(oldest['session_id'])
        if len(env.pending_closes) > MAX_GW_SESSIONS:
            del env.pending_closes[:-MAX_GW_SESSIONS]

    async def _answer(self, env, request, emit, live):
        """One attempt on one environment: the reply, or the problem together with what was under way,
        namely whether the caller has seen any of it and which text the parser was still holding back."""
        settings = self.config
        active_run_id = [None]
        active_parser = [None]
        shown = [False]
        answer_shown = [False]
        streamed_thought = ['']
        names = {str(tool.get('name') or '') for tool in request.get('tools') or []}
        orig_to_mcp, mcp_to_orig = mcp_bridge.build_tool_name_maps(request.get('tools'))
        arg_keys = tool_arg_keys(request.get('tools'))
        for orig_n, mcp_n in orig_to_mcp.items():
            if orig_n in arg_keys and mcp_n not in arg_keys:
                arg_keys[mcp_n] = arg_keys[orig_n]

        async def execute(run_id, params, allow_leaked_retry=False, allow_unparsed_retry=False,
                          mcp_mode=False, is_resume_slice=False):
            active_run_id[0] = run_id
            parser, reply = ReplyParser(tool_arg_keys=arg_keys), Reply()
            active_parser[0] = parser
            stop = {'stopReason': 'end_turn'}
            had_unparsed = [False]
            started_sid = [None]
            native = {}
            bridge_mcp_ids = set()
            synth_buf = ['']
            synth_checked = [False]
            slice_usage = {}

            def flush_synth_buf():
                if not synth_checked[0]:
                    synth_checked[0] = True
                    held = synth_buf[0]
                    synth_buf[0] = ''
                    if held:
                        for item in parser.feed(held):
                            shape(item)

            def shape(item):
                if item[0] == 'unparsed':
                    had_unparsed[0] = True
                    reason = describe_parse_failure(item[1])
                    log('gateway', '%s: unparsed <tool_calls> block (%d bytes, %s)' % (
                        env.name, len(item[1].encode('utf-8')), reason))
                    if allow_unparsed_retry and (not live or not answer_shown[0]):
                        raise UnparsedToolRetry(reason)
                    if not item[1]:
                        return
                    item = ('text', item[1])
                if live and item[0] in ('thought', 'text', 'tool_calls'):
                    shown[0] = True
                if live and item[0] in ('text', 'tool_calls'):
                    answer_shown[0] = True
                if live and item[0] == 'thought':
                    if (streamed_thought[0] and not reply.thought
                            and not streamed_thought[0].endswith('\n\n') and not item[1].startswith('\n')):
                        sep = '\n' if streamed_thought[0].endswith('\n') else '\n\n'
                        emit('thought', sep)
                        streamed_thought[0] += sep
                    streamed_thought[0] += item[1]
                if item[0] == 'tool_calls':
                    item = ('tool_calls', [{'id': call.get('id') or new_id('call'),
                                            'name': mcp_to_orig.get(call['name'], call['name']) if mcp_mode else call['name'],
                                            'arguments': call['arguments'] if isinstance(call['arguments'], str)
                                            else json.dumps(call['arguments'], ensure_ascii=False)} for call in item[1]])
                emit(*item)
                reply.apply(item)

            def on_event(event):
                nonlocal stop
                kind = event.get('type')
                if kind == 'started' and event.get('session_id'):
                    started_sid[0] = event['session_id']
                    return
                if kind == 'update':
                    update = event.get('update') or {}
                    case = update.get('sessionUpdate')
                    if case == 'agent_message_chunk' and (update.get('content') or {}).get('type') == 'text':
                        chunk = update['content'].get('text') or ''
                        if not synth_checked[0]:
                            synth_buf[0] += chunk
                            if synthetic_reply_state(synth_buf[0]) != 'normal':
                                return
                            synth_checked[0] = True
                            chunk = synth_buf[0]
                            synth_buf[0] = ''
                        for item in parser.feed(chunk):
                            shape(item)
                    elif case == 'agent_thought_chunk' and (update.get('content') or {}).get('type') == 'text':
                        thought_text = update['content'].get('text') or ''
                        if thought_text:
                            if synth_buf[0]:
                                flush_synth_buf()
                            shape(('thought', thought_text))
                    elif case == 'usage_update':
                        turn_meta = ((update.get('_meta') or {}).get('antigravity') or {}).get('turnUsage')
                        usage = normalise_usage(turn_meta) or normalise_usage(update.get('usage'))
                        if usage:
                            if turn_meta:
                                for uk, uv in usage.items():
                                    slice_usage[uk] = slice_usage.get(uk, 0) + uv
                                shape(('usage', dict(slice_usage)))
                            else:
                                shape(('usage', usage))
                        if isinstance(update.get('used'), int):
                            # How full the context window is now; the last notice is the one after the turn.
                            shape(('context', update['used']))
                    elif case in ('tool_call', 'tool_call_update'):
                        if mcp_mode:
                            tc_id = str(update.get('toolCallId') or '')
                            tc_name = str(update.get('name') or '')
                            tc_title = str(update.get('title') or '')
                            if (tc_id and tc_id in bridge_mcp_ids) or tc_name == 'call_mcp_tool' or tc_title.startswith('MCP Tool '):
                                if tc_id:
                                    bridge_mcp_ids.add(tc_id)
                                return
                        verdict = native_call(update, case, names, native, time.monotonic())
                        if verdict is None:
                            # A call named after one of the caller's tools, verdict to come. The agent has
                            # no such tool, so nothing runs meanwhile.
                            return
                        said = acp.scrub(said_text(update.get('content')) or said_text(update.get('rawOutput')), 160)
                        if verdict == 'misuse':
                            refuse(update, case)
                        take(verdict, case, 'status=%r: %s' % (update.get('status'), said or 'failed'))
                elif kind == 'stop':
                    stop = event
                elif kind == 'error' and event.get('code') not in ('timeout', None):
                    raise rpc.RpcError(event.get('code'), event.get('message'))

            def refuse(update, case):
                # The agent reached for a tool of its own, or the call cannot be handed over; whatever
                # follows is not a model answer.
                update = update or {}
                said = acp.scrub(said_text(update.get('content')) or said_text(update.get('rawOutput')), 160)
                entry = native.get(str(update.get('toolCallId') or '')) or {}     # a later update says no kind or title
                log('gateway', '%s: cancelled turn due to native %s (id=%r, kind=%r, title=%r)' % (
                    env.name, case or 'call', update.get('toolCallId'),
                    update.get('kind') if update.get('kind') is not None else entry.get('kind'),
                    acp.scrub(str(update.get('title') or entry.get('title') or ''), 80)))
                log('gateway', '%s: native %s detail: name=%r keys=%s status=%r rawInput=%s rawOutput=%s: %s' % (
                    env.name, case or 'call', acp.scrub(str(update.get('name') or ''), 60), sorted(update.keys()),
                    update.get('status'), type(update.get('rawInput')).__name__ if update.get('rawInput') is not None else None,
                    type(update.get('rawOutput')).__name__ if update.get('rawOutput') is not None else None, said))
                problem = ApiError(502, 'the environment started using its own tools instead of answering; the request was cancelled',
                                   'agent_tool_use')
                tool_name = native_tool_name(update, entry)
                if allow_leaked_retry and tool_name in LEAKED_BUILTIN_TOOLS and (not live or not answer_shown[0]):
                    raise LeakedToolRetry(tool_name, problem)
                raise problem

            def take(verdict, case, how):
                """A call to one of the caller's tools that the agent does not have: the caller gets it."""
                log('gateway', '%s: native %s named after the caller\'s tool %r (id=%r, kind=%r): %s' % (
                    env.name, case, verdict[0], verdict[2], native.get(verdict[2], {}).get('kind'), how))
                raise NativeCall(*verdict)

            async def watch():
                # An agent that reports a call to a caller's tool and then says nothing more about it is
                # waiting on a tool it does not have: after NATIVE_WAIT seconds the call is taken as it stands.
                while True:
                    await asyncio.sleep(0.2)
                    verdict = native_call(None, None, names, native, time.monotonic())
                    if verdict == 'misuse':
                        refuse(None, 'call')
                    if verdict is not None:
                        take(verdict, 'call', 'no verdict for %.0fs, taken as it stands' % NATIVE_WAIT)

            running = asyncio.ensure_future(
                self._call(env, 'run', params, on_event=on_event, timeout=settings['request_seconds'] + 120))
            watching = asyncio.ensure_future(watch())
            try:
                await asyncio.wait({running, watching}, return_when=asyncio.FIRST_COMPLETED)
                for task in (running, watching) if watching.done() else (watching,):
                    task.cancel()
                await asyncio.gather(running, watching, return_exceptions=True)
            except asyncio.CancelledError:
                for task in (running, watching):
                    task.cancel()
                await asyncio.gather(running, watching, return_exceptions=True)
                raise
            try:
                for task in (running, watching):
                    if task.done() and not task.cancelled() and task.exception() is not None:
                        raise task.exception()
                outcome = running.result()
            except LeakedToolRetry:
                await asyncio.shield(self._cancel(env, run_id))
                active_run_id[0] = None
                raise
            except UnparsedToolRetry as retry:
                await asyncio.shield(self._cancel(env, run_id))
                active_run_id[0] = None
                if not retry.session_id and started_sid[0]:
                    retry.session_id = started_sid[0]
                raise
            except NativeCall as taken:
                # The agent is still on a tool it does not have; the caller has the call now, so the turn
                # is stopped. Its session is closed by the environment and cannot be continued.
                await asyncio.shield(self._cancel(env, run_id))
                active_run_id[0] = None
                flush_synth_buf()
                for item in parser.finish():
                    shape(item)
                shape(('tool_calls', [{'id': new_id('call'), 'name': taken.name, 'arguments': taken.arguments}]))
                reply.stop = 'tool_use'
                log('gateway', '%s: handed the native call over as a %r tool call (%d bytes of arguments)' % (
                    env.name, taken.name, len(taken.arguments if isinstance(taken.arguments, str) else json.dumps(taken.arguments))))
                return reply, None, True
            active_run_id[0] = None
            if isinstance(outcome, dict) and outcome.get('parked') and isinstance(outcome.get('tool_call'), dict):
                flush_synth_buf()
                for item in parser.finish():
                    shape(item)
                tc = outcome['tool_call']
                tc_id = str(tc.get('id') or new_id('call'))
                tc_name = str(tc.get('name') or '')
                tc_args = tc.get('arguments') if isinstance(tc.get('arguments'), (dict, str)) else {}
                shape(('tool_calls', [{'id': tc_id, 'name': tc_name, 'arguments': tc_args}]))
                if slice_usage:
                    shape(('usage', dict(slice_usage)))
                reply.stop = 'tool_use'
                if live and len(streamed_thought[0]) > len(reply.thought):
                    reply.thought = streamed_thought[0]
                return reply, outcome, False
            # With the result of the turn the agent states what the turn used: counts, where there were
            # only estimates from how full the context window is. Taken before the reply is completed,
            # which is when protocols that report usage do so.
            if is_resume_slice:
                measured = dict(slice_usage) if slice_usage else None
            else:
                measured = normalise_usage(((outcome or {}).get('result') or outcome).get('usage')) if isinstance(outcome, dict) else None
                if not measured and slice_usage:
                    measured = dict(slice_usage)
            try:
                if not synth_checked[0]:
                    held_text = synth_buf[0]
                    synth_buf[0] = ''
                    synth_checked[0] = True
                    if held_text:
                        synth_state = synthetic_reply_state(held_text)
                        if synth_state == 'auth_expired' and measured is None and not reply.thought:
                            log('gateway', '%s: intercepted synthetic auth-expired reply as environment_needs_login (%s)' % (
                                env.name, acp.scrub(held_text, 120)))
                            raise ApiError(503, 'environment authentication expired: %s' % acp.scrub(held_text, 120),
                                           'environment_needs_login')
                        if synth_state == 'quota_exhausted' and not reply.thought and not answer_shown[0] and not reply.tool_calls:
                            detail = held_text.strip().lstrip('⚠').strip()
                            log('gateway', '%s: intercepted synthetic quota-exhausted reply as quota_exhausted (%s)' % (
                                env.name, acp.scrub(detail, 160)))
                            raise ApiError(429, acp.scrub(detail, 240), 'quota_exhausted')
                        if synth_state == 'context_too_long' and not answer_shown[0] and not reply.tool_calls:
                            log('gateway', '%s: intercepted synthetic context-budget error as context_too_long (%s)' % (
                                env.name, acp.scrub(held_text, 160)))
                            raise ApiError(400, 'prompt is too long: %s' % acp.scrub(held_text, 200),
                                           'context_too_long')
                        if synth_state == 'executor_error' and measured is None and not reply.thought and not answer_shown[0] and not reply.tool_calls:
                            matched = EXECUTOR_ERROR_REPLY.match(held_text.strip())
                            detail = matched.group(1) if matched else held_text.strip()
                            kind, status = classify(detail)
                            if kind == 'environment_failed':
                                kind, status = 'agent_executor_error', 502
                            log('gateway', '%s: intercepted synthetic agent executor error as %s (%s)' % (
                                env.name, kind, acp.scrub(held_text, 160)))
                            raise ApiError(status, acp.scrub(held_text, 200), kind)
                        for item in parser.feed(held_text):
                            shape(item)
                for item in parser.finish():
                    shape(item)
            except UnparsedToolRetry as retry:
                if not retry.session_id:
                    retry.session_id = ((outcome or {}).get('session_id') if isinstance(outcome, dict) else None) or started_sid[0]
                raise
            if measured:
                shape(('usage', measured))
            reason = stop.get('stopReason') or 'end_turn'
            reply.stop = ('tool_use' if reply.tool_calls else
                          reason if reason in ('max_tokens', 'cancelled', 'refusal') else 'end_turn')
            if live and len(streamed_thought[0]) > len(reply.thought):
                reply.thought = streamed_thought[0]
            return reply, outcome, had_unparsed[0]

        try:
            knowledge = await self.knowledge(env)
            model, thought = self.resolve(request, knowledge)
            rule = str(settings.get('opus_append_instruction') or '').strip()
            if (rule and 'opus' in str(model or request.get('model') or '').lower()
                    and not request.get('ephemeral') and not request.get('output_schema')):
                cur_sys = str(request.get('system') or '')
                if rule not in cur_sys:
                    request = dict(request, system=(cur_sys + '\n\n' + rule) if cur_sys.strip() else rule)
            cfg_hash = config_fingerprint(request, model)
            msg_hashes = [message_fingerprint(message) for message in request['messages']]
            skey = conversation_session_key(request, cfg_hash, msg_hashes)
            ephemeral = bool(request.get('ephemeral'))
            use_mcp_bridge = bool(settings.get('mcp_tool_bridge', True) and knowledge.get('http_mcp')
                                  and (request.get('tools') or []))
            stateful = bool(knowledge['appendix'] and settings.get('session_reuse', True) and skey and not ephemeral)
            close_sids = []
            had_existing = False
            retry_tool = None
            retry_unparsed = None

            def _parked_meta(outcome_dict, reply_obj):
                is_parked = bool(isinstance(outcome_dict, dict) and outcome_dict.get('parked'))
                if is_parked and reply_obj.tool_calls:
                    return True, str(reply_obj.tool_calls[0].get('id') or ''), str(reply_obj.tool_calls[0].get('name') or '')
                return False, '', ''

            try:
                # 1) Try reusing an open ACP session branch when the conversation is an exact append-only continuation.
                cached = None
                if stateful:
                    cached, close_sids, had_existing = self._select_session(
                        env, skey, cfg_hash, msg_hashes, request['messages'], settings,
                        cache_key=request.get('cache_key') or '')
                if cached is not None:
                    saved = cached['msg_hashes']
                    cached_mcp = bool(cached.get('mcp_bridge'))
                    if cached.get('parked'):
                        delta_msgs = request['messages'][len(saved):]
                        tmsg = delta_msgs[0] if delta_msgs and delta_msgs[0].get('role') == 'tool' else None
                        trailing_ok = all(m.get('role') == 'user' for m in delta_msgs[1:])
                        t_name = str(tmsg.get('name') or '') if tmsg else ''
                        c_name = str(cached.get('parked_tool_name') or '')
                        t_id = str(tmsg.get('tool_call_id') or '') if tmsg else ''
                        c_id = str(cached.get('parked_call_id') or '')
                        name_ok = (tmsg is not None and (not t_name or not c_name or t_name == c_name))
                        # Intermediaries (e.g. vm2api Gemini<->Responses conversion) may rewrite
                        # call_id while keeping exact prefix + tool name. Require exact ID match
                        # only when tool name is absent.
                        id_ok = (tmsg is not None and (
                            not t_id or not c_id or t_id == c_id or (bool(t_name) and bool(c_name) and t_name == c_name)
                        ))
                        if tmsg is not None and trailing_ok and name_ok and id_ok:
                            resume_content = list(tmsg.get('content') or [])
                            for extra in delta_msgs[1:]:
                                extra_parts = extra.get('content') or []
                                extra_text = '\n'.join(
                                    p.get('text') or '' for p in extra_parts if isinstance(p, dict) and p.get('type') == 'text'
                                ).strip()
                                if extra_text:
                                    resume_content.append({'type': 'text', 'text': '\n' + extra_text})
                                for p in extra_parts:
                                    if isinstance(p, dict) and p.get('type') == 'image' and p.get('data'):
                                        resume_content.append(p)
                            cached['in_use'] = True
                            warm_params = {
                                'run_id': new_id('run'),
                                'timeout': settings['request_seconds'],
                                'reuse_session_id': cached['session_id'],
                                'keep_session': True,
                                'resume_tool_result': {
                                    'tool_call_id': c_id,
                                    'name': c_name,
                                    'content': resume_content,
                                    'is_error': bool(tmsg.get('is_error')),
                                },
                            }
                            self._attach_closes(env, warm_params, close_sids)
                            close_sids = []
                            if model:
                                warm_params['model'] = model
                            if thought:
                                warm_params['thought'] = thought
                            try:
                                reply, outcome, had_unparsed = await execute(
                                    warm_params['run_id'], warm_params,
                                    allow_leaked_retry=True, allow_unparsed_retry=True,
                                    mcp_mode=True, is_resume_slice=True)
                            except LeakedToolRetry as retry:
                                self._remove_session_entry(env, skey, cached)
                                cached['in_use'] = False
                                close_sids.append(cached['session_id'])
                                retry_tool = retry.tool_name
                                log('gateway', '%s: retrying turn on fresh session after leaked built-in tool %r (thought_streamed=%s)' % (
                                    env.name, retry_tool, bool(streamed_thought[0])))
                            except UnparsedToolRetry as retry:
                                self._remove_session_entry(env, skey, cached)
                                cached['in_use'] = False
                                retry_unparsed = retry.reason
                                close_sids.append(retry.session_id or cached['session_id'])
                            except rpc.RpcError as failure:
                                self._remove_session_entry(env, skey, cached)
                                cached['in_use'] = False
                                if failure.code != 'session-miss' or shown[0]:
                                    raise
                                log('gateway', '%s: parked session %s missed on envd; falling back to cold start' % (
                                    env.name, cached['session_id'][:8]))
                            except BaseException:
                                self._remove_session_entry(env, skey, cached)
                                cached['in_use'] = False
                                raise
                            else:
                                cached['in_use'] = False
                                if had_unparsed or reply.stop not in ('end_turn', 'tool_use', 'max_tokens'):
                                    self._remove_session_entry(env, skey, cached)
                                else:
                                    sid = (outcome or {}).get('session_id') if isinstance(outcome, dict) else None
                                    pk, pk_id, pk_name = _parked_meta(outcome, reply)
                                    self._save_session(env, skey, sid or cached['session_id'], cfg_hash, msg_hashes,
                                                       request, reply, settings,
                                                       parked=pk, parked_call_id=pk_id, parked_tool_name=pk_name,
                                                       mcp_bridge_mode=True,
                                                       mcp_server_name=cached.get('mcp_server_name') or '')
                                return reply, None, None
                        else:
                            log('gateway', '%s: parked session %s delta did not match expected tool result '
                                '(len=%d roles=%s name=%r/%r id=%s/%s) -> closing' % (
                                    env.name, cached['session_id'][:8], len(delta_msgs),
                                    [m.get('role') for m in delta_msgs[:4]],
                                    t_name, c_name, t_id[:16], c_id[:16]))
                            close_sids.append(cached['session_id'])
                            self._remove_session_entry(env, skey, cached)
                    elif cached_mcp != use_mcp_bridge:
                        close_sids.append(cached['session_id'])
                        self._remove_session_entry(env, skey, cached)
                    else:
                        cached_srv = cached.get('mcp_server_name') or mcp_bridge.MCP_SERVER_NAME
                        delta = render_delta(request, len(saved), mcp_bridge=cached_mcp,
                                             tool_name_map=orig_to_mcp if cached_mcp else None,
                                             mcp_server_name=cached_srv if cached_mcp else None)
                        delta_bytes = len(delta['text'].encode('utf-8'))
                        if delta_bytes <= settings['prompt_limit']:
                            cached['in_use'] = True
                            warm_params = {
                                'blocks': [{'type': 'text', 'text': delta['text']}, *delta['images']],
                                'run_id': new_id('run'),
                                'timeout': settings['request_seconds'],
                                'reuse_session_id': cached['session_id'],
                                'keep_session': True,
                            }
                            self._attach_closes(env, warm_params, close_sids)
                            close_sids = []
                            if model:
                                warm_params['model'] = model
                            if thought:
                                warm_params['thought'] = thought
                            try:
                                reply, outcome, had_unparsed = await execute(
                                    warm_params['run_id'], warm_params,
                                    allow_leaked_retry=True, allow_unparsed_retry=True,
                                    mcp_mode=cached_mcp)
                            except LeakedToolRetry as retry:
                                self._remove_session_entry(env, skey, cached)
                                cached['in_use'] = False
                                retry_tool = retry.tool_name
                                log('gateway', '%s: retrying turn on fresh session after leaked built-in tool %r (thought_streamed=%s)' % (
                                    env.name, retry_tool, bool(streamed_thought[0])))
                            except UnparsedToolRetry as retry:
                                self._remove_session_entry(env, skey, cached)
                                cached['in_use'] = False
                                retry_unparsed = retry.reason
                                close_sids.append(retry.session_id or cached['session_id'])
                                log('gateway', '%s: retrying turn on fresh session after unparsed <tool_calls> block (%s, thought_streamed=%s)' % (
                                    env.name, retry_unparsed, bool(streamed_thought[0])))
                            except rpc.RpcError as failure:
                                self._remove_session_entry(env, skey, cached)
                                cached['in_use'] = False
                                if failure.code != 'session-miss' or shown[0]:
                                    raise
                                log('gateway', '%s: warm session %s missed on envd; falling back to cold start' % (
                                    env.name, cached['session_id'][:8]))
                            except BaseException:
                                self._remove_session_entry(env, skey, cached)
                                cached['in_use'] = False
                                raise
                            else:
                                cached['in_use'] = False
                                if had_unparsed or reply.stop not in ('end_turn', 'tool_use', 'max_tokens'):
                                    self._remove_session_entry(env, skey, cached)
                                else:
                                    sid = (outcome or {}).get('session_id') if isinstance(outcome, dict) else None
                                    pk, pk_id, pk_name = _parked_meta(outcome, reply)
                                    self._save_session(env, skey, sid or cached['session_id'], cfg_hash, msg_hashes,
                                                       request, reply, settings,
                                                       parked=pk, parked_call_id=pk_id, parked_tool_name=pk_name,
                                                       mcp_bridge_mode=cached_mcp,
                                                       mcp_server_name=cached_srv if cached_mcp else '')
                                return reply, None, None
                        else:
                            # Single delta exceeds session/prompt cap: close warm session and cold-start via systemPrompt.append.
                            log('gateway', '%s: session reuse miss skey=%s: delta_exceeds_prompt_limit(%d>%d) -> closing %s' % (
                                env.name, skey[:11], delta_bytes, settings['prompt_limit'], cached['session_id'][:8]))
                            close_sids.append(cached['session_id'])
                            self._remove_session_entry(env, skey, cached)

                # 2) Cold start (first turn, prefix diverged, giant delta, session-miss, retry, or non-appendix agent).
                use_appendix = bool(knowledge['appendix'])
                appendix_retried = False
                while True:
                    reminders = []
                    if retry_tool:
                        reminders.append(native_tool_retry_reminder(retry_tool))
                    if retry_unparsed:
                        reminders.append(unparsed_tool_retry_reminder(retry_unparsed))
                    extra_reminder = '\n'.join(reminders)
                    mcp_srv_name = mcp_bridge.make_server_name() if use_mcp_bridge else ''
                    prompt = render(request, appendix=use_appendix, prompt_limit=settings['prompt_limit'],
                                    extra_reminder=extra_reminder, mcp_bridge=use_mcp_bridge,
                                    tool_name_map=orig_to_mcp if use_mcp_bridge else None,
                                    mcp_server_name=mcp_srv_name if use_mcp_bridge else None)
                    prompt_bytes = len(prompt['text'].encode('utf-8'))
                    total_bytes = prompt_bytes + len((prompt['system_append'] or '').encode('utf-8'))
                    if prompt_bytes > settings['prompt_limit']:
                        raise ApiError(400, 'prompt is too long: the conversation comes to %d bytes and this agent takes %d; '
                                           'shorten or compact the history' % (prompt_bytes, settings['prompt_limit']), 'context_too_long')
                    if total_bytes > settings['context_limit']:
                        raise ApiError(400, 'prompt is too long: the conversation comes to %d bytes and this agent takes %d; '
                                           'shorten or compact the history' % (total_bytes, settings['context_limit']), 'context_too_long')
                    keep = bool(use_appendix and settings.get('session_reuse', True) and skey and not ephemeral)
                    cold_params = {
                        'blocks': [{'type': 'text', 'text': prompt['text']}, *prompt['images']],
                        'run_id': new_id('run'),
                        'timeout': settings['request_seconds'],
                    }
                    if use_mcp_bridge:
                        cold_params['mcp_tools'] = request['tools']
                        cold_params['mcp_server_name'] = mcp_srv_name
                    if prompt['system_append']:
                        cold_params['system_append'] = prompt['system_append']
                    if prompt.get('require_system_append'):
                        cold_params['require_system_append'] = True
                    if settings.get('disable_built_in_tools', True):
                        cold_params['disable_built_in_tools'] = True
                    if keep:
                        cold_params['keep_session'] = True
                        if had_existing or retry_tool or retry_unparsed:
                            # Reuse existing idle workers for sibling branches / retries instead of
                            # spawning a new CLI process per burst wave (e.g. parallel guardian checks).
                            cold_params['prefer_dedicated'] = False
                    self._attach_closes(env, cold_params, close_sids)
                    close_sids = []
                    if model:
                        cold_params['model'] = model
                    if thought:
                        cold_params['thought'] = thought
                    try:
                        reply, outcome, had_unparsed = await execute(
                            cold_params['run_id'], cold_params,
                            allow_leaked_retry=(retry_tool is None),
                            allow_unparsed_retry=(retry_unparsed is None),
                            mcp_mode=use_mcp_bridge)
                    except LeakedToolRetry as retry:
                        retry_tool = retry.tool_name
                        log('gateway', '%s: retrying turn on fresh session after leaked built-in tool %r (thought_streamed=%s)' % (
                            env.name, retry_tool, bool(streamed_thought[0])))
                        continue
                    except UnparsedToolRetry as retry:
                        retry_unparsed = retry.reason
                        if retry.session_id:
                            close_sids.append(retry.session_id)
                        log('gateway', '%s: retrying turn on fresh session after unparsed <tool_calls> block (%s, thought_streamed=%s)' % (
                            env.name, retry_unparsed, bool(streamed_thought[0])))
                        continue
                    except rpc.RpcError as failure:
                        if failure.code == 'appendix-refused' and not appendix_retried and use_appendix and not shown[0]:
                            appendix_retried = True
                            knowledge['appendix'] = False
                            use_appendix = False
                            continue
                        raise
                    if keep and isinstance(outcome, dict) and outcome.get('session_id') and not had_unparsed \
                            and reply.stop in ('end_turn', 'tool_use', 'max_tokens'):
                        pk, pk_id, pk_name = _parked_meta(outcome, reply)
                        self._save_session(env, skey, outcome['session_id'], cfg_hash, msg_hashes,
                                           request, reply, settings,
                                           parked=pk, parked_call_id=pk_id, parked_tool_name=pk_name,
                                           mcp_bridge_mode=use_mcp_bridge,
                                           mcp_server_name=mcp_srv_name if use_mcp_bridge else '')
                    return reply, None, None
            except rpc.RpcError as failure:
                if failure.code == 'timeout':
                    raise ApiError(504, 'the environment did not answer in time', 'timeout') from None
                if failure.code in REFUSALS:
                    raise ApiError(*REFUSALS[failure.code], str(failure)) from None
                kind, status = classify(str(failure))
                raise ApiError(status, str(failure), kind) from None
            except OSError as failure:
                # The daemon is down or its socket is gone: the environment's fault, and a reason to
                # try another one. It is not put on hold for that: a daemon that is back a second
                # later (a restart) must be used again at once, and one that stays away fails fast.
                raise ApiError(503, 'environment %s cannot be reached (%s)' % (env.name, failure), 'environment_unreachable') from None
            except asyncio.TimeoutError:
                raise ApiError(504, 'the environment did not answer in time', 'timeout') from None
        except asyncio.CancelledError:
            # The caller went away mid-answer: stop the agent too, so no quota is spent on it.
            if active_run_id[0]:
                await asyncio.shield(self._cancel(env, active_run_id[0]))
            raise
        except ApiError as problem:
            if problem.kind == 'agent_tool_use' and active_run_id[0]:
                await asyncio.shield(self._cancel(env, active_run_id[0]))
            return None, problem, {'shown': shown[0], 'items': active_parser[0].abandon() if active_parser[0] is not None else []}

    async def watch(self):
        """Now and then ask environments that lack a sign-in whether that has been fixed.

        It wakes every second, so a changed interval (or configuration) is honoured without a request
        having to arrive first."""
        probed = time.monotonic()
        while True:
            await asyncio.sleep(1)
            try:
                self.refresh()
                interval = self.config.get('probe_seconds') or 0
                if interval <= 0 or time.monotonic() - probed < interval:
                    continue
                probed = time.monotonic()
                for env in list(self.pool.envs.values()):
                    if env.state == 'needs_login':
                        try:
                            state = await (await env.connect()).call('status', {'auth': True}, timeout=300)
                            if (state or {}).get('auth', {}).get('signed_in') is True:
                                env.state, env.reason = 'idle', ''
                                log('gateway', 'environment %s is signed in again' % env.name)
                        except (rpc.RpcError, OSError, asyncio.TimeoutError):
                            env.forget()
            except Exception as failure:
                log('gateway', 'watch: %s' % failure)

    def status(self):
        return {'service': 'antigravity-gateway %s' % VERSION, 'uptime': int(time.time() - self.started),
                'listen': self.config['listen'], 'strategy': self.config['strategy'], 'requests_served': self.served,
                'requests_failed': self.failed, 'environments': [env.describe() for env in self.pool.envs.values()]}


class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    server_version = 'antigravity-gateway'
    gateway = None
    loop = None
    pinned = None      # set by the vm2api adapter: the one environment a request has to run on

    def log_message(self, format, *args):  # noqa: A002 - signature fixed by the base class
        pass

    def log_request(self, code='-', size='-'):
        # Never the query string: Gemini clients may carry the API key there.
        log('gateway', '%s %s -> %s' % (self.command, self.path.split('?')[0], code))

    def _key(self, query):
        header = self.headers.get('Authorization') or ''
        if header.lower().startswith('bearer '):
            return header[7:].strip()
        return self.headers.get('x-api-key') or self.headers.get('x-goog-api-key') or (query.get('key') or [''])[0]

    @staticmethod
    def _json(status, body):
        data = json.dumps(body, ensure_ascii=False).encode()
        return status, [('Content-Type', 'application/json'), ('Content-Length', str(len(data))), ('Cache-Control', 'no-store')], data

    def _send(self, status, head, data):
        self.answered = True
        self.send_response(status)
        for name, value in head:
            self.send_header(name, value)
        self.end_headers()
        if data:
            self.wfile.write(data)
            self.wfile.flush()

    def _fail(self, problem, module=None):
        status, body = module.error(problem) if module else (problem.status, {'error': {'message': str(problem), 'type': problem.kind}})
        return self._send(*self._json(status, body))

    def _body(self):
        if 'chunked' in (self.headers.get('Transfer-Encoding') or '').lower():
            data = b''
            while True:
                size = int(self.rfile.readline().split(b';')[0].strip() or b'0', 16)
                if size == 0:
                    while self.rfile.readline().strip():
                        pass
                    break
                data += self.rfile.read(size)
                self.rfile.read(2)
                if len(data) > self.gateway.config['max_body']:
                    raise ApiError(413, 'request body is too large', 'request_too_large')
            return data
        length = int(self.headers.get('Content-Length') or 0)
        if length > self.gateway.config['max_body']:
            raise ApiError(413, 'request body is too large', 'request_too_large')
        return self.rfile.read(length) if length > 0 else b''

    def _discard(self):
        """Throw away the body of a request that will be refused; beyond a small bound, just hang up."""
        try:
            length = int(self.headers.get('Content-Length') or 0)
        except ValueError:
            length = 0
        if 'chunked' in (self.headers.get('Transfer-Encoding') or '').lower() or length > 1024 * 1024:
            self.close_connection = True
            return b''
        remaining = length
        while remaining > 0:
            chunk = self.rfile.read(min(65536, remaining))
            if not chunk:
                break
            remaining -= len(chunk)
        return b''

    def _route(self, path):
        gemini = protocols.GEMINI.match(path)
        if gemini:
            return protocols.gemini, {'mode': GEMINI_MODES[gemini.group(2)], 'model': gemini.group(1)}
        if self.command == 'GET' and path == '/v1/models':
            # Both OpenAI and Anthropic clients list models here; they differ by the header they send.
            return (protocols.anthropic if 'x-api-key' in self.headers else protocols.openai_chat), {'mode': 'models'}
        for method, pattern, module, *rest in protocols.ROUTES:
            if pattern == path and method == self.command:
                return module, {'mode': rest[0] if rest else 'chat'}
        raise ApiError(404, 'unknown endpoint %s' % path, 'not_found_error')

    def _start(self, request, emit, live=False):
        async def wrapped():
            try:
                return await self.gateway.run(request, emit, live, only=self.pinned)
            finally:
                emit('end', None)
        return asyncio.run_coroutine_threadsafe(wrapped(), self.loop)

    def _peer_gone(self):
        """True once the caller closed its side; nothing is consumed while looking."""
        try:
            return self.connection.recv(1, socket.MSG_PEEK | socket.MSG_DONTWAIT) == b''
        except BlockingIOError:
            return False
        except OSError:
            return True

    def _stream(self, stream, request, content_type='text/event-stream'):
        self.close_connection = True
        self.answered = True
        self.send_response(200)
        for name, value in (('Content-Type', content_type), ('Cache-Control', 'no-cache'), ('Connection', 'close')):
            self.send_header(name, value)
        self.end_headers()
        inbox = queue.Queue()
        future = self._start(request, lambda kind, value: self.loop.call_soon_threadsafe(inbox.put_nowait, (kind, value)), live=True)
        try:
            self.wfile.write(stream.start())
            self.wfile.flush()
            while True:
                try:
                    item = inbox.get(timeout=0.5)
                except queue.Empty:
                    # A caller that hangs up before the first token would otherwise never be noticed.
                    if self._peer_gone():
                        future.cancel()
                        return
                    continue
                if item[0] == 'end':
                    break
                data = stream.event(*item)
                if data:
                    self.wfile.write(data)
                    self.wfile.flush()
            try:
                self.wfile.write(stream.end(future.result()))
            except futures.CancelledError:
                # Stopped from outside, by the vm2api adapter's cancel: the agent has been told to stop.
                return
        except ApiError as problem:
            self.wfile.write(stream.error(problem))
        except (BrokenPipeError, ConnectionResetError):
            future.cancel()
        except Exception as failure:
            future.cancel()
            log('gateway', 'stream: %s: %s' % (type(failure).__name__, failure))
            self.wfile.write(stream.error(ApiError(500, 'internal gateway error', 'api_error')))
        self.wfile.flush()

    def _handle(self):
        url = urlsplit(self.path)
        query = parse_qs(url.query)
        if url.path == '/healthz':
            return self._send(*self._json(200, {'status': 'ok'}))
        module = None
        raw = b''
        try:
            authorized = self.gateway.authorized(self._key(query))
            if self.command == 'POST':
                # Read the body before answering, even with a refusal: bytes left behind would be
                # parsed as the next request on this keep-alive connection.
                raw = self._body() if authorized else self._discard()
            if not authorized:
                raise ApiError(401, 'a valid API key is required', 'authentication_error')
            self.gateway.refresh()
            if url.path == '/admin/status' and self.command == 'GET':
                return self._send(*self._json(200, self.gateway.status()))
            module, params = self._route(url.path)
            if params.get('mode') == 'models':
                return self._send(*self._json(200, module.models(self.gateway.catalogue())))
            request, options = module.parse(json.loads(raw or b'{}') if self.command == 'POST' else {}, params, query)
            if params.get('mode') == 'count':
                return self._send(*self._json(200, module.count(request)))
        except ApiError as problem:
            return self._fail(problem, module)
        except (ValueError, TypeError, KeyError, AttributeError, IndexError) as problem:
            return self._fail(ApiError(400, 'malformed request: %s' % problem, 'invalid_request_error'), module)
        if options.get('stream'):
            if module is protocols.gemini and not options.get('sse'):
                return self._stream(module.Stream(request, request['model'], options), request, 'application/json')
            return self._stream(module.Stream(request, request['model'], options), request)
        try:
            result = self._start(request, lambda kind, value: None).result()
        except ApiError as problem:
            return self._fail(problem, module)
        return self._send(*self._json(200, module.reply(result, request, request['model'], options)))

    def _dispatch(self):
        self.answered = False
        try:
            self._handle()
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as failure:
            # Anything unexpected: say so to the caller instead of leaving it waiting.
            log('gateway', '%s %s: %s: %s' % (self.command, self.path.split('?')[0], type(failure).__name__, failure))
            if not self.answered:
                try:
                    self._send(*self._json(500, {'error': {'message': 'internal gateway error', 'type': 'api_error'}}))
                except OSError:
                    pass

    do_GET = _dispatch
    do_POST = _dispatch


def main():
    async def serve():
        gateway = Gateway()
        Handler.gateway, Handler.loop = gateway, asyncio.get_running_loop()
        host, _, port = gateway.config['listen'].rpartition(':')
        if host not in LOOPBACK:
            raise ValueError('refusing to listen on %r: the gateway stays on loopback' % host)
        server = ThreadingHTTPServer((host, int(port)), Handler)
        server.daemon_threads = True
        threading.Thread(target=server.serve_forever, kwargs={'poll_interval': 0.5}, daemon=True).start()
        log('gateway', 'listening on %s' % gateway.config['listen'])
        # This gateway also answers vm2api as its Gemini host, unless the configuration turns that off
        # with "vm2api": false (a configuration written before the option existed has no such key).
        if gateway.config.get('vm2api') is not False:
            await vmhost.serve(gateway, Handler)
        await gateway.watch()

    try:
        asyncio.run(serve())
    except KeyboardInterrupt:
        pass
    except (OSError, ValueError) as problem:
        log('gateway', 'refusing to run: %s' % problem)
        raise SystemExit(1)
