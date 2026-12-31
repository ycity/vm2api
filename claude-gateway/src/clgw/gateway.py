"""Front gateway (`claude-gateway.service`): serves Anthropic Messages (`/v1/messages`,
`/v1/messages/count_tokens`), OpenAI Responses (`/v1/responses`), and OpenAI Chat Completions
(`/v1/chat/completions`) on `127.0.0.1:8793`.

Runs under `claude-gw` (unprivileged): can connect only to each environment's `env.sock` and the
root-only `hostadmin.sock`; cannot read any environment's `~/.claude` credentials or proxy URL."""
import asyncio
import hashlib
import hmac
import json
import os
import queue
import signal
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlsplit

from . import VERSION, protocols, rpc
from .api import ApiError, new_id
from .common import ADMIN_SOCK, ETC, GATEWAY_PORT, check_name, env_sock, load_registry, log

CONFIG = os.environ.get('CLGW_GATEWAY_CONFIG') or str(ETC / 'gateway.json')
DEFAULT_OPUS_REASONING_RULE = (
    "Think in English. Reply in the same language as the user's latest message "
    "unless a specific language or output format is explicitly requested."
)
DEFAULTS = {
    'listen': '127.0.0.1:%d' % GATEWAY_PORT,
    'strategy': 'sticky',
    'queue_seconds': 180,
    'request_seconds': 660,
    'cooldown_seconds': 300,
    'offline_seconds': 120,
    'failure_limit': 3,
    'max_body': 64 * 1024 * 1024,
    'opus_append_instruction': DEFAULT_OPUS_REASONING_RULE,
}
LOOPBACK = ('127.0.0.1', '::1', 'localhost')


def read_config(path=None):
    cfg_path = path or os.environ.get('CLGW_GATEWAY_CONFIG') or CONFIG
    with open(cfg_path, 'r', encoding='utf-8') as fh:
        raw = json.load(fh)
    merged = dict(DEFAULTS)
    merged.update({k: v for k, v in raw.items() if v is not None})
    if not merged.get('api_keys'):
        raise ValueError('%s has no api_keys' % cfg_path)
    return merged


class Environment:
    def __init__(self, name, sock_path, limit=3, enabled=True):
        self.name = name
        self.path = str(sock_path)
        self.enabled = bool(enabled)
        self.capacity = max(1, int(limit))
        self.seats = self.capacity
        self._limit = None
        self.state = 'idle'
        self.until = 0.0
        self.reason = ''
        self.client = None
        self.in_flight = 0
        self.requests = 0
        self.failed = 0
        self.streak = 0
        self.rate_limits = {}

    @property
    def limit(self):
        if self._limit is None:
            self._limit = asyncio.Semaphore(self.capacity)
            self.seats = self.capacity
        return self._limit

    def resize(self, limit):
        self.capacity = max(1, int(limit))
        if self.in_flight == 0 and self.seats != self.capacity:
            self._limit = None
            self.seats = self.capacity

    def available(self):
        if self.state in ('cooldown', 'offline') and time.time() >= self.until:
            self.state, self.reason = 'idle', ''
        return self.enabled and self.state == 'idle'

    def hold(self, state, seconds, reason):
        self.state, self.until, self.reason = state, time.time() + seconds, str(reason)[:300]

    def forget(self):
        if self.client is not None:
            self.client.close()
        self.client = None

    async def connect(self):
        if self.client is not None and self.client.closed():
            self.forget()
        if self.client is None:
            self.client = await rpc.Client.connect(self.path, timeout=10)
        return self.client

    def describe(self):
        return {
            'name': self.name,
            'state': self.state,
            'reason': self.reason,
            'enabled': self.enabled,
            'in_flight': self.in_flight,
            'capacity': self.capacity,
            'requests': self.requests,
            'failed': self.failed,
            'rate_limits': dict(self.rate_limits),
        }


class Pool:
    def __init__(self):
        self.envs = {}
        self.round = 0

    def sync(self, config, registry):
        wanted = {}
        for name, entry in (registry.get('envs') or {}).items():
            wanted[name] = [str(env_sock(name)), entry.get('max_workers') or 3, entry.get('enabled', True)]
        for name, extra in (config.get('environments') or {}).items():
            if name not in wanted:
                wanted[name] = [extra.get('socket'), extra.get('max_workers') or 3, extra.get('enabled', True)]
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
        for name, (sock, limit, enabled) in wanted.items():
            if name not in self.envs:
                self.envs[name] = Environment(name, sock, limit, enabled)
            else:
                self.envs[name].path = str(sock)
            self.envs[name].enabled = bool(enabled and sock)
            self.envs[name].resize(limit)

    def _pick(self, ready, strategy, key):
        if strategy == 'round-robin':
            free = sorted((e for e in ready if not e.limit.locked()), key=lambda e: e.name)
            self.round += 1
            return free[self.round % len(free)] if free else None
        if strategy == 'least-load' or not key:
            return min(ready, key=lambda e: (e.limit.locked(), e.in_flight))
        target = max(ready, key=lambda e: hashlib.blake2b(('%s\0%s' % (key, e.name)).encode(), digest_size=16).digest())
        if target.limit.locked():
            return min((e for e in ready if not e.limit.locked()), key=lambda e: e.in_flight, default=target)
        return target

    async def acquire(self, key, config, only=None, skip=frozenset()):
        started = time.monotonic()
        if only is not None:
            env = self.envs.get(only)
            if env is None:
                raise ApiError(503, 'environment %s is not configured' % only, 'environment_unavailable')
            await asyncio.wait_for(env.limit.acquire(), timeout=max(5, config.get('queue_seconds', 180)))
            env.in_flight += 1
            env.requests += 1
            return env
        while True:
            ready = [e for e in self.envs.values() if e.available() and e.name not in skip]
            if not ready:
                raise ApiError(503, 'no claude environment is available', 'no_environment_available')
            target = self._pick(ready, config.get('strategy', 'sticky'), key)
            if target is not None and not target.limit.locked():
                await target.limit.acquire()
                target.in_flight += 1
                target.requests += 1
                return target
            if time.monotonic() - started >= config.get('queue_seconds', 180):
                raise ApiError(429, 'every claude environment is busy', 'rate_limit_exceeded')
            await asyncio.sleep(0.1)

    def release(self, env, failed=False, cooldown=0, reason=''):
        env.in_flight -= 1
        env.limit.release()
        if env.in_flight == 0 and env.seats != env.capacity:
            env._limit = None
            env.seats = env.capacity
        if not failed:
            env.streak = 0
        else:
            env.failed += 1
            env.streak += 1
            if cooldown > 0:
                env.hold('cooldown', cooldown, reason)


class Gateway:
    def __init__(self, config, loop, registry_loader=load_registry):
        self.config = config
        self.loop = loop
        self.registry_loader = registry_loader
        self.pool = Pool()
        self.http_server = None
        self.http_thread = None
        self.sync_pool()

    def sync_pool(self):
        self.pool.sync(self.config, self.registry_loader())

    async def call_env(self, env_name, op, params=None, on_event=None, timeout=60):
        env = self.pool.envs.get(env_name)
        if env is None:
            self.sync_pool()
            env = self.pool.envs.get(env_name)
        if env is None:
            raise ApiError(503, 'environment %s is not configured' % env_name, 'environment_unavailable')
        for attempt in range(2):
            try:
                client = await env.connect()
                return await client.call(op, params or {}, on_event=on_event, timeout=timeout)
            except (OSError, asyncio.TimeoutError) as err:
                env.forget()
                if attempt == 0 and op != 'run':
                    continue
                raise ApiError(503, 'environment %s unreachable: %s' % (env_name, err), 'environment_unreachable') from None
            except rpc.RpcError as err:
                if err.code == 'not-sent' and attempt == 0:
                    env.forget()
                    continue
                raise

    async def run_pooled(self, parsed_req, on_event=None, only=None):
        self.sync_pool()
        env = await self.pool.acquire(parsed_req.get('session_key'), self.config, only=only)
        append_sp = parsed_req.get('append_system_prompt')
        rule = str(self.config.get('opus_append_instruction') or '').strip()
        if rule and 'opus' in str(parsed_req.get('model') or '').lower():
            sys_text = str(parsed_req.get('system_prompt') or '')
            app_text = str(append_sp or '')
            if rule not in sys_text and rule not in app_text:
                append_sp = (app_text + '\n\n' + rule) if app_text.strip() else rule
        run_params = {
            'run_id': new_id('run'),
            'session_key': parsed_req['session_key'],
            'model': parsed_req['model'],
            'effort': parsed_req['effort'],
            'thinking': parsed_req['thinking'],
            'system_prompt': parsed_req['system_prompt'],
            'append_system_prompt': append_sp,
            'tools': parsed_req['tools'],
            'tool_aliases': parsed_req['tool_aliases'],
            'messages': parsed_req['messages'],
            'prefix_hashes': parsed_req['prefix_hashes'],
            'trailing_tool_outputs': parsed_req['trailing_tool_outputs'],
            'trailing_user_blocks': parsed_req['trailing_user_blocks'],
            'timeout': int(self.config.get('request_seconds', 660)),
        }
        failed = False
        cooldown = 0
        reason = ''
        try:
            result = await self.call_env(env.name, 'run', run_params, on_event=on_event,
                                         timeout=int(self.config.get('request_seconds', 660)) + 30)
            if isinstance(result, dict) and result.get('rate_limits'):
                env.rate_limits.update(result['rate_limits'])
            if isinstance(result, dict) and result.get('stop_reason') == 'error':
                err = result.get('error') or {'status': 502, 'code': 'claude_turn_failed', 'message': 'turn failed'}
                status = int(err.get('status') or 502)
                if status == 429:
                    failed, cooldown, reason = True, int(self.config.get('cooldown_seconds', 300)), err.get('message', '')
                raise ApiError(status, err.get('message', 'turn failed'), err.get('code', 'claude_turn_failed'))
            return result
        except ApiError:
            raise
        except Exception as err:
            failed, reason = True, str(err)
            raise ApiError(502, str(err)[:300], 'claude_error') from None
        finally:
            self.pool.release(env, failed=failed, cooldown=cooldown, reason=reason)

    def call_hostadmin(self, req, timeout=60):
        raw = (json.dumps(req, ensure_ascii=False) + '\n').encode('utf-8')
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        s.settimeout(timeout)
        try:
            s.connect(str(ADMIN_SOCK))
            s.sendall(raw)
            s.shutdown(socket.SHUT_WR)
            chunks = []
            while True:
                data = s.recv(65536)
                if not data:
                    break
                chunks.append(data)
        except OSError as err:
            raise ApiError(503, 'hostadmin unreachable: %s' % err, 'hostadmin_unreachable') from None
        finally:
            s.close()
        try:
            reply = json.loads(b''.join(chunks).decode('utf-8'))
        except ValueError:
            raise ApiError(502, 'invalid hostadmin reply', 'hostadmin_error') from None
        if not reply.get('ok'):
            raise ApiError(400, str(reply.get('error') or 'hostadmin operation failed'), 'hostadmin_error')
        return reply.get('result')

    def _check_api_key(self, headers):
        auth = str(headers.get('Authorization') or '')
        supplied = auth[7:].strip() if auth.lower().startswith('bearer ') else str(headers.get('x-api-key') or '').strip()
        if not supplied:
            return False
        return any(hmac.compare_digest(supplied, str(k)) for k in (self.config.get('api_keys') or []))

    def start_http(self):
        host, _, port_str = str(self.config.get('listen') or ('127.0.0.1:%d' % GATEWAY_PORT)).rpartition(':')
        if host not in LOOPBACK:
            raise ValueError('refusing to bind non-loopback address: %s' % host)
        port = int(port_str)
        gw = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'

            def log_message(self, _fmt, *_args):
                pass

            def _send_json(self, status, payload, extra_headers=None):
                raw = json.dumps(payload, ensure_ascii=False).encode('utf-8')
                self.send_response(status)
                self.send_header('Content-Type', 'application/json; charset=utf-8')
                self.send_header('Content-Length', str(len(raw)))
                for hk, hv in (extra_headers or {}).items():
                    self.send_header(str(hk), str(hv))
                self.send_header('Connection', 'close')
                self.end_headers()
                self.wfile.write(raw)

            def _rate_limit_headers(self, rate_limits):
                out = {}
                if not isinstance(rate_limits, dict):
                    return out
                w5 = rate_limits.get('five_hour') or rate_limits.get('5h')
                if isinstance(w5, dict):
                    if w5.get('utilization') is not None:
                        out['anthropic-ratelimit-unified-5h-utilization'] = str(w5['utilization'])
                    if w5.get('resetsAt') is not None:
                        out['anthropic-ratelimit-unified-5h-reset'] = str(w5['resetsAt'])
                    if w5.get('status'):
                        out['anthropic-ratelimit-unified-5h-status'] = str(w5['status'])
                w7 = rate_limits.get('seven_day') or rate_limits.get('7d')
                if isinstance(w7, dict):
                    if w7.get('utilization') is not None:
                        out['anthropic-ratelimit-unified-7d-utilization'] = str(w7['utilization'])
                    if w7.get('resetsAt') is not None:
                        out['anthropic-ratelimit-unified-7d-reset'] = str(w7['resetsAt'])
                    if w7.get('status'):
                        out['anthropic-ratelimit-unified-7d-status'] = str(w7['status'])
                return out

            def _parse_account_path(self, path):
                prefix = '/internal/v1/accounts/'
                if not path.startswith(prefix):
                    return None, None
                rest = path[len(prefix):]
                parts = [unquote(p) for p in rest.split('/') if p]
                if not parts:
                    return None, None
                try:
                    name = check_name(parts[0])
                except ValueError as err:
                    raise ApiError(400, str(err), 'invalid_account_name') from None
                sub = '/'.join(parts[1:]) if len(parts) > 1 else ''
                return name, sub

            def _read_json(self):
                length = int(self.headers.get('Content-Length') or 0)
                if length > int(gw.config.get('max_body', 64 * 1024 * 1024)):
                    raise ApiError(413, 'request body too large', 'body_too_large')
                raw = self.rfile.read(length) if length > 0 else b'{}'
                try:
                    return json.loads(raw.decode('utf-8'))
                except ValueError:
                    raise ApiError(400, 'invalid JSON body', 'invalid_request_error') from None

            def _handle_model_turn(self, proto, only=None):
                if not gw._check_api_key(self.headers):
                    self._send_json(401, {'error': {'type': 'authentication_error', 'message': 'invalid API key'}})
                    return
                try:
                    body = self._read_json()
                    parsed = proto.parse(body, headers=dict(self.headers))
                    if not parsed['stream']:
                        result = asyncio.run_coroutine_threadsafe(
                            gw.run_pooled(parsed, only=only), gw.loop
                        ).result(timeout=690)
                        rl_hdrs = self._rate_limit_headers((result or {}).get('rate_limits'))
                        self._send_json(200, proto.format_json(parsed, result), extra_headers=rl_hdrs)
                        return
                    ev_q = queue.Queue()
                    emitter = proto.StreamEmitter(parsed)

                    async def _drive():
                        try:
                            res = await gw.run_pooled(parsed, on_event=lambda e: ev_q.put(('event', e)), only=only)
                            ev_q.put(('done', res))
                        except Exception as exc:
                            ev_q.put(('exc', exc))

                    asyncio.run_coroutine_threadsafe(_drive(), gw.loop)
                    headers_sent = False

                    def start_sse(extra_headers=None):
                        nonlocal headers_sent
                        if headers_sent:
                            return
                        headers_sent = True
                        self.send_response(200)
                        self.send_header('Content-Type', 'text/event-stream; charset=utf-8')
                        self.send_header('Cache-Control', 'no-cache')
                        for hk, hv in (extra_headers or {}).items():
                            self.send_header(str(hk), str(hv))
                        self.send_header('Connection', 'close')
                        self.end_headers()
                        if hasattr(emitter, 'start_frames'):
                            for f in emitter.start_frames():
                                self.wfile.write(f)
                            self.wfile.flush()

                    while True:
                        kind, payload = ev_q.get()
                        if kind == 'event':
                            if payload.get('type') in ('stream_event', 'text_delta', 'thinking_delta', 'tool_call'):
                                frames = emitter.on_event(payload)
                                if frames:
                                    start_sse()
                                    for f in frames:
                                        self.wfile.write(f)
                                    self.wfile.flush()
                        elif kind == 'done':
                            rl_hdrs = self._rate_limit_headers((payload or {}).get('rate_limits'))
                            start_sse(extra_headers=rl_hdrs)
                            for f in emitter.finish(payload or {}):
                                self.wfile.write(f)
                            self.wfile.flush()
                            return
                        elif kind == 'exc':
                            if not headers_sent:
                                raise payload
                            return
                except ApiError as err:
                    self._send_json(err.status, {'error': {'type': err.kind, 'code': err.kind, 'message': err.message}})
                except Exception as err:
                    self._send_json(500, {'error': {'type': 'api_error', 'message': str(err)[:300]}})

            def do_GET(self):
                path = urlsplit(self.path).path
                if path == '/health':
                    self._send_json(200, {'ok': True, 'service': 'claude-gateway', 'version': VERSION})
                    return
                if not gw._check_api_key(self.headers):
                    self._send_json(401, {'error': {'type': 'authentication_error', 'message': 'invalid API key'}})
                    return
                try:
                    if path == '/internal/v1/health':
                        gw.sync_pool()
                        self._send_json(200, {
                            'ok': True,
                            'service': 'claude-gateway',
                            'engine': 'claude-host',
                            'version': VERSION,
                            'environments': [e.describe() for e in gw.pool.envs.values()],
                        })
                        return
                    acc_name, acc_sub = self._parse_account_path(path)
                    if acc_name is not None and acc_sub == 'health':
                        gw.sync_pool()
                        reg_entry = (gw.registry_loader().get('envs') or {}).get(acc_name)
                        if reg_entry is None:
                            self._send_json(404, {'ok': False, 'ready': False, 'healthy': False, 'error': 'account_not_found'})
                            return
                        try:
                            st = asyncio.run_coroutine_threadsafe(
                                gw.call_env(acc_name, 'status', {'auth': True}, timeout=20), gw.loop
                            ).result(timeout=25)
                            rt = st.get('runtime') or {}
                            self._send_json(200, {
                                'ok': True,
                                'ready': True,
                                'healthy': True,
                                'engine': 'claude-host',
                                'software_version': rt.get('version') or '',
                                'version': rt.get('version') or '',
                                'hostname': st.get('hostname') or reg_entry.get('hostname') or '',
                                'mac_address': reg_entry.get('mac_address') or '',
                                'runtime_mode': reg_entry.get('runtime_mode') or 'docker',
                                'active_slots': st.get('active_slots', 0),
                                'busy_slots': st.get('busy_slots', 0),
                                'max_workers': st.get('max_workers', reg_entry.get('max_workers', 3)),
                                'auth': st.get('auth') or {},
                                'rate_limits': st.get('rate_limits') or {},
                            })
                        except Exception as err:
                            self._send_json(503, {'ok': False, 'ready': False, 'healthy': False, 'error': str(err)[:300]})
                        return
                except ApiError as err:
                    self._send_json(err.status, {'ok': False, 'error': {'type': err.kind, 'message': err.message}})
                    return
                if path == '/admin/status':
                    gw.sync_pool()
                    self._send_json(200, {
                        'service': 'claude-gateway',
                        'version': VERSION,
                        'environments': [e.describe() for e in gw.pool.envs.values()],
                    })
                    return
                if path == '/v1/models':
                    gw.sync_pool()
                    models = []
                    for e in list(gw.pool.envs.values()):
                        if not e.enabled:
                            continue
                        try:
                            res = asyncio.run_coroutine_threadsafe(
                                gw.call_env(e.name, 'models', {}, timeout=25), gw.loop
                            ).result(timeout=30)
                            for m in (res.get('data') or []):
                                mid = m.get('id') or m.get('model')
                                if mid:
                                    models.append({'id': mid, 'object': 'model', 'owned_by': 'anthropic'})
                            if models:
                                break
                        except Exception:
                            continue
                    self._send_json(200, {'object': 'list', 'data': models})
                    return
                self._send_json(404, {'error': {'type': 'not_found', 'message': 'unknown path: ' + path}})

            def do_PUT(self):
                path = urlsplit(self.path).path
                if not gw._check_api_key(self.headers):
                    self._send_json(401, {'error': {'type': 'authentication_error', 'message': 'invalid API key'}})
                    return
                try:
                    acc_name, acc_sub = self._parse_account_path(path)
                    if acc_name is None:
                        self._send_json(404, {'error': {'type': 'not_found', 'message': 'unknown path: ' + path}})
                        return
                    body = self._read_json()
                    if acc_sub == '':
                        res = gw.call_hostadmin({
                            'op': 'ensure',
                            'name': acc_name,
                            'proxy_url': body.get('proxy_url'),
                            'max_workers': body.get('max_workers') or body.get('max_concurrency'),
                            'memory_max': body.get('memory_max'),
                            'cpu_quota': body.get('cpu_quota'),
                            'timezone': body.get('timezone'),
                            'credentials': body.get('credentials'),
                            'enabled': body.get('enabled', True),
                            'allow_direct': bool(body.get('allow_direct', False)),
                        })
                        gw.sync_pool()
                        if body.get('credentials'):
                            try:
                                asyncio.run_coroutine_threadsafe(
                                    gw.call_env(acc_name, 'reset_workers', {}, timeout=10), gw.loop
                                ).result(timeout=12)
                            except Exception:
                                pass
                        self._send_json(200, {'ok': True, 'engine': 'claude-host', 'account': res})
                        return
                    if acc_sub == 'credentials':
                        creds = body.get('credentials') if isinstance(body.get('credentials'), dict) else body
                        gw.call_hostadmin({'op': 'sync_credentials', 'name': acc_name, 'credentials': creds})
                        try:
                            asyncio.run_coroutine_threadsafe(
                                gw.call_env(acc_name, 'reset_workers', {}, timeout=10), gw.loop
                            ).result(timeout=12)
                        except Exception:
                            pass
                        self._send_json(200, {'ok': True, 'name': acc_name})
                        return
                    self._send_json(404, {'error': {'type': 'not_found', 'message': 'unknown path: ' + path}})
                except ApiError as err:
                    self._send_json(err.status, {'ok': False, 'error': {'type': err.kind, 'message': err.message}})
                except Exception as err:
                    self._send_json(500, {'ok': False, 'error': {'type': 'api_error', 'message': str(err)[:300]}})

            def do_DELETE(self):
                path = urlsplit(self.path).path
                if not gw._check_api_key(self.headers):
                    self._send_json(401, {'error': {'type': 'authentication_error', 'message': 'invalid API key'}})
                    return
                try:
                    acc_name, acc_sub = self._parse_account_path(path)
                    if acc_name is None:
                        self._send_json(404, {'error': {'type': 'not_found', 'message': 'unknown path: ' + path}})
                        return
                    if acc_sub == '':
                        gw.call_hostadmin({'op': 'remove', 'name': acc_name})
                        gw.sync_pool()
                        self._send_json(200, {'ok': True, 'action': 'absent', 'name': acc_name})
                        return
                    if acc_sub == 'credentials':
                        gw.call_hostadmin({'op': 'wipe_credentials', 'name': acc_name})
                        try:
                            asyncio.run_coroutine_threadsafe(
                                gw.call_env(acc_name, 'reset_workers', {}, timeout=10), gw.loop
                            ).result(timeout=12)
                        except Exception:
                            pass
                        self._send_json(200, {'ok': True, 'name': acc_name})
                        return
                    self._send_json(404, {'error': {'type': 'not_found', 'message': 'unknown path: ' + path}})
                except ApiError as err:
                    self._send_json(err.status, {'ok': False, 'error': {'type': err.kind, 'message': err.message}})
                except Exception as err:
                    self._send_json(500, {'ok': False, 'error': {'type': 'api_error', 'message': str(err)[:300]}})

            def do_POST(self):
                path = urlsplit(self.path).path
                if path.startswith('/internal/v1/accounts/'):
                    if not gw._check_api_key(self.headers):
                        self._send_json(401, {'error': {'type': 'authentication_error', 'message': 'invalid API key'}})
                        return
                    try:
                        acc_name, acc_sub = self._parse_account_path(path)
                        if acc_sub == 'messages':
                            self._handle_model_turn(protocols.anthropic, only=acc_name)
                            return
                        if acc_sub == 'stop':
                            gw.call_hostadmin({'op': 'disable', 'name': acc_name})
                            gw.sync_pool()
                            self._send_json(200, {'ok': True, 'action': 'stopped', 'name': acc_name})
                            return
                        if acc_sub == 'reload':
                            body = self._read_json()
                            res = gw.call_hostadmin({
                                'op': 'ensure',
                                'name': acc_name,
                                'proxy_url': body.get('proxy_url'),
                                'max_workers': body.get('max_workers') or body.get('max_concurrency'),
                                'timezone': body.get('timezone'),
                                'credentials': body.get('credentials'),
                                'enabled': True,
                                'allow_direct': bool(body.get('allow_direct', False)),
                            })
                            if body.get('restart'):
                                gw.call_hostadmin({'op': 'restart', 'name': acc_name})
                            gw.sync_pool()
                            self._send_json(200, {'ok': True, 'action': 'reloaded', 'account': res})
                            return
                        self._send_json(404, {'error': {'type': 'not_found', 'message': 'unknown path: ' + path}})
                    except ApiError as err:
                        self._send_json(err.status, {'ok': False, 'error': {'type': err.kind, 'message': err.message}})
                    except Exception as err:
                        self._send_json(500, {'ok': False, 'error': {'type': 'api_error', 'message': str(err)[:300]}})
                    return
                if path == '/v1/messages':
                    self._handle_model_turn(protocols.anthropic)
                elif path == '/v1/messages/count_tokens':
                    if not gw._check_api_key(self.headers):
                        self._send_json(401, {'error': {'type': 'authentication_error', 'message': 'invalid API key'}})
                        return
                    try:
                        body = self._read_json()
                        self._send_json(200, protocols.anthropic.count_tokens(body, headers=dict(self.headers)))
                    except ApiError as err:
                        self._send_json(err.status, {'error': {'type': err.kind, 'message': err.message}})
                elif path == '/v1/responses':
                    self._handle_model_turn(protocols.openai_responses)
                elif path == '/v1/chat/completions':
                    self._handle_model_turn(protocols.openai_chat)
                else:
                    self._send_json(404, {'error': {'type': 'not_found', 'message': 'unknown path: ' + path}})

        self.http_server = ThreadingHTTPServer((host, port), Handler)
        self.http_server.daemon_threads = True
        self.http_thread = threading.Thread(target=self.http_server.serve_forever, name='clgw-http', daemon=True)
        self.http_thread.start()
        log('gateway', 'listening on http://%s:%d' % (host, self.http_server.server_address[1]))

    def stop(self):
        for env in list(self.pool.envs.values()):
            env.forget()
        if self.http_server is not None:
            self.http_server.shutdown()
            self.http_server.server_close()


async def _serve():
    config = read_config()
    loop = asyncio.get_running_loop()
    gw = Gateway(config, loop)
    gw.start_http()
    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    try:
        await stop.wait()
    finally:
        gw.stop()


def main():
    asyncio.run(_serve())
