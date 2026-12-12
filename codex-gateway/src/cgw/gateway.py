"""Front gateway (`codex-gateway.service`): serves direct OpenAI/Anthropic APIs on 127.0.0.1:8792
and hosts the vm2api Codex ABI 2 shared-kernel adapter (`vmhost.py`).

Runs under `codex-gw` (unprivileged): can connect only to each environment's `env.sock` and the
root-only `hostadmin.sock`; cannot read any environment's `$CODEX_HOME/auth.json` or proxy URL."""
import asyncio
import hashlib
import hmac
import json
import os
import queue
import signal
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

from . import VERSION, protocols, rpc, vmhost
from .api import ApiError, new_id
from .common import ETC, GATEWAY_PORT, env_sock, load_registry, log

CONFIG = os.environ.get('CGW_GATEWAY_CONFIG') or str(ETC / 'gateway.json')
DEFAULTS = {
    'listen': '127.0.0.1:%d' % GATEWAY_PORT,
    'strategy': 'sticky',
    'queue_seconds': 180,
    'request_seconds': 660,
    'cooldown_seconds': 300,
    'offline_seconds': 120,
    'failure_limit': 3,
    'max_body': 64 * 1024 * 1024,
    'vm2api': {'enabled': True},
}
LOOPBACK = ('127.0.0.1', '::1', 'localhost')


def read_config(path=None):
    cfg_path = path or os.environ.get('CGW_GATEWAY_CONFIG') or CONFIG
    with open(cfg_path, 'r', encoding='utf-8') as fh:
        raw = json.load(fh)
    merged = dict(DEFAULTS)
    merged.update({k: v for k, v in raw.items() if v is not None})
    if not merged.get('api_keys'):
        raise ValueError('%s has no api_keys' % cfg_path)
    return merged


class Environment:
    def __init__(self, name, sock_path, limit=2, enabled=True):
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
        }


class Pool:
    def __init__(self):
        self.envs = {}
        self.round = 0

    def sync(self, config, registry):
        wanted = {}
        for name, entry in (registry.get('envs') or {}).items():
            wanted[name] = [str(env_sock(name)), entry.get('max_workers') or 2, entry.get('enabled', True)]
        for name, extra in (config.get('environments') or {}).items():
            if name not in wanted:
                wanted[name] = [extra.get('socket'), extra.get('max_workers') or 2, extra.get('enabled', True)]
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
                raise ApiError(503, 'no codex environment is available', 'no_environment_available')
            target = self._pick(ready, config.get('strategy', 'sticky'), key)
            if target is not None and not target.limit.locked():
                await target.limit.acquire()
                target.in_flight += 1
                target.requests += 1
                return target
            if time.monotonic() - started >= config.get('queue_seconds', 180):
                raise ApiError(429, 'every codex environment is busy', 'rate_limit_exceeded')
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
        self.vmhost = None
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
            raise ApiError(503, 'environment %s is not configured' % env_name, 'environment_unavailable',
                           headers={'x-kin-upstream-sent': '0'})
        for attempt in range(2):
            try:
                client = await env.connect()
                return await client.call(op, params or {}, on_event=on_event, timeout=timeout)
            except (OSError, asyncio.TimeoutError) as err:
                env.forget()
                if attempt == 0 and op != 'run':
                    continue
                raise ApiError(503, 'environment %s unreachable: %s' % (env_name, err), 'environment_unreachable',
                               headers={'x-kin-upstream-sent': '0'}) from None
            except rpc.RpcError as err:
                if err.code == 'not-sent' and attempt == 0:
                    env.forget()
                    continue
                raise

    async def run_pooled(self, parsed_req, on_event=None):
        self.sync_pool()
        env = await self.pool.acquire(parsed_req.get('session_key'), self.config)
        run_params = {
            'run_id': new_id('run'),
            'session_key': parsed_req['session_key'],
            'model': parsed_req['model'],
            'base_instructions': parsed_req['base_instructions'],
            'developer_instructions': parsed_req['developer_instructions'],
            'dynamic_tools': parsed_req['dynamic_tools'],
            'web_search': parsed_req['web_search'],
            'effort': parsed_req['effort'],
            'summary': parsed_req['summary'],
            'service_tier': parsed_req['service_tier'],
            'output_schema': parsed_req['output_schema'],
            'history_items': parsed_req['history_items'],
            'user_inputs': parsed_req['user_inputs'],
            'tool_outputs': parsed_req['tool_outputs'],
            'item_hashes': parsed_req['item_hashes'],
            'timeout': int(self.config.get('request_seconds', 660)),
        }
        failed = False
        cooldown = 0
        reason = ''
        try:
            result = await self.call_env(env.name, 'run', run_params, on_event=on_event,
                                         timeout=int(self.config.get('request_seconds', 660)) + 30)
            if result.get('stop_reason') == 'error':
                err = result.get('error') or {'status': 502, 'code': 'codex_turn_failed', 'message': 'turn failed'}
                status = int(err.get('status') or 502)
                if status == 429:
                    failed, cooldown, reason = True, int(self.config.get('cooldown_seconds', 300)), err.get('message', '')
                raise ApiError(status, err.get('message', 'turn failed'), err.get('code', 'codex_turn_failed'))
            return result
        except ApiError:
            raise
        except Exception as err:
            failed, reason = True, str(err)
            raise ApiError(502, str(err)[:300], 'codex_error') from None
        finally:
            self.pool.release(env, failed=failed, cooldown=cooldown, reason=reason)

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

            def _send_json(self, status, payload):
                raw = json.dumps(payload, ensure_ascii=False).encode('utf-8')
                self.send_response(status)
                self.send_header('Content-Type', 'application/json; charset=utf-8')
                self.send_header('Content-Length', str(len(raw)))
                self.send_header('Connection', 'close')
                self.end_headers()
                self.wfile.write(raw)

            def _read_json(self):
                length = int(self.headers.get('Content-Length') or 0)
                if length > int(gw.config.get('max_body', 64 * 1024 * 1024)):
                    raise ApiError(413, 'request body too large', 'body_too_large')
                raw = self.rfile.read(length) if length > 0 else b'{}'
                try:
                    return json.loads(raw.decode('utf-8'))
                except ValueError:
                    raise ApiError(400, 'invalid JSON body', 'invalid_request_error') from None

            def _handle_model_turn(self, proto):
                if not gw._check_api_key(self.headers):
                    self._send_json(401, {'error': {'type': 'authentication_error', 'message': 'invalid API key'}})
                    return
                try:
                    body = self._read_json()
                    parsed = proto.parse(body, headers=dict(self.headers))
                    if not parsed['stream']:
                        result = asyncio.run_coroutine_threadsafe(gw.run_pooled(parsed), gw.loop).result(timeout=690)
                        self._send_json(200, proto.format_json(parsed, result))
                        return
                    ev_q = queue.Queue()
                    emitter = proto.StreamEmitter(parsed)

                    async def _drive():
                        try:
                            res = await gw.run_pooled(parsed, on_event=lambda e: ev_q.put(('event', e)))
                            ev_q.put(('done', res))
                        except Exception as exc:
                            ev_q.put(('exc', exc))

                    asyncio.run_coroutine_threadsafe(_drive(), gw.loop)
                    headers_sent = False

                    def start_sse():
                        nonlocal headers_sent
                        if headers_sent:
                            return
                        headers_sent = True
                        self.send_response(200)
                        self.send_header('Content-Type', 'text/event-stream; charset=utf-8')
                        self.send_header('Cache-Control', 'no-cache')
                        self.send_header('Connection', 'close')
                        self.end_headers()
                        if hasattr(emitter, 'start_frames'):
                            for f in emitter.start_frames():
                                self.wfile.write(f)
                            self.wfile.flush()

                    while True:
                        kind, payload = ev_q.get()
                        if kind == 'event':
                            if payload.get('type') in ('text_delta', 'reasoning_summary_delta', 'reasoning_delta', 'tool_call'):
                                start_sse()
                                for f in emitter.on_event(payload):
                                    self.wfile.write(f)
                                self.wfile.flush()
                        elif kind == 'done':
                            start_sse()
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
                    self._send_json(200, {'ok': True, 'service': 'codex-gateway', 'version': VERSION})
                    return
                if not gw._check_api_key(self.headers):
                    self._send_json(401, {'error': {'type': 'authentication_error', 'message': 'invalid API key'}})
                    return
                if path == '/admin/status':
                    gw.sync_pool()
                    self._send_json(200, {
                        'service': 'codex-gateway',
                        'version': VERSION,
                        'environments': [e.describe() for e in gw.pool.envs.values()],
                        'vm2api': {
                            'enabled': gw.vmhost is not None,
                            'registry_state': gw.vmhost.registry_state if gw.vmhost else None,
                            'accounts': len(gw.vmhost.accounts) if gw.vmhost else 0,
                        },
                    })
                    return
                if path == '/v1/models':
                    models = []
                    for e in list(gw.pool.envs.values()):
                        if not e.enabled:
                            continue
                        try:
                            res = asyncio.run_coroutine_threadsafe(
                                gw.call_env(e.name, 'models', {'include_hidden': False}, timeout=20), gw.loop
                            ).result(timeout=25)
                            for m in (res.get('data') or []):
                                mid = m.get('model') or m.get('id')
                                if mid:
                                    models.append({'id': mid, 'object': 'model', 'owned_by': 'openai'})
                            if models:
                                break
                        except Exception:
                            continue
                    self._send_json(200, {'object': 'list', 'data': models})
                    return
                self._send_json(404, {'error': {'type': 'not_found', 'message': 'unknown path: ' + path}})

            def do_POST(self):
                path = urlsplit(self.path).path
                if path == '/v1/responses':
                    self._handle_model_turn(protocols.openai_responses)
                elif path == '/v1/chat/completions':
                    self._handle_model_turn(protocols.openai_chat)
                elif path == '/v1/messages':
                    self._handle_model_turn(protocols.anthropic)
                else:
                    self._send_json(404, {'error': {'type': 'not_found', 'message': 'unknown path: ' + path}})

        self.http_server = ThreadingHTTPServer((host, port), Handler)
        self.http_server.daemon_threads = True
        self.http_thread = threading.Thread(target=self.http_server.serve_forever, name='cgw-http', daemon=True)
        self.http_thread.start()
        log('gateway', 'listening on http://%s:%d' % (host, self.http_server.server_address[1]))

    def start_vmhost(self, **kwargs):
        self.vmhost = vmhost.VmHost(self, self.loop, **kwargs)
        self.vmhost.start()

    def stop(self):
        if self.vmhost is not None:
            self.vmhost.stop()
        if self.http_server is not None:
            self.http_server.shutdown()
            self.http_server.server_close()


async def _serve():
    config = read_config()
    loop = asyncio.get_running_loop()
    gw = Gateway(config, loop)
    gw.start_http()
    vm_cfg = config.get('vm2api') or {}
    if vm_cfg.get('enabled', True):
        gw.start_vmhost(
            socket_path=vm_cfg.get('socket_path'),
            token_path=vm_cfg.get('token_path'),
            state_path=vm_cfg.get('state_path'),
            admin_sock=vm_cfg.get('admin_sock'),
        )
    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    try:
        await stop.wait()
    finally:
        gw.stop()


def main():
    asyncio.run(_serve())
