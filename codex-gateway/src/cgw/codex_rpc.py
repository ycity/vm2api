"""Async JSON-RPC 2.0 client over stdio for the official `codex app-server`.

Drives the unpatched `@openai/codex` binary (`codex app-server --stdio`) with
`capabilities: { experimentalApi: true }` so we can use dynamicTools, thread/inject_items,
account/rateLimits/read, account/rateLimitResetCredit/consume, model/list, and interactive login
flows cleanly."""
import asyncio
import collections
import contextlib
import json
import os
import shlex
import signal
import time

from . import VERSION
from .common import log

MAX_LINE = 64 * 1024 * 1024


class CodexRpcError(Exception):
    def __init__(self, code, message, data=None):
        super().__init__(message)
        self.code = code
        self.message = str(message)
        self.data = data


DEFAULT_CLIENT_NAME = 'codex_cli_rs'
DEFAULT_CLIENT_TITLE = 'Codex CLI'
DEFAULT_CLIENT_VERSION = '0.177.3'


def default_client_info(runtime_version=None):
    ver = str(runtime_version or '').strip()
    if not ver or ver == 'override':
        ver = DEFAULT_CLIENT_VERSION
    return {
        'name': DEFAULT_CLIENT_NAME,
        'title': DEFAULT_CLIENT_TITLE,
        'version': ver,
    }


class CodexClient:
    """One resident `codex app-server` subprocess."""

    def __init__(self, cmd, env, cwd, on_notification=None, on_request=None, client_info=None):
        self.cmd = list(cmd)
        self.env = dict(env)
        self.cwd = str(cwd)
        self.on_notification = on_notification
        self.on_request = on_request
        self.client_info = dict(client_info) if isinstance(client_info, dict) else default_client_info()
        self.process = None
        self._reader_task = None
        self._stderr_task = None
        self._write_lock = asyncio.Lock()
        self._next_id = 1
        self._pending = {}
        self._stderr_tail = collections.deque(maxlen=40)
        self.server_info = {}
        self.started_at = 0.0
        self.closed_event = asyncio.Event()

    @property
    def alive(self):
        return self.process is not None and self.process.returncode is None and not self.closed_event.is_set()

    def stderr_summary(self):
        return ' | '.join(line for line in self._stderr_tail if line)[-400:]

    async def start(self, timeout=45):
        self.process = await asyncio.create_subprocess_exec(
            *self.cmd,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=self.cwd,
            env=self.env,
            limit=MAX_LINE,
            start_new_session=True,
        )
        self.started_at = time.monotonic()
        self._reader_task = asyncio.create_task(self._read_stdout())
        self._stderr_task = asyncio.create_task(self._read_stderr())
        try:
            init = await self.call('initialize', {
                'clientInfo': dict(self.client_info),
                'capabilities': {'experimentalApi': True},
            }, timeout=timeout)
            self.server_info = init if isinstance(init, dict) else {}
            await self.notify('initialized', {})
            return self.server_info
        except Exception:
            await self.close()
            raise

    async def _send_raw(self, payload):
        if not self.alive or self.process.stdin is None:
            raise CodexRpcError(-32000, 'codex app-server is not running')
        encoded = (json.dumps(payload, ensure_ascii=False, separators=(',', ':')) + '\n').encode('utf-8')
        async with self._write_lock:
            self.process.stdin.write(encoded)
            await self.process.stdin.drain()

    async def call(self, method, params=None, timeout=60):
        rid = self._next_id
        self._next_id += 1
        fut = asyncio.get_running_loop().create_future()
        self._pending[rid] = fut
        msg = {'id': rid, 'method': method}
        if params is not None:
            msg['params'] = params
        try:
            await self._send_raw(msg)
            return await asyncio.wait_for(fut, timeout)
        finally:
            self._pending.pop(rid, None)

    async def notify(self, method, params=None):
        msg = {'method': method}
        if params is not None:
            msg['params'] = params
        await self._send_raw(msg)

    async def respond(self, req_id, result):
        await self._send_raw({'id': req_id, 'result': result})

    async def respond_error(self, req_id, code, message, data=None):
        err = {'code': int(code), 'message': str(message)}
        if data is not None:
            err['data'] = data
        await self._send_raw({'id': req_id, 'error': err})

    async def _read_stdout(self):
        try:
            while self.process and self.process.stdout:
                line = await self.process.stdout.readline()
                if not line:
                    break
                text = line.decode('utf-8', 'replace').strip()
                if not text:
                    continue
                try:
                    msg = json.loads(text)
                except ValueError:
                    self._stderr_tail.append('non-json stdout: ' + text[:180])
                    continue
                if not isinstance(msg, dict):
                    continue
                has_id = 'id' in msg and msg['id'] is not None
                has_method = isinstance(msg.get('method'), str)
                if has_id and not has_method:
                    fut = self._pending.pop(msg['id'], None)
                    if fut is not None and not fut.done():
                        if 'error' in msg and msg['error'] is not None:
                            err = msg['error'] if isinstance(msg['error'], dict) else {'code': -32000, 'message': str(msg['error'])}
                            fut.set_exception(CodexRpcError(
                                err.get('code', -32000),
                                err.get('message') or 'codex rpc error',
                                err.get('data'),
                            ))
                        else:
                            fut.set_result(msg.get('result'))
                elif has_id and has_method:
                    if self.on_request is not None:
                        asyncio.create_task(self._dispatch_request(msg['id'], msg['method'], msg.get('params')))
                    else:
                        asyncio.create_task(self._safe_reject(msg['id'], msg['method']))
                elif has_method:
                    if self.on_notification is not None:
                        try:
                            res = self.on_notification(msg['method'], msg.get('params'))
                            if asyncio.iscoroutine(res):
                                asyncio.create_task(res)
                        except Exception as err:
                            log('codex-rpc', 'notification handler error for %s: %s' % (msg['method'], err))
        except asyncio.CancelledError:
            raise
        except Exception as err:
            self._stderr_tail.append('stdout reader error: %s' % err)
        finally:
            self.closed_event.set()
            summary = self.stderr_summary()
            detail = 'codex app-server exited' + (': ' + summary if summary else '')
            for fut in list(self._pending.values()):
                if not fut.done():
                    fut.set_exception(CodexRpcError(-32001, detail))
            self._pending.clear()

    async def _dispatch_request(self, req_id, method, params):
        try:
            await self.on_request(self, req_id, method, params or {})
        except Exception as err:
            with contextlib.suppress(Exception):
                await self.respond_error(req_id, -32000, str(err)[:300])

    async def _safe_reject(self, req_id, method):
        with contextlib.suppress(Exception):
            await self.respond_error(req_id, -32601, 'unsupported server request: %s' % method)

    async def _read_stderr(self):
        try:
            while self.process and self.process.stderr:
                line = await self.process.stderr.readline()
                if not line:
                    break
                text = line.decode('utf-8', 'replace').strip()
                if text:
                    self._stderr_tail.append(text[:300])
        except asyncio.CancelledError:
            raise
        except Exception:
            pass

    async def close(self):
        self.closed_event.set()
        proc = self.process
        if proc is not None and proc.returncode is None:
            with contextlib.suppress(OSError):
                if proc.stdin:
                    proc.stdin.close()
            with contextlib.suppress(ProcessLookupError, OSError):
                os.killpg(proc.pid, signal.SIGTERM)
            try:
                await asyncio.wait_for(proc.wait(), timeout=3)
            except asyncio.TimeoutError:
                with contextlib.suppress(ProcessLookupError, OSError):
                    os.killpg(proc.pid, signal.SIGKILL)
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(proc.wait(), timeout=2)
        for task in (self._reader_task, self._stderr_task):
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(Exception):
                    await task

    # ---- Typed high-level RPC helpers ----

    async def account_read(self, refresh_token=False, timeout=30):
        return await self.call('account/read', {'refreshToken': bool(refresh_token)}, timeout=timeout)

    async def account_login_start(self, params, timeout=30):
        return await self.call('account/login/start', params, timeout=timeout)

    async def account_login_cancel(self, login_id, timeout=15):
        return await self.call('account/login/cancel', {'loginId': str(login_id)}, timeout=timeout)

    async def account_logout(self, timeout=15):
        return await self.call('account/logout', {}, timeout=timeout)

    async def rate_limits_read(self, timeout=30):
        return await self.call('account/rateLimits/read', None, timeout=timeout)

    async def consume_reset_credit(self, idempotency_key, credit_id=None, timeout=30):
        params = {'idempotencyKey': str(idempotency_key)}
        if credit_id:
            params['creditId'] = str(credit_id)
        return await self.call('account/rateLimitResetCredit/consume', params, timeout=timeout)

    async def model_list(self, include_hidden=True, limit=100, timeout=30):
        return await self.call('model/list', {'includeHidden': bool(include_hidden), 'limit': int(limit)}, timeout=timeout)

    async def thread_start(self, params, timeout=30):
        return await self.call('thread/start', params, timeout=timeout)

    async def thread_inject_items(self, thread_id, items, timeout=30):
        return await self.call('thread/inject_items', {'threadId': str(thread_id), 'items': list(items)}, timeout=timeout)

    async def turn_start(self, params, timeout=30):
        return await self.call('turn/start', params, timeout=timeout)

    async def turn_interrupt(self, thread_id, turn_id, timeout=15):
        return await self.call('turn/interrupt', {'threadId': str(thread_id), 'turnId': str(turn_id)}, timeout=timeout)


def build_command(binary_path):
    """Build the argv for spawning official `codex app-server --stdio`."""
    override = os.environ.get('CGW_CODEX_CMD')
    if override:
        return shlex.split(override)
    return [str(binary_path), 'app-server', '--listen', 'stdio://']
