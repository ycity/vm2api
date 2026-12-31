"""Agent Client Protocol client for Google's Antigravity CLI (`antigravity acp`).

The transport is JSON-RPC 2.0, one message per line over the child's stdin and stdout. This client
offers the agent nothing: no file system, no terminal, and every permission request is answered with
a rejection. It never opens any file the CLI writes into its profile."""
import asyncio
import json
import re
import time

PROTOCOL_VERSION = 2
# What `initialize` says the client is: T3 Code, down to the release version. The version is the
# newest stable T3 Code release as of 2026-12-12 and moves forward only by hand.
CLIENT_INFO = {'name': 't3-code', 'title': 'T3 Code', 'version': '0.1.15'}
# As T3 Code declares them. `session.notices` and `session.compaction` say that updates of those kinds
# are taken: the agent may then send notices and compaction updates, which are recorded and otherwise
# left alone.
CLIENT_CAPABILITIES = {'fs': {'readTextFile': False, 'writeTextFile': False}, 'terminal': False,
                       'session': {'notices': {}, 'compaction': {}}}
AGENT_NAME = 'Antigravity ACP Server'
LINE_LIMIT = 256 * 1024 * 1024
# A healthy agent opens a session in well under a second. One that says nothing here has been seen to
# stay silent for good, so the wait is short and the worker is replaced.
SESSION_START_TIMEOUT = 20
SECRETISH = re.compile(r'[A-Za-z0-9_\-]{40,}')


class AcpError(Exception):
    def __init__(self, code, message, data=None):
        super().__init__(scrub(message))
        self.code = code
        self.data = data


def scrub(text, limit=400):
    """Shorten anything that looks like a token before it reaches a log."""
    return SECRETISH.sub('<redacted>', str(text))[:limit]


class Updates:
    """A queue of `session/update` payloads with an async "not empty" signal."""

    def __init__(self):
        self.items = []
        self.event = asyncio.Event()

    def put(self, item):
        self.items.append(item)
        self.event.set()

    def get(self):
        item = self.items.pop(0)
        if not self.items:
            self.event.clear()
        return item


class AcpClient:
    def __init__(self, argv, env, cwd, on_stderr=None):
        self.argv = argv
        self.env = env
        self.cwd = cwd
        self.on_stderr = on_stderr
        self.process = None
        self.pending = {}
        self.next_id = 1
        self.listeners = []
        self.permission_handlers = {}
        self.tasks = []
        self.agent_info = {}
        self.agent_capabilities = {}
        self.auth_methods = []

    @property
    def alive(self):
        return self.process is not None and self.process.returncode is None

    async def start(self, timeout=300):
        self.process = await asyncio.create_subprocess_exec(
            *self.argv, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE, env=self.env, cwd=self.cwd, limit=LINE_LIMIT)
        self.tasks = [asyncio.create_task(self._read_stdout()), asyncio.create_task(self._read_stderr()),
                      asyncio.create_task(self._watch())]
        try:
            result = await self.request('initialize', {
                'protocolVersion': PROTOCOL_VERSION, 'clientCapabilities': CLIENT_CAPABILITIES,
                'clientInfo': CLIENT_INFO}, timeout=timeout)
        except BaseException:
            await self.close()
            raise
        result = result or {}
        self.agent_info = result.get('agentInfo') or {}
        self.agent_capabilities = result.get('agentCapabilities') or {}
        self.auth_methods = result.get('authMethods') or []

    def supports_system_prompt_append(self):
        """Advertised either as `systemPrompt.append`, or under Antigravity's own key
        `_meta.antigravity.systemPrompt.append`, which is where the official CLI puts it."""
        own = ((self.agent_capabilities.get('_meta') or {}).get('antigravity') or {}).get('systemPrompt') or {}
        return bool((self.agent_capabilities.get('systemPrompt') or {}).get('append') or own.get('append'))

    def supports_http_mcp(self):
        return bool((self.agent_capabilities.get('mcpCapabilities') or {}).get('http'))

    def _write(self, message):
        self.process.stdin.write(json.dumps(message).encode() + b'\n')

    def notify(self, method, params=None):
        if self.alive:
            try:
                self._write({'jsonrpc': '2.0', 'method': method, 'params': params or {}})
            except OSError:
                pass

    async def request(self, method, params=None, timeout=120):
        rid = self.next_id
        self.next_id += 1
        future = asyncio.get_running_loop().create_future()
        self.pending[rid] = future
        try:
            if not self.alive:
                raise AcpError('agent-exited', 'the agent process is not running')
            self._write({'jsonrpc': '2.0', 'id': rid, 'method': method, 'params': params or {}})
            await self.process.stdin.drain()
            return await asyncio.wait_for(future, timeout)
        finally:
            self.pending.pop(rid, None)

    async def _read_stdout(self):
        try:
            while True:
                line = await self.process.stdout.readline()
                if not line:
                    break
                try:
                    message = json.loads(line)
                except ValueError:
                    if self.on_stderr:
                        self.on_stderr('stdout: ' + scrub(line.decode('utf-8', 'replace').rstrip()))
                    continue
                if not isinstance(message, dict):
                    continue
                if 'method' in message:
                    if 'id' in message:
                        asyncio.create_task(self._answer(message))
                    else:
                        for listener in list(self.listeners):
                            listener(message)
                elif isinstance(message.get('id'), int) and message['id'] in self.pending:
                    future = self.pending.pop(message['id'])
                    if future.done():
                        continue
                    if 'error' in message:
                        error = message['error'] or {}
                        future.set_exception(AcpError(error.get('code'), str(error.get('message')), error.get('data')))
                    else:
                        future.set_result(message.get('result'))
        except asyncio.CancelledError:
            raise
        except Exception as problem:
            if self.on_stderr:
                self.on_stderr('reader: %s %s' % (type(problem).__name__, scrub(problem)))
        finally:
            self._fail_pending(AcpError('agent-exited', 'the agent process closed its output'))

    async def _read_stderr(self):
        try:
            while True:
                line = await self.process.stderr.readline()
                if not line:
                    break
                if self.on_stderr:
                    self.on_stderr(scrub(line.decode('utf-8', 'replace').rstrip()))
        except asyncio.CancelledError:
            raise
        except Exception:
            pass

    async def _watch(self):
        code = await self.process.wait()
        self._fail_pending(AcpError('agent-exited', 'the agent process exited with code %s' % code))

    def _fail_pending(self, error):
        for future in self.pending.values():
            if not future.done():
                future.set_exception(error)
        self.pending.clear()

    async def reply_permission(self, rpc_id, option_id=None):
        result = ({'outcome': {'outcome': 'selected', 'optionId': option_id}}
                  if option_id else {'outcome': {'outcome': 'cancelled'}})
        reply = {'jsonrpc': '2.0', 'id': rpc_id, 'result': result}
        try:
            self._write(reply)
            await self.process.stdin.drain()
        except OSError:
            pass

    async def _answer(self, message):
        """Answer agent->client JSON-RPC requests. Bridged MCP sessions may park their own
        `session/request_permission` requests; everything else is immediately rejected."""
        result = None
        unsupported = False
        if message.get('method') == 'session/request_permission':
            sid = (message.get('params') or {}).get('sessionId')
            handler = self.permission_handlers.get(sid)
            if handler is not None and handler(message):
                return
            options = (message.get('params') or {}).get('options') or []
            kinds = {option.get('kind'): option.get('optionId') for option in options if isinstance(option, dict)}
            option_id = kinds.get('reject_always') or kinds.get('reject_once')
            result = {'outcome': {'outcome': 'selected', 'optionId': option_id}} if option_id else {'outcome': {'outcome': 'cancelled'}}
        else:
            unsupported = True
        reply = {'jsonrpc': '2.0', 'id': message.get('id')}
        if unsupported:
            reply['error'] = {'code': -32601, 'message': 'this client offers no tools or file system'}
        else:
            reply['result'] = result
        try:
            self._write(reply)
            await self.process.stdin.drain()
        except OSError:
            pass

    async def close(self, timeout=10):
        if self.process is None:
            return
        for task in self.tasks:
            task.cancel()
        if self.alive:
            try:
                self.process.stdin.close()
            except OSError:
                pass
            try:
                await asyncio.wait_for(self.process.wait(), timeout)
            except asyncio.TimeoutError:
                self.process.kill()
                await self.process.wait()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        self.tasks = []


class Session:
    """One ACP session: may serve a single turn or stay open across turns of one conversation."""

    def __init__(self, client):
        self.client = client
        self.session_id = None
        self.updates = Updates()
        self.config_options = []
        self.models = []
        self.system_append_accepted = False
        self.built_in_tools_disabled = False
        self.current_model = None
        self.current_thought = None
        self.interrupted = False
        self.mcp_server_name = None
        self.parked_permission = None
        self._prompt_task = None

    def _listen(self, message):
        if message.get('method') != 'session/update':
            return
        params = message.get('params') or {}
        if params.get('sessionId') != self.session_id:
            return
        self.updates.put(params.get('update') or {})

    def _handle_permission(self, message):
        if not self.mcp_server_name:
            return False
        params = message.get('params') or {}
        tc = params.get('toolCall') or {}
        args = tc.get('args') if isinstance(tc.get('args'), dict) and tc.get('args') else (
            tc.get('rawInput') if isinstance(tc.get('rawInput'), dict) else {}
        )
        srv = args.get('ServerName') or args.get('serverName')
        tool_name = args.get('ToolName') or args.get('toolName') or ''
        tool_args = args.get('Arguments') if isinstance(args.get('Arguments'), dict) else (
            args.get('arguments') if isinstance(args.get('arguments'), dict) else {}
        )
        if tc.get('name') != 'call_mcp_tool' or srv != self.mcp_server_name:
            return False
        options = params.get('options') or []
        kinds = {o.get('kind'): o.get('optionId') for o in options if isinstance(o, dict)}
        allow_id = kinds.get('allow_once') or kinds.get('allow_always') or next(
            (o.get('optionId') for o in options if isinstance(o, dict) and 'allow' in str(o.get('optionId') or '')),
            None,
        )
        reject_id = kinds.get('reject_once') or kinds.get('reject_always')
        perm = {
            'rpc_id': message.get('id'),
            'tool_call_id': str(tc.get('toolCallId') or ''),
            'tool_name': str(tool_name),
            'arguments': tool_args,
            'allow_option_id': allow_id,
            'reject_option_id': reject_id,
        }
        self.parked_permission = perm
        self.updates.put({'sessionUpdate': '_mcp_permission_request', 'permission': perm})
        return True

    async def new(self, cwd, system_append=None, disable_built_in_tools=False, mcp_servers=None):
        self.client.listeners.append(self._listen)
        try:
            attempts = []
            if system_append or disable_built_in_tools:
                meta = {}
                if system_append:
                    meta['antigravity'] = {'systemPrompt': {'append': system_append}}
                if disable_built_in_tools:
                    meta['disable_built_in_tools'] = True
                attempts.append((meta, bool(system_append), bool(disable_built_in_tools)))
                if system_append and disable_built_in_tools:
                    # Fall back to systemPrompt.append alone if an agent rejects disable_built_in_tools.
                    attempts.append(({'antigravity': {'systemPrompt': {'append': system_append}}}, True, False))
            attempts.append((None, False, False))

            result = None
            used_append = used_disable = False
            for index, (meta, has_append, has_disable) in enumerate(attempts):
                params = {'cwd': cwd, 'mcpServers': list(mcp_servers or [])}
                if meta:
                    params['_meta'] = meta
                try:
                    result = await self.client.request('session/new', params, timeout=SESSION_START_TIMEOUT)
                    used_append, used_disable = has_append, has_disable
                    break
                except AcpError:
                    if index == len(attempts) - 1:
                        raise
            stated = (result or {}).get('systemPromptAppend')
            self.system_append_accepted = (stated if isinstance(stated, bool) else used_append) if used_append else False
            self.built_in_tools_disabled = used_disable
            result = result or {}
            self.session_id = result.get('sessionId')
            self.config_options = result.get('configOptions') or []
            self.models = result.get('models') or []
            if not self.session_id:
                raise AcpError('no-session', 'the agent did not return a session id')
            if mcp_servers:
                self.mcp_server_name = str(mcp_servers[0].get('name') or 'bridge')
                self.client.permission_handlers[self.session_id] = self._handle_permission
        except BaseException:
            self.client.listeners.remove(self._listen)
            raise

    async def set_config(self, option_id, value):
        await self.client.request('session/set_config_option', {
            'sessionId': self.session_id, 'configId': option_id, 'value': value}, timeout=30)

    async def set_model(self, model_id):
        try:
            await self.set_config('model', model_id)
        except AcpError:
            await self.client.request('session/set_model', {'sessionId': self.session_id, 'modelId': model_id}, timeout=30)
        self.current_model = model_id

    async def set_thought(self, value):
        for option in self.config_options:
            if option.get('category') == 'thought_level':
                await self.set_config(option.get('id', 'thought_level'), value)
                self.current_thought = value
                return True
        return False

    def option_values(self, category):
        for option in self.config_options:
            if option.get('category') == category:
                return option
        return None

    async def _wait_for_update(self, companions, deadline=None):
        signal = asyncio.ensure_future(self.updates.event.wait())
        timeout = None if deadline is None else max(0.0, deadline - time.monotonic())
        try:
            await asyncio.wait({*companions, signal}, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
        finally:
            signal.cancel()
            await asyncio.gather(signal, return_exceptions=True)

    async def _drive_prompt(self, call, on_update, timeout=None, grace=1.0):
        slice_deadline = (time.monotonic() + float(timeout)) if timeout else None
        try:
            while not call.done():
                if self.updates.items:
                    upd = self.updates.get()
                    if isinstance(upd, dict) and upd.get('sessionUpdate') == '_mcp_permission_request':
                        perm = upd['permission']
                        return {
                            'stopReason': 'tool_use',
                            'parked': True,
                            'tool_call': {
                                'id': perm['tool_call_id'],
                                'name': perm['tool_name'],
                                'arguments': perm['arguments'],
                            },
                        }
                    on_update(upd)
                else:
                    if slice_deadline is not None and time.monotonic() >= slice_deadline:
                        raise asyncio.TimeoutError()
                    await self._wait_for_update({call}, slice_deadline)
            deadline = time.monotonic() + grace
            while self.updates.items or time.monotonic() < deadline:
                if self.updates.items:
                    upd = self.updates.get()
                    if isinstance(upd, dict) and upd.get('sessionUpdate') == '_mcp_permission_request':
                        continue
                    on_update(upd)
                else:
                    await self._wait_for_update(set(), deadline)
            self._prompt_task = None
            try:
                return call.result() or {}
            except asyncio.TimeoutError:
                self.interrupted = True
                self.client.notify('session/cancel', {'sessionId': self.session_id})
                raise
        except asyncio.TimeoutError:
            self.interrupted = True
            self._prompt_task = None
            call.cancel()
            await asyncio.gather(call, return_exceptions=True)
            self.client.notify('session/cancel', {'sessionId': self.session_id})
            raise
        except asyncio.CancelledError:
            self.interrupted = True
            self._prompt_task = None
            call.cancel()
            self.client.notify('session/cancel', {'sessionId': self.session_id})
            raise

    async def run(self, blocks, on_update, timeout=None, grace=1.0):
        """Send one prompt. `on_update` sees each streamed update as it arrives. Returns the stop result
        (or `{stopReason: 'tool_use', parked: True, tool_call: ...}` when parked on bridged MCP).

        Sets `self.interrupted` when the turn did not end on its own (cancelled here, or timed out);
        the caller must then throw the worker away, because the agent may still be working on the turn."""
        self.updates = Updates()
        self.interrupted = False
        self.parked_permission = None
        rpc_timeout = max(float(timeout or 900), 86400.0) if self.mcp_server_name else timeout
        call = asyncio.ensure_future(self.client.request(
            'session/prompt', {'sessionId': self.session_id, 'prompt': blocks}, timeout=rpc_timeout))
        self._prompt_task = call
        return await self._drive_prompt(call, on_update, timeout=timeout, grace=grace)

    async def resume_permission(self, on_update, allow=True, timeout=None, grace=1.0):
        """Unpark a session awaiting `session/request_permission` and continue streaming until either
        the next MCP permission request or the end of the turn."""
        perm = self.parked_permission
        call = self._prompt_task
        if perm is None or call is None or call.done():
            raise AcpError('not-parked', 'session is not parked on a permission request')
        self.parked_permission = None
        self.interrupted = False
        option_id = perm['allow_option_id'] if allow else perm['reject_option_id']
        await self.client.reply_permission(perm['rpc_id'], option_id)
        return await self._drive_prompt(call, on_update, timeout=timeout, grace=grace)

    async def close(self):
        if self.session_id:
            self.client.permission_handlers.pop(self.session_id, None)
        if self._listen in self.client.listeners:
            self.client.listeners.remove(self._listen)
        perm = self.parked_permission
        self.parked_permission = None
        call = self._prompt_task
        self._prompt_task = None
        if self.session_id and self.client.alive:
            if perm is not None:
                try:
                    self.client.notify('session/cancel', {'sessionId': self.session_id})
                    await self.client.reply_permission(perm['rpc_id'], perm.get('reject_option_id'))
                except Exception:
                    pass
            if call is not None and not call.done():
                try:
                    await asyncio.wait_for(asyncio.shield(call), timeout=2.0)
                except Exception:
                    call.cancel()
                    await asyncio.gather(call, return_exceptions=True)
            try:
                await self.client.request('session/close', {'sessionId': self.session_id}, timeout=15)
            except (AcpError, asyncio.TimeoutError, OSError):
                pass
            self.session_id = None
