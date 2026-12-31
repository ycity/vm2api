"""Bidirectional `stream-json` stdio driver for the official unpatched Claude Code CLI.

Implements the exact wire protocol used by `@anthropic-ai/claude-agent-sdk`:
- Launches `claude --output-format stream-json --verbose --input-format stream-json
  --include-partial-messages --tools= --strict-mcp-config --setting-sources=
  --permission-mode=default --permission-prompt-tool=stdio`
- Registers an in-band SDK MCP server (`server_name = "t"`) via `initialize.sdkMcpServers` and
  handles `control_request` (`subtype = "mcp_message"`) directly over stdio — zero extra TCP/HTTP
  ports or helper processes needed inside `PrivateNetwork=yes`.
- Parks client tool calls via `can_use_tool` (`no park deadline`, exact `tool_use_id`) and releases
  them sequentially with instant (< 1ms) in-band MCP `tools/call` responses when the next HTTP turn
  delivers the caller's `tool_result` blocks. Also supports dual-defense direct `tools/call` parking
  if a CLI version invokes `mcp_message` without an intervening `can_use_tool` prompt.
- Captures native `BetaRawMessageStreamEvent` (`stream_event`), `assistant` chain UUIDs (for
  `--resume` / `--fork-session` / `--resume-session-at`), exact `usage`, and `rate_limit_event`."""
import asyncio
import contextlib
import json
import os
import secrets
import signal
import time
from collections import deque

from .common import log

MAX_LINE = 64 * 1024 * 1024
MCP_SERVER_NAME = 't'
MCP_TOOL_PREFIX = 'mcp__%s__' % MCP_SERVER_NAME
MCP_PROTOCOL_VERSION = '2024-11-05'
INIT_TIMEOUT = 45.0
PARK_WAIT_SECONDS = 8.0
MCP_CONSUME_TIMEOUT = 20.0
TOOL_ASSIST_GRACE_SECONDS = 0.25


class ClaudeRpcError(Exception):
    def __init__(self, code, message, status=502):
        super().__init__(message)
        self.code = str(code)
        self.status = int(status)


class ParkedPermission:
    def __init__(self, request_id, tool_use_id, tool_name, tool_input):
        self.request_id = request_id
        self.tool_use_id = tool_use_id
        self.tool_name = tool_name
        self.input = tool_input if isinstance(tool_input, dict) else {}
        self.created_at = time.monotonic()


class ParkedMcpCall:
    def __init__(self, request_id, rpc_id, wire_name, arguments):
        self.request_id = request_id
        self.rpc_id = rpc_id
        self.wire_name = wire_name
        self.arguments = arguments if isinstance(arguments, dict) else {}
        self.created_at = time.monotonic()


def _format_mcp_tool_result(tool_output):
    """Convert normalized caller `tool_result` into an MCP `tools/call` result payload."""
    is_error = bool(tool_output.get('is_error', False))
    raw_content = tool_output.get('content')
    blocks = []
    if isinstance(raw_content, str):
        blocks.append({'type': 'text', 'text': raw_content})
    elif isinstance(raw_content, list):
        for blk in raw_content:
            if isinstance(blk, str):
                blocks.append({'type': 'text', 'text': blk})
            elif isinstance(blk, dict):
                btype = blk.get('type')
                if btype == 'text':
                    blocks.append({'type': 'text', 'text': str(blk.get('text') or '')})
                elif btype == 'image':
                    src = blk.get('source') if isinstance(blk.get('source'), dict) else {}
                    data = blk.get('data') or src.get('data')
                    mime = blk.get('mimeType') or src.get('media_type') or 'image/png'
                    if data:
                        blocks.append({'type': 'image', 'data': str(data), 'mimeType': str(mime)})
                else:
                    blocks.append({'type': 'text', 'text': json.dumps(blk, ensure_ascii=False)})
    elif raw_content is not None:
        blocks.append({'type': 'text', 'text': json.dumps(raw_content, ensure_ascii=False)})
    if not blocks:
        blocks.append({'type': 'text', 'text': ''})
    return {'content': blocks, 'isError': is_error}


def _strip_mcp_prefix(name, wire_to_orig=None):
    """Restore `mcp__t__<wire_name>` back to caller's original tool name."""
    raw = str(name or '')
    wire = raw[len(MCP_TOOL_PREFIX):] if raw.startswith(MCP_TOOL_PREFIX) else raw
    if isinstance(wire_to_orig, dict):
        if wire in wire_to_orig:
            return wire_to_orig[wire]
        if raw in wire_to_orig:
            return wire_to_orig[raw]
    return wire


def _rewrite_stream_event(ev, wire_to_orig):
    """Copy a `BetaRawMessageStreamEvent` while restoring client tool names on `tool_use` blocks."""
    if not isinstance(ev, dict):
        return ev
    if ev.get('type') == 'content_block_start':
        cb = ev.get('content_block')
        if isinstance(cb, dict) and cb.get('type') == 'tool_use':
            cb_copy = dict(cb)
            cb_copy['name'] = _strip_mcp_prefix(cb.get('name'), wire_to_orig)
            ev_copy = dict(ev)
            ev_copy['content_block'] = cb_copy
            return ev_copy
    return ev


class _TurnState:
    """Tracks one HTTP turn's streaming assembly inside a long-lived `ClaudeProcess`."""

    def __init__(self, on_event, wire_to_orig, loop):
        self.on_event = on_event
        self.wire_to_orig = wire_to_orig or {}
        self.done = loop.create_future()
        self.message_id = ''
        self.model = ''
        self.stop_reason = None
        self.stop_sequence = None
        self.usage = {}
        self.blocks = {}            # block_index -> block accumulator
        self.block_order = []       # ordered indices
        self.text_parts = []
        self.thinking_parts = []
        self.thinking_signature = ''
        self.tool_calls = []        # ordered finalized {id, name, wire_name, input, raw_json}
        self.assistant_uuid = ''
        self.user_uuid = ''
        self.error = None
        self.rate_limits = {}
        self.saw_stream_events = False
        self.tool_stop_task = None

    def emit(self, event):
        if self.on_event is not None:
            try:
                self.on_event(event)
            except Exception:
                pass

    def merge_usage(self, u):
        if not isinstance(u, dict):
            return
        for key in ('input_tokens', 'output_tokens', 'cache_creation_input_tokens',
                    'cache_read_input_tokens', 'service_tier'):
            if u.get(key) is not None:
                self.usage[key] = u[key]

    def handle_stream_event(self, ev):
        if not isinstance(ev, dict):
            return
        self.saw_stream_events = True
        etype = ev.get('type')
        clean_ev = _rewrite_stream_event(ev, self.wire_to_orig)
        if etype == 'message_start':
            msg = ev.get('message') or {}
            if msg.get('id'):
                self.message_id = str(msg['id'])
            if msg.get('model'):
                self.model = str(msg['model'])
            self.merge_usage(msg.get('usage'))
            self.emit({'type': 'stream_event', 'event': clean_ev})
        elif etype == 'content_block_start':
            idx = int(ev.get('index', len(self.block_order)))
            cb = ev.get('content_block') or {}
            btype = cb.get('type')
            rec = {'type': btype, 'index': idx}
            if btype == 'tool_use':
                raw_name = str(cb.get('name') or '')
                wire = raw_name[len(MCP_TOOL_PREFIX):] if raw_name.startswith(MCP_TOOL_PREFIX) else raw_name
                orig = _strip_mcp_prefix(raw_name, self.wire_to_orig)
                rec.update({
                    'id': str(cb.get('id') or ''),
                    'name': orig,
                    'wire_name': wire,
                    'raw_name': raw_name,
                    'json_parts': [],
                    'initial_input': cb.get('input') if isinstance(cb.get('input'), dict) else {},
                })
            elif btype == 'thinking':
                rec.update({'thinking_parts': [str(cb.get('thinking') or '')], 'signature': str(cb.get('signature') or '')})
            elif btype == 'text':
                rec.update({'text_parts': [str(cb.get('text') or '')]})
            self.blocks[idx] = rec
            if idx not in self.block_order:
                self.block_order.append(idx)
            self.emit({'type': 'stream_event', 'event': clean_ev})
        elif etype == 'content_block_delta':
            idx = int(ev.get('index', 0))
            delta = ev.get('delta') or {}
            dtype = delta.get('type')
            rec = self.blocks.get(idx)
            if dtype == 'text_delta':
                txt = str(delta.get('text') or '')
                if txt:
                    self.text_parts.append(txt)
                    if rec is not None:
                        rec.setdefault('text_parts', []).append(txt)
                    self.emit({'type': 'text_delta', 'delta': txt})
            elif dtype == 'thinking_delta':
                th = str(delta.get('thinking') or '')
                if th:
                    self.thinking_parts.append(th)
                    if rec is not None:
                        rec.setdefault('thinking_parts', []).append(th)
                    self.emit({'type': 'thinking_delta', 'delta': th})
            elif dtype == 'signature_delta':
                sig = str(delta.get('signature') or '')
                if sig:
                    self.thinking_signature += sig
                    if rec is not None:
                        rec['signature'] = rec.get('signature', '') + sig
            elif dtype == 'input_json_delta':
                pj = str(delta.get('partial_json') or '')
                if rec is not None and pj:
                    rec.setdefault('json_parts', []).append(pj)
            self.emit({'type': 'stream_event', 'event': clean_ev})
        elif etype == 'content_block_stop':
            idx = int(ev.get('index', 0))
            rec = self.blocks.get(idx)
            if rec is not None and rec.get('type') == 'tool_use':
                raw_json = ''.join(rec.get('json_parts') or []).strip()
                if raw_json:
                    try:
                        parsed_in = json.loads(raw_json)
                    except ValueError:
                        parsed_in = rec.get('initial_input') or {}
                else:
                    parsed_in = rec.get('initial_input') or {}
                    raw_json = json.dumps(parsed_in, ensure_ascii=False)
                call = {
                    'id': rec['id'],
                    'call_id': rec['id'],
                    'name': rec['name'],
                    'wire_name': rec['wire_name'],
                    'raw_name': rec['raw_name'],
                    'input': parsed_in if isinstance(parsed_in, dict) else {'value': parsed_in},
                    'arguments': raw_json,
                }
                self.tool_calls.append(call)
                self.emit({'type': 'tool_call', 'call': call})
            self.emit({'type': 'stream_event', 'event': clean_ev})
        elif etype == 'message_delta':
            delta = ev.get('delta') or {}
            if delta.get('stop_reason') is not None:
                self.stop_reason = str(delta['stop_reason'])
            if delta.get('stop_sequence') is not None:
                self.stop_sequence = delta['stop_sequence']
            self.merge_usage(ev.get('usage'))
            self.emit({'type': 'stream_event', 'event': clean_ev})
        elif etype == 'message_stop':
            self.emit({'type': 'stream_event', 'event': clean_ev})

    def absorb_assistant_message(self, frame):
        if frame.get('uuid'):
            self.assistant_uuid = str(frame['uuid'])
        msg = frame.get('message') if isinstance(frame.get('message'), dict) else {}
        if msg.get('id') and not self.message_id:
            self.message_id = str(msg['id'])
        if msg.get('model') and not self.model:
            self.model = str(msg['model'])
        if msg.get('stop_reason') and not self.stop_reason:
            self.stop_reason = str(msg['stop_reason'])
        self.merge_usage(msg.get('usage'))
        content = msg.get('content') if isinstance(msg.get('content'), list) else []
        if not self.saw_stream_events and content:
            for blk in content:
                if not isinstance(blk, dict):
                    continue
                btype = blk.get('type')
                if btype == 'thinking':
                    th = str(blk.get('thinking') or '')
                    if th:
                        self.thinking_parts.append(th)
                        self.emit({'type': 'thinking_delta', 'delta': th})
                    if blk.get('signature'):
                        self.thinking_signature = str(blk['signature'])
                elif btype == 'text':
                    txt = str(blk.get('text') or '')
                    if txt:
                        self.text_parts.append(txt)
                        self.emit({'type': 'text_delta', 'delta': txt})
                elif btype == 'tool_use':
                    raw_name = str(blk.get('name') or '')
                    wire = raw_name[len(MCP_TOOL_PREFIX):] if raw_name.startswith(MCP_TOOL_PREFIX) else raw_name
                    orig = _strip_mcp_prefix(raw_name, self.wire_to_orig)
                    inp = blk.get('input') if isinstance(blk.get('input'), dict) else {}
                    call = {
                        'id': str(blk.get('id') or ''),
                        'call_id': str(blk.get('id') or ''),
                        'name': orig,
                        'wire_name': wire,
                        'raw_name': raw_name,
                        'input': inp,
                        'arguments': json.dumps(inp, ensure_ascii=False),
                    }
                    self.tool_calls.append(call)
                    self.emit({'type': 'tool_call', 'call': call})
        else:
            # Even when stream_events were received, grab thinking signature / exact tool inputs if absent
            for blk in content:
                if isinstance(blk, dict) and blk.get('type') == 'thinking' and blk.get('signature'):
                    if not self.thinking_signature:
                        self.thinking_signature = str(blk['signature'])
        if frame.get('error'):
            err_code = str(frame['error'])
            err_text = ''.join(self.text_parts).strip() or err_code
            status = 429 if err_code == 'rate_limit' else (401 if err_code == 'authentication_failed' else 502)
            self.error = {'status': status, 'code': err_code, 'message': err_text}

    def build_result(self, session_id):
        stop = self.stop_reason or ('tool_use' if self.tool_calls else ('error' if self.error else 'end_turn'))
        out = {
            'message_id': self.message_id,
            'model': self.model,
            'session_id': session_id,
            'assistant_uuid': self.assistant_uuid,
            'user_uuid': self.user_uuid,
            'text': ''.join(self.text_parts),
            'thinking': ''.join(self.thinking_parts),
            'thinking_signature': self.thinking_signature,
            'tool_calls': list(self.tool_calls),
            'stop_reason': stop,
            'stop_sequence': self.stop_sequence,
            'usage': dict(self.usage),
            'rate_limits': dict(self.rate_limits),
        }
        if self.error:
            out['stop_reason'] = 'error'
            out['error'] = dict(self.error)
        return out


class ClaudeProcess:
    """Manages one official `claude` CLI process over bidirectional `stream-json` stdio."""

    def __init__(self, claude_bin, cwd, env, model=None, effort=None, thinking=None,
                 system_prompt=None, append_system_prompt=None, tools=None, tool_aliases=None,
                 resume=None, fork_session=False, resume_session_at=None):
        self.claude_bin = str(claude_bin)
        self.cwd = str(cwd)
        self.env = dict(env)
        self.model = model
        self.effort = effort
        self.thinking = thinking
        self.system_prompt = system_prompt
        self.append_system_prompt = append_system_prompt
        self.tools = list(tools or [])
        self.tool_aliases = dict(tool_aliases or {})
        self.resume_arg = resume
        self.fork_session = bool(fork_session)
        self.resume_session_at = resume_session_at

        self.proc = None
        self.reader_task = None
        self.stderr_task = None
        self.stderr_tail = deque(maxlen=40)
        self.closed = False
        self.exit_code = None

        self.session_id = str(resume or '')
        self.init_result = {}
        self.last_rate_limits = {}
        self.last_used = time.monotonic()

        self._write_lock = asyncio.Lock()
        self._pending_controls = {}          # request_id -> Future
        self._turn = None                    # active _TurnState
        self._expected_tool_ids = []         # tool_use_ids awaiting caller tool_result
        self.parked_permissions = {}         # tool_use_id -> ParkedPermission
        self.parked_mcp_calls = deque()      # fallback if tools/call arrives without can_use_tool
        self._parked_event = asyncio.Event()
        self._active_mcp_slot = None         # (expected_wire_name, mcp_result_dict, consumed_future)

        self._wire_to_orig = {}
        self._rebuild_tool_maps()

    def _rebuild_tool_maps(self):
        self._wire_to_orig = {}
        for t in self.tools:
            w = str(t.get('wire_name') or t.get('name') or '')
            o = str(t.get('orig_name') or t.get('name') or w)
            if w:
                self._wire_to_orig[w] = o
                self._wire_to_orig[MCP_TOOL_PREFIX + w] = o

    def is_alive(self):
        return (not self.closed and self.proc is not None and self.proc.returncode is None)

    def has_parked_tools(self):
        return bool(self._expected_tool_ids or self.parked_permissions or self.parked_mcp_calls)

    def expected_tool_ids(self):
        return list(self._expected_tool_ids)

    def _build_argv(self):
        argv = [
            self.claude_bin,
            '--output-format', 'stream-json',
            '--verbose',
            '--input-format', 'stream-json',
            '--include-partial-messages',
            '--tools=',
            '--strict-mcp-config',
            '--setting-sources=',
            '--permission-mode=default',
            '--permission-prompt-tool=stdio',
        ]
        if self.model:
            argv.append('--model=%s' % self.model)
        if self.effort and self.effort in ('low', 'medium', 'high', 'xhigh', 'max'):
            argv.append('--effort=%s' % self.effort)
        if isinstance(self.thinking, dict):
            ttype = self.thinking.get('type')
            if ttype == 'disabled':
                argv.append('--thinking=disabled')
            elif ttype == 'enabled':
                budget = self.thinking.get('budget_tokens')
                if budget is not None and int(budget) > 0:
                    argv.append('--max-thinking-tokens=%d' % int(budget))
                else:
                    argv.append('--thinking=adaptive')
                argv.append('--thinking-display=summarized')
            elif ttype == 'adaptive':
                argv.append('--thinking=adaptive')
                argv.append('--thinking-display=summarized')
        if self.resume_arg:
            argv.append('--resume=%s' % self.resume_arg)
            if self.fork_session:
                argv.append('--fork-session')
            if self.resume_session_at:
                argv.append('--resume-session-at=%s' % self.resume_session_at)
        return argv

    async def start(self, timeout=INIT_TIMEOUT):
        argv = self._build_argv()
        self.proc = await asyncio.create_subprocess_exec(
            *argv,
            cwd=self.cwd,
            env=self.env,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            limit=MAX_LINE,
            start_new_session=True,
        )
        self.reader_task = asyncio.create_task(self._read_stdout())
        self.stderr_task = asyncio.create_task(self._read_stderr())

        init_req = {
            'subtype': 'initialize',
            'sdkMcpServers': [MCP_SERVER_NAME],
        }
        if self.system_prompt is not None:
            init_req['systemPrompt'] = (
                list(self.system_prompt) if isinstance(self.system_prompt, list) else [str(self.system_prompt)]
            )
        if self.append_system_prompt:
            init_req['appendSystemPrompt'] = str(self.append_system_prompt)
        if self.tool_aliases:
            init_req['toolAliases'] = dict(self.tool_aliases)

        resp = await self.send_control_request(init_req, timeout=timeout)
        if isinstance(resp, dict):
            self.init_result = resp
        self.last_used = time.monotonic()
        return self.init_result

    async def _write_line(self, obj):
        if self.closed or self.proc is None or self.proc.stdin is None:
            raise ClaudeRpcError('process_closed', 'claude process stdin is closed', 503)
        raw = (json.dumps(obj, ensure_ascii=False, separators=(',', ':')) + '\n').encode('utf-8')
        async with self._write_lock:
            self.proc.stdin.write(raw)
            await self.proc.stdin.drain()

    async def send_control_request(self, request_body, timeout=30.0):
        rid = 'ctrl_' + secrets.token_hex(8)
        loop = asyncio.get_running_loop()
        fut = loop.create_future()
        self._pending_controls[rid] = fut
        try:
            await self._write_line({
                'type': 'control_request',
                'request_id': rid,
                'request': request_body,
            })
            return await asyncio.wait_for(fut, timeout=timeout)
        except asyncio.TimeoutError:
            self._pending_controls.pop(rid, None)
            raise ClaudeRpcError('control_timeout', 'claude control request %s timed out' % request_body.get('subtype'), 504)
        finally:
            self._pending_controls.pop(rid, None)

    async def _send_control_response(self, request_id, response_payload=None, error=None):
        if error is not None:
            msg = {
                'type': 'control_response',
                'response': {
                    'subtype': 'error',
                    'request_id': request_id,
                    'error': str(error),
                },
            }
        else:
            msg = {
                'type': 'control_response',
                'response': {
                    'subtype': 'success',
                    'request_id': request_id,
                    'response': response_payload if response_payload is not None else {},
                },
            }
        await self._write_line(msg)

    async def set_model(self, model):
        if not model or model == self.model:
            return
        await self.send_control_request({'subtype': 'set_model', 'model': str(model)}, timeout=15.0)
        self.model = str(model)

    async def set_effort(self, effort):
        if not effort or effort == self.effort:
            return
        if effort not in ('low', 'medium', 'high', 'xhigh', 'max'):
            return
        await self.send_control_request({
            'subtype': 'apply_flag_settings',
            'settings': {'effortLevel': str(effort)},
        }, timeout=15.0)
        self.effort = str(effort)

    async def update_tools(self, tools, tool_aliases=None):
        """Update the in-band SDK MCP server's tool catalog and notify Claude CLI live."""
        self.tools = list(tools or [])
        if tool_aliases is not None:
            self.tool_aliases = dict(tool_aliases)
        self._rebuild_tool_maps()
        await self._write_line({
            'type': 'control_request',
            'request_id': 'mcp_notif_' + secrets.token_hex(6),
            'request': {
                'subtype': 'mcp_message',
                'server_name': MCP_SERVER_NAME,
                'message': {
                    'jsonrpc': '2.0',
                    'method': 'notifications/tools/list_changed',
                },
            },
        })

    async def interrupt(self):
        try:
            await self.send_control_request({'subtype': 'interrupt'}, timeout=5.0)
        except Exception:
            pass

    async def _read_stderr(self):
        if self.proc is None or self.proc.stderr is None:
            return
        try:
            while True:
                line = await self.proc.stderr.readline()
                if not line:
                    break
                text = line.decode('utf-8', 'replace').rstrip()
                if text:
                    self.stderr_tail.append(text[:400])
        except Exception:
            pass

    async def _read_stdout(self):
        if self.proc is None or self.proc.stdout is None:
            return
        try:
            while True:
                line = await self.proc.stdout.readline()
                if not line:
                    break
                text = line.decode('utf-8', 'replace').strip()
                if not text:
                    continue
                try:
                    frame = json.loads(text)
                except ValueError:
                    continue
                if not isinstance(frame, dict):
                    continue
                await self._dispatch_frame(frame)
        except asyncio.CancelledError:
            raise
        except Exception as err:
            log('claude_rpc', 'stdout reader error: %s' % err)
        finally:
            self.closed = True
            if self.proc is not None:
                with contextlib.suppress(Exception):
                    self.exit_code = await asyncio.wait_for(self.proc.wait(), timeout=2.0)
            tail = ' | '.join(list(self.stderr_tail)[-4:])
            err = ClaudeRpcError(
                'claude_exited',
                'claude process exited (code=%s)%s' % (self.exit_code, (': ' + tail) if tail else ''),
                502,
            )
            for fut in list(self._pending_controls.values()):
                if not fut.done():
                    fut.set_exception(err)
            self._pending_controls.clear()
            if self._active_mcp_slot is not None:
                _, _, cfut = self._active_mcp_slot
                if not cfut.done():
                    cfut.set_exception(err)
                self._active_mcp_slot = None
            if self._turn is not None and not self._turn.done.done():
                self._turn.done.set_exception(err)
            self._parked_event.set()

    def _finish_turn(self, turn):
        if turn.tool_stop_task is not None and not turn.tool_stop_task.done():
            turn.tool_stop_task.cancel()
        if not turn.done.done():
            if turn.stop_reason == 'tool_use' and turn.tool_calls:
                self._expected_tool_ids = [c['id'] for c in turn.tool_calls if c.get('id')]
            else:
                self._expected_tool_ids = []
            turn.done.set_result(turn.build_result(self.session_id))
        if self._turn is turn:
            self._turn = None
        self.last_used = time.monotonic()

    async def _schedule_tool_stop_finish(self, turn):
        await asyncio.sleep(TOOL_ASSIST_GRACE_SECONDS)
        if self._turn is turn and not turn.done.done():
            self._finish_turn(turn)

    async def _dispatch_frame(self, frame):
        ftype = frame.get('type')
        if frame.get('session_id') and not self.session_id:
            self.session_id = str(frame['session_id'])

        if ftype == 'control_response':
            resp = frame.get('response') or {}
            rid = resp.get('request_id')
            fut = self._pending_controls.pop(rid, None)
            if fut is not None and not fut.done():
                if resp.get('subtype') == 'success':
                    fut.set_result(resp.get('response'))
                else:
                    fut.set_exception(ClaudeRpcError(
                        resp.get('error_code') or 'control_failed',
                        str(resp.get('error') or 'control request failed'),
                        502,
                    ))
            return

        if ftype == 'control_request':
            await self._handle_incoming_control(frame)
            return

        if ftype == 'control_cancel_request':
            rid = frame.get('request_id')
            for tid, parked in list(self.parked_permissions.items()):
                if parked.request_id == rid:
                    self.parked_permissions.pop(tid, None)
            return

        if ftype == 'system':
            if frame.get('subtype') == 'init' and frame.get('session_id'):
                self.session_id = str(frame['session_id'])
            return

        if ftype == 'rate_limit_event':
            info = frame.get('rate_limit_info')
            if isinstance(info, dict):
                rkey = str(info.get('rateLimitType') or 'default')
                self.last_rate_limits[rkey] = dict(info)
                if self._turn is not None:
                    self._turn.rate_limits[rkey] = dict(info)
            return

        if ftype == 'user':
            if self._turn is not None and frame.get('uuid'):
                self._turn.user_uuid = str(frame['uuid'])
            return

        if ftype == 'stream_event':
            turn = self._turn
            if turn is not None and not turn.done.done():
                ev = frame.get('event') or {}
                turn.handle_stream_event(ev)
                if ev.get('type') == 'message_stop' and turn.stop_reason == 'tool_use' and turn.tool_calls:
                    # Wait briefly for the immediately following `assistant` frame carrying `uuid`
                    if turn.tool_stop_task is None:
                        turn.tool_stop_task = asyncio.create_task(self._schedule_tool_stop_finish(turn))
            return

        if ftype == 'assistant':
            turn = self._turn
            if turn is not None and not turn.done.done():
                turn.absorb_assistant_message(frame)
                if turn.stop_reason == 'tool_use' and turn.tool_calls:
                    self._finish_turn(turn)
            return

        if ftype == 'result':
            turn = self._turn
            if turn is not None and not turn.done.done():
                turn.merge_usage(frame.get('usage'))
                if frame.get('is_error') and not turn.error:
                    msg = str(frame.get('result') or frame.get('subtype') or 'claude turn failed')
                    status = 429 if 'rate_limit' in msg.lower() or '429' in msg else 502
                    turn.error = {'status': status, 'code': str(frame.get('subtype') or 'claude_error'), 'message': msg[:500]}
                elif not turn.text_parts and isinstance(frame.get('result'), str) and frame['result']:
                    turn.text_parts.append(frame['result'])
                self._finish_turn(turn)
            return

    async def _handle_incoming_control(self, frame):
        rid = frame.get('request_id')
        req = frame.get('request') or {}
        subtype = req.get('subtype')

        if subtype == 'can_use_tool':
            tool_name = str(req.get('tool_name') or '')
            tool_use_id = str(req.get('tool_use_id') or '')
            tool_input = req.get('input') if isinstance(req.get('input'), dict) else {}
            is_client_tool = (
                tool_name.startswith(MCP_TOOL_PREFIX)
                or tool_name in self._wire_to_orig
                or tool_name in self.tool_aliases
            )
            if not is_client_tool:
                # Fail-closed: never allow any built-in host tool inside the sandbox.
                await self._send_control_response(rid, {
                    'behavior': 'deny',
                    'message': 'Built-in tool %s is disabled in gateway mode.' % tool_name,
                    'interrupt': False,
                    'toolUseID': tool_use_id,
                })
                return
            # Park with zero deadline until the caller returns `tool_result` on the next HTTP turn.
            key = tool_use_id or rid
            self.parked_permissions[key] = ParkedPermission(rid, tool_use_id, tool_name, tool_input)
            self._parked_event.set()
            # If the turn is still waiting for the tool batch stop, finalize now that permission arrived.
            if self._turn is not None and self._turn.stop_reason == 'tool_use' and self._turn.tool_calls:
                self._finish_turn(self._turn)
            return

        if subtype == 'mcp_message':
            await self._handle_mcp_message(rid, req)
            return

        if subtype == 'elicitation':
            await self._send_control_response(rid, {'action': 'decline'})
            return

        # Unknown/unhandled control requests: fail gracefully instead of hanging CLI.
        await self._send_control_response(rid, error='unsupported control request: %s' % subtype)

    async def _handle_mcp_message(self, rid, req):
        server_name = req.get('server_name')
        msg = req.get('message') if isinstance(req.get('message'), dict) else {}
        if server_name != MCP_SERVER_NAME:
            await self._send_control_response(rid, error='unknown sdk mcp server: %s' % server_name)
            return

        method = msg.get('method')
        rpc_id = msg.get('id')
        has_id = 'id' in msg and rpc_id is not None

        if not has_id:
            # JSON-RPC notification (e.g. `notifications/initialized`)
            await self._send_control_response(rid, {
                'mcp_response': {'jsonrpc': '2.0', 'result': {}, 'id': 0},
            })
            return

        if method == 'initialize':
            await self._send_control_response(rid, {
                'mcp_response': {
                    'jsonrpc': '2.0',
                    'id': rpc_id,
                    'result': {
                        'protocolVersion': MCP_PROTOCOL_VERSION,
                        'capabilities': {'tools': {'listChanged': True}},
                        'serverInfo': {'name': MCP_SERVER_NAME, 'version': '1.0.0'},
                    },
                },
            })
            return

        if method == 'ping':
            await self._send_control_response(rid, {
                'mcp_response': {'jsonrpc': '2.0', 'id': rpc_id, 'result': {}},
            })
            return

        if method == 'tools/list':
            mcp_tools = []
            for t in self.tools:
                schema = t.get('input_schema')
                if not isinstance(schema, dict):
                    schema = {'type': 'object', 'properties': {}}
                elif 'type' not in schema:
                    schema = dict(schema, type='object')
                mcp_tools.append({
                    'name': str(t.get('wire_name') or t.get('name') or ''),
                    'description': str(t.get('description') or ''),
                    'inputSchema': schema,
                })
            await self._send_control_response(rid, {
                'mcp_response': {
                    'jsonrpc': '2.0',
                    'id': rpc_id,
                    'result': {'tools': mcp_tools},
                },
            })
            return

        if method == 'tools/call':
            params = msg.get('params') if isinstance(msg.get('params'), dict) else {}
            wire_name = str(params.get('name') or '')
            arguments = params.get('arguments') if isinstance(params.get('arguments'), dict) else {}
            if self._active_mcp_slot is not None:
                _tid, payload, consumed_fut = self._active_mcp_slot
                self._active_mcp_slot = None
                await self._send_control_response(rid, {
                    'mcp_response': {
                        'jsonrpc': '2.0',
                        'id': rpc_id,
                        'result': payload,
                    },
                })
                if not consumed_fut.done():
                    consumed_fut.set_result(True)
                return
            # Dual defense: if CLI invoked tools/call without a preceding can_use_tool, park it here!
            self.parked_mcp_calls.append(ParkedMcpCall(rid, rpc_id, wire_name, arguments))
            self._parked_event.set()
            return

        await self._send_control_response(rid, {
            'mcp_response': {
                'jsonrpc': '2.0',
                'id': rpc_id,
                'error': {'code': -32601, 'message': 'Method not found: %s' % method},
            },
        })

    async def send_user_turn(self, content_blocks, on_event=None, timeout=600.0):
        """Send one user message turn on a clean idle session and await completion."""
        if not self.is_alive():
            raise ClaudeRpcError('process_dead', 'claude process is not running', 503)
        loop = asyncio.get_running_loop()
        turn = _TurnState(on_event, self._wire_to_orig, loop)
        self._turn = turn
        msg = {
            'type': 'user',
            'session_id': self.session_id,
            'message': {
                'role': 'user',
                'content': content_blocks,
            },
            'parent_tool_use_id': None,
        }
        await self._write_line(msg)
        try:
            return await asyncio.wait_for(turn.done, timeout=timeout)
        except asyncio.TimeoutError:
            await self.interrupt()
            raise ClaudeRpcError('turn_timeout', 'claude turn timed out after %ds' % int(timeout), 504)
        finally:
            if self._turn is turn:
                self._turn = None

    async def resume_tool_outputs(self, tool_outputs, extra_user_blocks=None, on_event=None, timeout=600.0):
        """Release parked `can_use_tool` prompts sequentially with exact `tool_result` payloads."""
        if not self.is_alive():
            raise ClaudeRpcError('process_dead', 'claude process is not running', 503)
        loop = asyncio.get_running_loop()
        turn = _TurnState(on_event, self._wire_to_orig, loop)
        self._turn = turn

        # Build lookup by tool_use_id
        by_id = {}
        ordered_outputs = []
        for item in tool_outputs or []:
            tid = str(item.get('tool_use_id') or item.get('call_id') or '')
            if tid:
                by_id[tid] = item
                ordered_outputs.append(item)

        # If extra trailing user text arrived alongside tool_result blocks, append it onto the
        # last tool_result so the model sees it in the exact same continuation without losing turn order.
        if extra_user_blocks and ordered_outputs:
            extra_texts = []
            for blk in extra_user_blocks:
                if isinstance(blk, dict) and blk.get('type') == 'text' and blk.get('text'):
                    extra_texts.append(str(blk['text']))
            if extra_texts:
                last_out = dict(ordered_outputs[-1])
                orig_c = last_out.get('content')
                suffix = '\n\n[User follow-up]\n' + '\n'.join(extra_texts)
                if isinstance(orig_c, str):
                    last_out['content'] = orig_c + suffix
                elif isinstance(orig_c, list):
                    last_out['content'] = list(orig_c) + [{'type': 'text', 'text': suffix}]
                else:
                    last_out['content'] = suffix
                by_id[str(last_out.get('tool_use_id') or last_out.get('call_id') or '')] = last_out

        release_ids = list(self._expected_tool_ids) or [str(o.get('tool_use_id') or o.get('call_id') or '') for o in ordered_outputs]
        self._expected_tool_ids = []

        try:
            for tid in release_ids:
                out_item = by_id.get(tid) or {'tool_use_id': tid, 'content': '', 'is_error': False}
                payload = _format_mcp_tool_result(out_item)

                # Wait briefly if the CLI hasn't emitted can_use_tool / mcp_message yet.
                deadline = time.monotonic() + PARK_WAIT_SECONDS
                while tid not in self.parked_permissions and not self.parked_mcp_calls:
                    if not self.is_alive():
                        raise ClaudeRpcError('process_dead', 'claude exited while waiting for tool park', 502)
                    rem = deadline - time.monotonic()
                    if rem <= 0:
                        raise ClaudeRpcError('tool_park_missing', 'timed out waiting for parked tool %s' % tid, 502)
                    self._parked_event.clear()
                    with contextlib.suppress(asyncio.TimeoutError):
                        await asyncio.wait_for(self._parked_event.wait(), timeout=min(rem, 0.5))

                if tid in self.parked_permissions:
                    parked = self.parked_permissions.pop(tid)
                    consumed_fut = loop.create_future()
                    self._active_mcp_slot = (tid, payload, consumed_fut)
                    await self._send_control_response(parked.request_id, {
                        'behavior': 'allow',
                        'updatedInput': parked.input,
                        'toolUseID': parked.tool_use_id,
                    })
                    try:
                        await asyncio.wait_for(consumed_fut, timeout=MCP_CONSUME_TIMEOUT)
                    except asyncio.TimeoutError:
                        self._active_mcp_slot = None
                        raise ClaudeRpcError('mcp_call_timeout', 'claude did not invoke MCP tool %s after allow' % tid, 504)
                elif self.parked_mcp_calls:
                    # Dual-defense fallback: reply directly to parked tools/call
                    mcp_call = self.parked_mcp_calls.popleft()
                    await self._send_control_response(mcp_call.request_id, {
                        'mcp_response': {
                            'jsonrpc': '2.0',
                            'id': mcp_call.rpc_id,
                            'result': payload,
                        },
                    })

            return await asyncio.wait_for(turn.done, timeout=timeout)
        except asyncio.TimeoutError:
            await self.interrupt()
            raise ClaudeRpcError('turn_timeout', 'claude tool continuation timed out after %ds' % int(timeout), 504)
        finally:
            self._active_mcp_slot = None
            if self._turn is turn:
                self._turn = None

    async def close(self):
        self.closed = True
        if self.proc is not None and self.proc.returncode is None:
            pgid = None
            try:
                pgid = os.getpgid(self.proc.pid)
            except OSError:
                pgid = None
            try:
                if pgid is not None:
                    os.killpg(pgid, signal.SIGTERM)
                else:
                    self.proc.terminate()
            except OSError:
                pass
            try:
                await asyncio.wait_for(self.proc.wait(), timeout=3.0)
            except asyncio.TimeoutError:
                try:
                    if pgid is not None:
                        os.killpg(pgid, signal.SIGKILL)
                    else:
                        self.proc.kill()
                except OSError:
                    pass
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(self.proc.wait(), timeout=2.0)
        for task in (self.reader_task, self.stderr_task):
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
