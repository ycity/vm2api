"""Native Anthropic Messages (`/v1/messages` & `/v1/messages/count_tokens`) protocol adapter.

Because official `claude` CLI emits native `BetaRawMessageStreamEvent` frames when invoked with
`--include-partial-messages`, `StreamEmitter` passes through real Anthropic SSE frames (including
`thinking_delta`, `signature_delta`, `text_delta`, `input_json_delta`, and exact cache usage) with
transparent tool-name restoration, while falling back cleanly to synthesis if partial frames are
absent."""
import json

from ..api import ApiError, estimate_tokens, new_id, sse, token_counts
from . import common


def _parse_system(raw):
    if raw is None:
        return None
    if isinstance(raw, str):
        text = raw.strip()
        return [text] if text else None
    if isinstance(raw, list):
        blocks = []
        for item in raw:
            if isinstance(item, str) and item.strip():
                blocks.append(item)
            elif isinstance(item, dict) and item.get('type') == 'text':
                t = str(item.get('text') or '')
                if t:
                    blocks.append(t)
        return blocks if blocks else None
    return None


def _normalize_content(content):
    if isinstance(content, str):
        return [{'type': 'text', 'text': content}]
    if not isinstance(content, list):
        return [{'type': 'text', 'text': str(content or '')}]
    out = []
    for blk in content:
        if isinstance(blk, str):
            out.append({'type': 'text', 'text': blk})
        elif isinstance(blk, dict):
            btype = blk.get('type')
            if btype == 'text':
                out.append({'type': 'text', 'text': str(blk.get('text') or '')})
            elif btype == 'thinking':
                out.append({
                    'type': 'thinking',
                    'thinking': str(blk.get('thinking') or ''),
                    'signature': str(blk.get('signature') or ''),
                })
            elif btype == 'image' and isinstance(blk.get('source'), dict):
                out.append({'type': 'image', 'source': dict(blk['source'])})
            elif btype == 'tool_use':
                out.append({
                    'type': 'tool_use',
                    'id': str(blk.get('id') or new_id('toolu')),
                    'name': str(blk.get('name') or ''),
                    'input': blk.get('input') if isinstance(blk.get('input'), dict) else {},
                })
            elif btype == 'tool_result':
                out.append({
                    'type': 'tool_result',
                    'tool_use_id': str(blk.get('tool_use_id') or ''),
                    'content': blk.get('content'),
                    'is_error': bool(blk.get('is_error', False)),
                })
    return out


def parse(body, headers=None):
    if not isinstance(body, dict):
        raise ApiError(400, 'request body must be a JSON object', 'invalid_request_error')
    raw_messages = body.get('messages')
    if not isinstance(raw_messages, list) or not raw_messages:
        raise ApiError(400, 'messages must be a non-empty list', 'invalid_request_error', param='messages')

    output_cfg = body.get('output_config') if isinstance(body.get('output_config'), dict) else {}
    explicit_effort = output_cfg.get('effort') or body.get('effort')
    model, effort = common.split_model_and_effort(body.get('model'), explicit_effort=explicit_effort)
    system_prompt = _parse_system(body.get('system'))

    messages = []
    for msg in raw_messages:
        if not isinstance(msg, dict):
            continue
        role = str(msg.get('role') or 'user').strip().lower()
        if role not in ('user', 'assistant'):
            continue
        blocks = _normalize_content(msg.get('content'))
        if messages and messages[-1]['role'] == role:
            messages[-1]['content'].extend(blocks)
        else:
            messages.append({'role': role, 'content': blocks})
    if not messages:
        raise ApiError(400, 'messages must contain at least one user or assistant message', 'invalid_request_error')

    raw_tools = []
    for t in body.get('tools') or []:
        if not isinstance(t, dict):
            continue
        ttype = str(t.get('type') or '')
        # Skip server-hosted Anthropic tools (e.g. web_search_20250305) that lack custom input_schema
        if ttype and ttype != 'custom' and 'input_schema' not in t:
            continue
        tname = str(t.get('name') or '').strip()
        if not tname:
            continue
        raw_tools.append({
            'orig_name': tname,
            'orig_ns': '',
            'description': str(t.get('description') or ''),
            'input_schema': t.get('input_schema') or {'type': 'object', 'properties': {}},
            'tool_kind': 'function',
        })
    tools, tool_maps, tool_aliases = common.build_tool_specs(raw_tools)

    thinking = body.get('thinking') if isinstance(body.get('thinking'), dict) else None
    prefix_hashes = common.compute_prefix_hashes(messages)
    trailing_tool_outputs, trailing_user_blocks = common.extract_trailing_tool_outputs(messages)
    session_key = common.derive_session_key(body, headers, system_prompt, messages)
    est_in = common.estimate_request_tokens(system_prompt, messages, tools)

    return {
        'protocol': 'anthropic',
        'model': model,
        'effort': effort,
        'thinking': thinking,
        'system_prompt': system_prompt,
        'append_system_prompt': None,
        'tools': tools,
        'tool_maps': tool_maps,
        'tool_aliases': tool_aliases,
        'messages': messages,
        'prefix_hashes': prefix_hashes,
        'trailing_tool_outputs': trailing_tool_outputs,
        'trailing_user_blocks': trailing_user_blocks,
        'session_key': session_key,
        'stream': bool(body.get('stream', False)),
        'estimated_input_tokens': est_in,
    }


def count_tokens(body, headers=None):
    parsed = parse(body, headers=headers)
    return {'input_tokens': max(1, int(parsed['estimated_input_tokens']))}


def format_json(parsed_req, result):
    blocks = []
    thinking = result.get('thinking') or ''
    sig = result.get('thinking_signature') or ''
    if thinking:
        tb = {'type': 'thinking', 'thinking': thinking}
        if sig:
            tb['signature'] = sig
        blocks.append(tb)
    text = result.get('text') or ''
    if text:
        blocks.append({'type': 'text', 'text': text})
    for call in result.get('tool_calls') or []:
        inp = call.get('input')
        if not isinstance(inp, dict):
            try:
                inp = json.loads(call.get('arguments') or '{}')
            except ValueError:
                inp = {}
        blocks.append({
            'type': 'tool_use',
            'id': call.get('id') or call.get('call_id') or new_id('toolu'),
            'name': call.get('name') or '',
            'input': inp if isinstance(inp, dict) else {'value': inp},
        })
    stop = result.get('stop_reason') or ('tool_use' if result.get('tool_calls') else 'end_turn')
    c = token_counts(result.get('usage'), fallback_in=parsed_req.get('estimated_input_tokens', 0),
                     fallback_out=estimate_tokens(text))
    usage = {
        'input_tokens': c['uncached_input_tokens'],
        'cache_creation_input_tokens': c['cache_creation_input_tokens'],
        'cache_read_input_tokens': c['cache_read_input_tokens'],
        'output_tokens': c['output_tokens'],
    }
    return {
        'id': result.get('message_id') or new_id('msg'),
        'type': 'message',
        'role': 'assistant',
        'model': result.get('model') or parsed_req['model'],
        'content': blocks,
        'stop_reason': stop,
        'stop_sequence': result.get('stop_sequence'),
        'usage': usage,
    }


class StreamEmitter:
    """Emits native Anthropic SSE frames directly from Claude CLI `stream_event` frames."""

    def __init__(self, parsed_req):
        self.parsed_req = parsed_req
        self.mid = new_id('msg')
        self.saw_native_stream = False
        self.sent_message_start = False
        self.sent_message_stop = False
        self.block_index = 0
        self.open_kind = None
        self.has_tools = False

    def _start_fallback(self):
        if self.sent_message_start:
            return []
        self.sent_message_start = True
        return [sse('message_start', {
            'type': 'message_start',
            'message': {
                'id': self.mid,
                'type': 'message',
                'role': 'assistant',
                'content': [],
                'model': self.parsed_req['model'],
                'stop_reason': None,
                'stop_sequence': None,
                'usage': {
                    'input_tokens': self.parsed_req.get('estimated_input_tokens', 0),
                    'cache_creation_input_tokens': 0,
                    'cache_read_input_tokens': 0,
                    'output_tokens': 0,
                },
            },
        })]

    def _close_open(self):
        if self.open_kind is None:
            return []
        frame = sse('content_block_stop', {'type': 'content_block_stop', 'index': self.block_index})
        self.block_index += 1
        self.open_kind = None
        return [frame]

    def on_event(self, event):
        kind = event.get('type')
        if kind == 'stream_event':
            ev = event.get('event')
            if not isinstance(ev, dict):
                return []
            etype = str(ev.get('type') or '')
            if not etype:
                return []
            self.saw_native_stream = True
            if etype == 'message_start':
                self.sent_message_start = True
            elif etype == 'message_stop':
                self.sent_message_stop = True
            return [sse(etype, ev)]

        # If native stream_event is flowing, ignore duplicate synthesized high-level events
        if self.saw_native_stream:
            return []

        frames = []
        if kind == 'thinking_delta':
            delta = event.get('delta') or ''
            if not delta:
                return []
            frames.extend(self._start_fallback())
            if self.open_kind != 'thinking':
                frames.extend(self._close_open())
                self.open_kind = 'thinking'
                frames.append(sse('content_block_start', {
                    'type': 'content_block_start', 'index': self.block_index,
                    'content_block': {'type': 'thinking', 'thinking': ''},
                }))
            frames.append(sse('content_block_delta', {
                'type': 'content_block_delta', 'index': self.block_index,
                'delta': {'type': 'thinking_delta', 'thinking': delta},
            }))
        elif kind == 'text_delta':
            delta = event.get('delta') or ''
            if not delta:
                return []
            frames.extend(self._start_fallback())
            if self.open_kind != 'text':
                frames.extend(self._close_open())
                self.open_kind = 'text'
                frames.append(sse('content_block_start', {
                    'type': 'content_block_start', 'index': self.block_index,
                    'content_block': {'type': 'text', 'text': ''},
                }))
            frames.append(sse('content_block_delta', {
                'type': 'content_block_delta', 'index': self.block_index,
                'delta': {'type': 'text_delta', 'text': delta},
            }))
        elif kind == 'tool_call':
            call = event.get('call') or {}
            frames.extend(self._start_fallback())
            frames.extend(self._close_open())
            self.has_tools = True
            args = call.get('arguments') or json.dumps(call.get('input') or {}, ensure_ascii=False)
            frames.append(sse('content_block_start', {
                'type': 'content_block_start', 'index': self.block_index,
                'content_block': {
                    'type': 'tool_use',
                    'id': call.get('id') or call.get('call_id') or new_id('toolu'),
                    'name': call.get('name') or '',
                    'input': {},
                },
            }))
            frames.append(sse('content_block_delta', {
                'type': 'content_block_delta', 'index': self.block_index,
                'delta': {'type': 'input_json_delta', 'partial_json': args},
            }))
            frames.append(sse('content_block_stop', {'type': 'content_block_stop', 'index': self.block_index}))
            self.block_index += 1
        return frames

    def finish(self, result):
        if self.sent_message_stop:
            return []
        frames = self._start_fallback()
        frames.extend(self._close_open())
        stop = result.get('stop_reason') or ('tool_use' if (self.has_tools or result.get('tool_calls')) else 'end_turn')
        c = token_counts(result.get('usage'), fallback_in=self.parsed_req.get('estimated_input_tokens', 0))
        frames.append(sse('message_delta', {
            'type': 'message_delta',
            'delta': {'stop_reason': stop, 'stop_sequence': result.get('stop_sequence')},
            'usage': {
                'input_tokens': c['uncached_input_tokens'],
                'cache_creation_input_tokens': c['cache_creation_input_tokens'],
                'cache_read_input_tokens': c['cache_read_input_tokens'],
                'output_tokens': c['output_tokens'],
            },
        }))
        frames.append(sse('message_stop', {'type': 'message_stop'}))
        self.sent_message_stop = True
        return frames
