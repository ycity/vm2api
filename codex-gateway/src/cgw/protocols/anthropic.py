"""Anthropic Messages (`/v1/messages`) adapter for direct codex-gateway usage."""
import json

from ..api import ApiError, estimate_tokens, new_id, sse, token_counts
from . import openai_responses


def parse(body, headers=None):
    if not isinstance(body, dict):
        raise ApiError(400, 'request body must be a JSON object', 'invalid_request_error')
    messages = body.get('messages')
    if not isinstance(messages, list) or not messages:
        raise ApiError(400, 'messages must be a non-empty list', 'invalid_request_error', param='messages')
    sys_raw = body.get('system')
    instructions = ''
    if isinstance(sys_raw, str):
        instructions = sys_raw
    elif isinstance(sys_raw, list):
        instructions = '\n'.join(str(b.get('text') or '') for b in sys_raw if isinstance(b, dict) and b.get('type') == 'text')
    items = []
    for msg in messages:
        if not isinstance(msg, dict):
            continue
        role = msg.get('role')
        content = msg.get('content')
        if isinstance(content, str):
            items.append({'type': 'message', 'role': role, 'content': content})
            continue
        text_parts = []
        for block in content if isinstance(content, list) else []:
            if not isinstance(block, dict):
                continue
            btype = block.get('type')
            if btype == 'text':
                text_parts.append({'type': 'input_text' if role == 'user' else 'output_text', 'text': str(block.get('text') or '')})
            elif btype == 'image' and isinstance(block.get('source'), dict):
                src = block['source']
                if src.get('type') == 'base64' and src.get('data'):
                    mt = src.get('media_type') or 'image/png'
                    text_parts.append({'type': 'input_image', 'image_url': 'data:%s;base64,%s' % (mt, src['data'])})
            elif btype == 'tool_use':
                if text_parts:
                    items.append({'type': 'message', 'role': role, 'content': text_parts})
                    text_parts = []
                items.append({
                    'type': 'function_call',
                    'call_id': block.get('id') or new_id('toolu'),
                    'name': block.get('name') or '',
                    'arguments': json.dumps(block.get('input') or {}, ensure_ascii=False),
                })
            elif btype == 'tool_result':
                if text_parts:
                    items.append({'type': 'message', 'role': role, 'content': text_parts})
                    text_parts = []
                items.append({
                    'type': 'function_call_output',
                    'call_id': block.get('tool_use_id') or '',
                    'output': block.get('content') if isinstance(block.get('content'), str)
                    else json.dumps(block.get('content') or '', ensure_ascii=False),
                })
        if text_parts:
            items.append({'type': 'message', 'role': role, 'content': text_parts})

    tools = []
    for t in body.get('tools') or []:
        if isinstance(t, dict) and t.get('name'):
            tools.append({
                'type': 'function',
                'name': t['name'],
                'description': str(t.get('description') or ''),
                'parameters': t.get('input_schema') or {'type': 'object', 'properties': {}},
            })

    resp_body = {
        'model': body.get('model'),
        'instructions': instructions,
        'input': items,
        'stream': bool(body.get('stream', False)),
        'tools': tools,
    }
    return openai_responses.parse(resp_body, headers=headers)


def format_json(parsed_req, result):
    blocks = []
    rs = result.get('reasoning_summary') or result.get('reasoning') or ''
    if rs:
        blocks.append({'type': 'thinking', 'thinking': rs})
    text = result.get('text') or ''
    if text:
        blocks.append({'type': 'text', 'text': text})
    tool_maps = parsed_req.get('tool_maps')
    for call in result.get('tool_calls') or []:
        orig_ns, orig_name = openai_responses.restore_tool_call(call, tool_maps)
        try:
            inp = json.loads(call.get('arguments') or '{}')
        except ValueError:
            inp = {}
        blocks.append({
            'type': 'tool_use',
            'id': call.get('call_id') or new_id('toolu'),
            'name': openai_responses._full_name(orig_name, orig_ns),
            'input': inp if isinstance(inp, dict) else {'value': inp},
        })
    stop = result.get('stop_reason') or 'end_turn'
    stop_reason = 'tool_use' if (result.get('tool_calls') or stop == 'tool_use') else ('max_tokens' if stop == 'max_tokens' else 'end_turn')
    c = token_counts(result.get('usage'), fallback_in=parsed_req.get('estimated_input_tokens', 0),
                     fallback_out=estimate_tokens(text))
    uncached = max(0, c['input_tokens'] - c['cached_tokens'])
    return {
        'id': new_id('msg'),
        'type': 'message',
        'role': 'assistant',
        'model': parsed_req['model'],
        'content': blocks,
        'stop_reason': stop_reason,
        'stop_sequence': None,
        'usage': {
            'input_tokens': uncached,
            'cache_read_input_tokens': c['cached_tokens'],
            'output_tokens': c['output_tokens'],
        },
    }


class StreamEmitter:
    def __init__(self, parsed_req):
        self.parsed_req = parsed_req
        self.mid = new_id('msg')
        self.started = False
        self.block_index = 0
        self.open_kind = None
        self.has_tools = False

    def _start(self):
        if self.started:
            return []
        self.started = True
        return [sse('message_start', {
            'type': 'message_start',
            'message': {
                'id': self.mid, 'type': 'message', 'role': 'assistant', 'content': [],
                'model': self.parsed_req['model'], 'stop_reason': None, 'stop_sequence': None,
                'usage': {'input_tokens': self.parsed_req.get('estimated_input_tokens', 0), 'output_tokens': 0},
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
        frames = []
        kind = event.get('type')
        if kind in ('reasoning_summary_delta', 'reasoning_delta'):
            delta = event.get('delta') or ''
            if not delta:
                return []
            frames.extend(self._start())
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
            frames.extend(self._start())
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
            orig_ns, orig_name = openai_responses.restore_tool_call(call, self.parsed_req.get('tool_maps'))
            frames.extend(self._start())
            frames.extend(self._close_open())
            self.has_tools = True
            args = call.get('arguments') or '{}'
            if not isinstance(args, str):
                args = json.dumps(args, ensure_ascii=False)
            frames.append(sse('content_block_start', {
                'type': 'content_block_start', 'index': self.block_index,
                'content_block': {'type': 'tool_use', 'id': call.get('call_id') or new_id('toolu'),
                                  'name': openai_responses._full_name(orig_name, orig_ns), 'input': {}},
            }))
            frames.append(sse('content_block_delta', {
                'type': 'content_block_delta', 'index': self.block_index,
                'delta': {'type': 'input_json_delta', 'partial_json': args},
            }))
            frames.append(sse('content_block_stop', {'type': 'content_block_stop', 'index': self.block_index}))
            self.block_index += 1
        return frames

    def finish(self, result):
        frames = self._start()
        frames.extend(self._close_open())
        stop = result.get('stop_reason') or 'end_turn'
        stop_reason = 'tool_use' if (self.has_tools or stop == 'tool_use') else ('max_tokens' if stop == 'max_tokens' else 'end_turn')
        c = token_counts(result.get('usage'), fallback_in=self.parsed_req.get('estimated_input_tokens', 0))
        frames.append(sse('message_delta', {
            'type': 'message_delta',
            'delta': {'stop_reason': stop_reason, 'stop_sequence': None},
            'usage': {
                'input_tokens': max(0, c['input_tokens'] - c['cached_tokens']),
                'cache_read_input_tokens': c['cached_tokens'],
                'output_tokens': c['output_tokens'],
            },
        }))
        frames.append(sse('message_stop', {'type': 'message_stop'}))
        return frames
