"""OpenAI Chat Completions (`/v1/chat/completions`) adapter over the Responses parser."""
import json

from ..api import ApiError, estimate_tokens, new_id, now, sse, token_counts
from . import openai_responses


def parse(body, headers=None):
    if not isinstance(body, dict):
        raise ApiError(400, 'request body must be a JSON object', 'invalid_request_error')
    messages = body.get('messages')
    if not isinstance(messages, list) or not messages:
        raise ApiError(400, 'messages must be a non-empty list', 'invalid_request_error', param='messages')
    items = []
    for msg in messages:
        if not isinstance(msg, dict):
            continue
        role = msg.get('role')
        content = msg.get('content')
        if role in ('system', 'developer', 'user'):
            items.append({'type': 'message', 'role': role, 'content': content if content is not None else ''})
        elif role == 'assistant':
            if content:
                items.append({'type': 'message', 'role': 'assistant', 'content': content})
            for tc in msg.get('tool_calls') or []:
                fn = tc.get('function') if isinstance(tc, dict) else {}
                items.append({
                    'type': 'function_call',
                    'call_id': tc.get('id') or new_id('call'),
                    'name': (fn or {}).get('name') or '',
                    'arguments': (fn or {}).get('arguments') or '{}',
                })
        elif role == 'tool':
            items.append({
                'type': 'function_call_output',
                'call_id': msg.get('tool_call_id') or '',
                'output': content if isinstance(content, str) else json.dumps(content, ensure_ascii=False),
            })
    resp_body = {
        'model': body.get('model'),
        'input': items,
        'stream': bool(body.get('stream', False)),
        'tools': body.get('tools') or [],
        'service_tier': body.get('service_tier'),
    }
    for k in ('prompt_cache_key', 'conversation_id', 'session_id'):
        if body.get(k):
            resp_body[k] = body[k]
    if body.get('reasoning_effort'):
        resp_body['reasoning'] = {'effort': body['reasoning_effort']}
    rf = body.get('response_format')
    if isinstance(rf, dict) and rf.get('type') == 'json_schema' and isinstance(rf.get('json_schema'), dict):
        js = rf['json_schema']
        if isinstance(js.get('schema'), dict):
            resp_body['text'] = {'format': {'type': 'json_schema', 'name': js.get('name') or 'output', 'strict': js.get('strict'), 'schema': js['schema']}}
    return openai_responses.parse(resp_body, headers=headers)


def format_json(parsed_req, result):
    cid = new_id('chatcmpl')
    text = result.get('text') or ''
    tool_calls = []
    tool_maps = parsed_req.get('tool_maps')
    for call in result.get('tool_calls') or []:
        orig_ns, orig_name = openai_responses.restore_tool_call(call, tool_maps)
        args = call.get('arguments')
        if not isinstance(args, str):
            args = json.dumps(args if args is not None else {}, ensure_ascii=False)
        tool_calls.append({
            'id': call.get('call_id') or new_id('call'),
            'type': 'function',
            'function': {'name': openai_responses._full_name(orig_name, orig_ns), 'arguments': args},
        })
    message = {'role': 'assistant', 'content': text or (None if tool_calls else '')}
    if tool_calls:
        message['tool_calls'] = tool_calls
    if result.get('reasoning_summary') or result.get('reasoning'):
        message['reasoning_content'] = result.get('reasoning_summary') or result.get('reasoning')
    stop = result.get('stop_reason') or 'end_turn'
    finish = 'tool_calls' if tool_calls or stop == 'tool_use' else ('length' if stop == 'max_tokens' else 'stop')
    c = token_counts(result.get('usage'), fallback_in=parsed_req.get('estimated_input_tokens', 0),
                     fallback_out=estimate_tokens(text))
    return {
        'id': cid,
        'object': 'chat.completion',
        'created': now(),
        'model': parsed_req['model'],
        'choices': [{'index': 0, 'message': message, 'finish_reason': finish}],
        'usage': {
            'prompt_tokens': c['input_tokens'],
            'completion_tokens': c['output_tokens'],
            'total_tokens': c['total_tokens'],
            'prompt_tokens_details': {'cached_tokens': c['cached_tokens']},
            'completion_tokens_details': {'reasoning_tokens': c['reasoning_tokens']},
        },
    }


class StreamEmitter:
    def __init__(self, parsed_req):
        self.parsed_req = parsed_req
        self.cid = new_id('chatcmpl')
        self.created = now()
        self.sent_role = False
        self.call_idx = 0

    def _chunk(self, delta, finish_reason=None, usage=None):
        payload = {
            'id': self.cid,
            'object': 'chat.completion.chunk',
            'created': self.created,
            'model': self.parsed_req['model'],
            'choices': [{'index': 0, 'delta': delta, 'finish_reason': finish_reason}] if delta is not None else [],
        }
        if usage is not None:
            payload['usage'] = usage
        return sse(None, payload)

    def on_event(self, event):
        frames = []
        kind = event.get('type')
        if kind == 'text_delta':
            delta = {'content': event.get('delta') or ''}
            if not self.sent_role:
                delta['role'] = 'assistant'
                self.sent_role = True
            frames.append(self._chunk(delta))
        elif kind in ('reasoning_summary_delta', 'reasoning_delta'):
            delta = {'reasoning_content': event.get('delta') or ''}
            if not self.sent_role:
                delta['role'] = 'assistant'
                self.sent_role = True
            frames.append(self._chunk(delta))
        elif kind == 'tool_call':
            call = event.get('call') or {}
            orig_ns, orig_name = openai_responses.restore_tool_call(call, self.parsed_req.get('tool_maps'))
            args = call.get('arguments')
            if not isinstance(args, str):
                args = json.dumps(args if args is not None else {}, ensure_ascii=False)
            delta = {
                'tool_calls': [{
                    'index': self.call_idx,
                    'id': call.get('call_id') or new_id('call'),
                    'type': 'function',
                    'function': {'name': openai_responses._full_name(orig_name, orig_ns), 'arguments': args},
                }]
            }
            if not self.sent_role:
                delta['role'] = 'assistant'
                self.sent_role = True
            self.call_idx += 1
            frames.append(self._chunk(delta))
        return frames

    def finish(self, result):
        frames = []
        stop = result.get('stop_reason') or 'end_turn'
        finish = 'tool_calls' if self.call_idx > 0 or stop == 'tool_use' else ('length' if stop == 'max_tokens' else 'stop')
        frames.append(self._chunk({}, finish_reason=finish))
        c = token_counts(result.get('usage'), fallback_in=self.parsed_req.get('estimated_input_tokens', 0))
        frames.append(self._chunk(None, usage={
            'prompt_tokens': c['input_tokens'],
            'completion_tokens': c['output_tokens'],
            'total_tokens': c['total_tokens'],
        }))
        frames.append(sse(None, '[DONE]'))
        return frames
