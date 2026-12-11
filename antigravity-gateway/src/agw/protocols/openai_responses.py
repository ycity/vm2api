"""OpenAI Responses: POST /v1/responses."""
import json

from ..api import ApiError, estimate_tokens, new_id, now, sse, token_counts
from .openai_chat import FINISH, _error_body, _tool_choice

STATUS = {'end_turn': 'completed', 'tool_use': 'completed', 'max_tokens': 'incomplete', 'cancelled': 'completed',
          'refusal': 'incomplete'}


def _text_parts(content):
    if isinstance(content, str):
        return [{'type': 'text', 'text': content}]
    parts = []
    for item in content if isinstance(content, list) else []:
        kind = item.get('type')
        if kind in ('input_text', 'output_text', 'text', 'summary_text'):
            parts.append({'type': 'text', 'text': item.get('text') or ''})
        elif kind == 'input_image':
            from ..protocols import data_url
            parts.append(data_url(item.get('image_url')))
        elif kind == 'refusal':
            parts.append({'type': 'text', 'text': item.get('refusal') or ''})
        else:
            raise ApiError(400, 'unsupported content type %r' % kind, param='input')
    return parts


def parse(body, params, query):
    items = body.get('input')
    if isinstance(items, str):
        items = [{'type': 'message', 'role': 'user', 'content': items}]
    if not isinstance(items, list) or not items:
        raise ApiError(400, 'input must be a non-empty list or a string', param='input')
    instructions = body.get('instructions')
    system = [{'role': 'system', 'content': [{'type': 'text', 'text': instructions}]}] if instructions else []
    messages, names = [], {}
    for item in items:
        kind = item.get('type') or ('message' if isinstance(item, dict) and 'role' in item else None)
        if kind == 'message':
            role = item.get('role')
            parts = _text_parts(item.get('content'))
            if role in ('system', 'developer'):
                system.append({'role': 'system', 'content': parts})
            elif role == 'user':
                messages.append({'role': 'user', 'content': parts})
            elif role == 'assistant':
                messages.append({'role': 'assistant', 'content': [part for part in parts if part['type'] == 'text'], 'tool_calls': []})
            else:
                raise ApiError(400, 'unsupported role %r' % role, param='input')
        elif kind == 'function_call':
            names[item.get('call_id')] = item.get('name') or ''
            calls = {'id': item.get('call_id') or item.get('id') or new_id('call'), 'name': item.get('name') or '',
                     'arguments': item.get('arguments') if isinstance(item.get('arguments'), str) else json.dumps(item.get('arguments') or {})}
            if messages and messages[-1]['role'] == 'assistant':
                messages[-1]['tool_calls'].append(calls)
            else:
                messages.append({'role': 'assistant', 'content': [], 'tool_calls': [calls]})
        elif kind == 'function_call_output':
            output = item.get('output')
            text = output if isinstance(output, str) else json.dumps(output, ensure_ascii=False)
            messages.append({'role': 'tool', 'name': names.get(item.get('call_id'), ''), 'content': [{'type': 'text', 'text': text}]})
        elif kind == 'reasoning':
            continue
        else:
            raise ApiError(400, 'unsupported input item type %r' % kind, param='input')
    tools = []
    for tool in body.get('tools') or []:
        if tool.get('type') != 'function':
            raise ApiError(400, 'only function tools are supported', param='tools')
        source = tool.get('function') if 'function' in tool else tool
        tools.append({'name': source.get('name') or '', 'description': source.get('description') or '',
                      'parameters': source.get('parameters')})
    reasoning = body.get('reasoning') if isinstance(body.get('reasoning'), dict) else {}
    request = {'model': body.get('model') or '', 'system_messages': system, 'messages': messages, 'tools': tools,
               'tool_choice': _tool_choice(body.get('tool_choice')), 'effort': reasoning.get('effort'),
               'sticky': body.get('user')}
    return request, {'stream': bool(body.get('stream'))}


def _items(result):
    items = []
    if result.text or not result.tool_calls:
        items.append({'id': new_id('msg'), 'type': 'message', 'status': 'completed', 'role': 'assistant',
                      'content': [{'type': 'output_text', 'text': result.text, 'annotations': [], 'logprobs': []}]})
    for call in result.tool_calls:
        items.append({'id': new_id('fc'), 'type': 'function_call', 'status': 'completed', 'call_id': call['id'],
                      'name': call['name'], 'arguments': call['arguments']})
    return items


def _usage(request, result):
    prompt, completion = token_counts(result, request)
    cached = (result.usage or {}).get('cached') or 0
    # OpenAI Responses input_tokens includes input_tokens_details.cached_tokens.
    total_prompt = prompt + cached
    return {'input_tokens': total_prompt, 'output_tokens': completion, 'total_tokens': total_prompt + completion,
            'input_tokens_details': {'cached_tokens': cached},
            'output_tokens_details': {'reasoning_tokens': (result.usage or {}).get('reasoning', 0)}}


def _response(result, request, model):
    items = _items(result)
    status = STATUS.get(result.stop, 'completed')
    body = {'id': new_id('resp'), 'object': 'response', 'created_at': now(), 'status': status, 'model': model,
            'output': items, 'parallel_tool_calls': True, 'usage': _usage(request, result),
            'metadata': {}, 'temperature': None, 'top_p': None, 'tools': [], 'tool_choice': 'auto'}
    if status == 'incomplete':
        body['incomplete_details'] = {'reason': 'max_output_tokens' if result.stop == 'max_tokens' else 'content_filter'}
    return body


def reply(result, request, model, options):
    return _response(result, request, model)


class Stream:
    """Responses events. One message item for text, then one function-call item per call."""

    def __init__(self, request, model, options):
        self.request, self.model = request, model
        self.sequence = 0
        self.snapshot = {'id': new_id('resp'), 'output': []}
        self.text = ''
        self.item = None

    def _event(self, kind, **fields):
        self.sequence += 1
        return sse(kind, dict({'type': kind, 'sequence_number': self.sequence}, **fields))

    def _message(self):
        item = {'id': new_id('msg'), 'type': 'message', 'status': 'in_progress', 'role': 'assistant', 'content': []}
        self.snapshot['output'].append(item)
        self.item = (len(self.snapshot['output']) - 1, item['id'])
        index, item_id = self.item
        return (self._event('response.output_item.added', output_index=index, item=item)
                + self._event('response.content_part.added', item_id=item_id, output_index=index, content_index=0,
                              part={'type': 'output_text', 'text': '', 'annotations': []}))

    def start(self):
        head = {'response': dict(self.snapshot, object='response', created_at=now(), status='in_progress',
                                 model=self.model, output=[])}
        return self._event('response.created', **head) + self._event('response.in_progress', **head)

    def event(self, kind, value):
        if kind == 'text':
            data = self._message() if self.item is None else b''
            self.text += value
            index, item_id = self.item
            part = self.snapshot['output'][index]
            part['content'] = [{'type': 'output_text', 'text': self.text, 'annotations': []}]
            return data + self._event('response.output_text.delta', item_id=item_id, output_index=index, content_index=0, delta=value)
        if kind == 'tool_calls':
            data = self._close_message()
            for call in value:
                item = {'id': new_id('fc'), 'type': 'function_call', 'status': 'in_progress', 'call_id': call['id'],
                        'name': call['name'], 'arguments': ''}
                self.snapshot['output'].append(item)
                index = len(self.snapshot['output']) - 1
                item['status'] = 'completed'
                item['arguments'] = call['arguments']
                data += (self._event('response.output_item.added', output_index=index, item=dict(item, arguments=''))
                         + self._event('response.function_call_arguments.delta', item_id=item['id'], output_index=index, delta=call['arguments'])
                         + self._event('response.function_call_arguments.done', item_id=item['id'], output_index=index, arguments=call['arguments'])
                         + self._event('response.output_item.done', output_index=index, item=dict(item)))
            return data
        return b''

    def _close_message(self):
        if self.item is None:
            return b''
        index, item_id = self.item
        self.item = None
        part = self.snapshot['output'][index]
        part['status'] = 'completed'
        return (self._event('response.output_text.done', item_id=item_id, output_index=index, content_index=0, text=self.text)
                + self._event('response.content_part.done', item_id=item_id, output_index=index, content_index=0, part=part['content'][0])
                + self._event('response.output_item.done', output_index=index, item=part))

    def end(self, result):
        data = self._close_message()
        if not self.snapshot['output']:
            data += self._message() + self._close_message()
        body = dict(self.snapshot, object='response', created_at=now(), status=STATUS.get(result.stop, 'completed'),
                    model=self.model, parallel_tool_calls=True, usage=_usage(self.request, result))
        return data + self._event('response.completed', response=body)

    def error(self, problem):
        failed = dict(self.snapshot, object='response', created_at=now(), status='failed', model=self.model, output=[], error={'code': problem.kind, 'message': str(problem)})
        return self._event('response.failed', response=failed)


def error(problem):
    return problem.status, {'error': _error_body(problem)}


def count(request):
    return estimate_tokens(json.dumps(request, ensure_ascii=False))
