"""Anthropic Messages: POST /v1/messages, POST /v1/messages/count_tokens, GET /v1/models."""
import json

from ..api import ApiError, estimate_tokens, new_id, now, sse, token_counts

STOP = {'end_turn': 'end_turn', 'tool_use': 'tool_use', 'max_tokens': 'max_tokens', 'cancelled': 'end_turn',
        'refusal': 'refusal'}
ERRORS = {400: 'invalid_request_error', 401: 'authentication_error', 403: 'permission_error', 404: 'not_found_error',
          413: 'request_too_large', 429: 'rate_limit_error', 503: 'overloaded_error', 529: 'overloaded_error'}


def _tool_choice(value):
    kind = (value or {}).get('type', 'auto')
    if kind == 'auto':
        return 'auto'
    if kind == 'any':
        return 'required'
    if kind == 'tool' and value.get('name'):
        return {'name': value['name']}
    if kind == 'none':
        return 'none'
    raise ApiError(400, 'unsupported tool_choice', param='tool_choice')


def _result_parts(block):
    inner = block.get('content')
    if isinstance(inner, str):
        text = ('[error] ' + inner) if block.get('is_error') else inner
        return [{'type': 'text', 'text': text}]
    texts, images = [], []
    for part in inner or []:
        if not isinstance(part, dict):
            continue
        kind = part.get('type')
        if kind == 'text':
            texts.append(part.get('text') or '')
        elif kind == 'image':
            from ..protocols import image_part
            images.append(image_part(part.get('source')))
    text = '\n'.join(texts)
    if block.get('is_error'):
        text = '[error] ' + text
    parts = [{'type': 'text', 'text': text}] if (text or not images) else []
    return parts + images


def parse(body, params, query):
    listed = body.get('messages')
    if not isinstance(listed, list) or not listed:
        raise ApiError(400, 'messages must be a non-empty list', param='messages')
    source = body.get('system') or ''
    if isinstance(source, str):
        texts = [source]
    elif isinstance(source, list):
        for block in source:
            if block.get('type') != 'text':
                raise ApiError(400, 'only text blocks are allowed in system', param='system')
        texts = [block.get('text') or '' for block in source]
    else:
        raise ApiError(400, 'system must be a string or a list of text blocks', param='system')
    system = [{'role': 'system', 'content': [{'type': 'text', 'text': text}]} for text in texts if text]
    messages, names = [], {}
    for message in listed:
        role, content = message.get('role'), message.get('content')
        if role == 'assistant':
            parts, calls = [], []
            for block in content if isinstance(content, list) else [{'type': 'text', 'text': content or ''}]:
                kind = block.get('type')
                if kind == 'text':
                    parts.append({'type': 'text', 'text': block.get('text') or ''})
                elif kind == 'tool_use':
                    names[block.get('id')] = block.get('name') or ''
                    calls.append({'id': block.get('id') or new_id('call'), 'name': block.get('name') or '',
                                  'arguments': json.dumps(block.get('input') or {}, ensure_ascii=False)})
                elif kind in ('thinking', 'redacted_thinking'):
                    continue
                else:
                    raise ApiError(400, 'unsupported content block type %r' % kind, param='messages')
            messages.append({'role': 'assistant', 'content': parts, 'tool_calls': calls})
        elif role == 'user':
            pending = []

            def flush():
                if pending:
                    messages.append({'role': 'user', 'content': list(pending)})
                    pending.clear()
            for block in content if isinstance(content, list) else [{'type': 'text', 'text': content or ''}]:
                kind = block.get('type')
                if kind == 'text':
                    pending.append({'type': 'text', 'text': block.get('text') or ''})
                elif kind == 'image':
                    from ..protocols import image_part
                    pending.append(image_part(block.get('source')))
                elif kind == 'tool_result':
                    # A result is its own turn: the model must see who said what.
                    flush()
                    messages.append({'role': 'tool', 'name': names.get(block.get('tool_use_id'), ''),
                                     'tool_call_id': block.get('tool_use_id') or '',
                                     'is_error': bool(block.get('is_error')),
                                     'content': _result_parts(block)})
                else:
                    raise ApiError(400, 'unsupported content block type %r' % kind, param='messages')
            flush()
        else:
            raise ApiError(400, 'unsupported role %r' % role, param='messages')
    tools = [{'name': tool.get('name') or '', 'description': tool.get('description') or '',
              'parameters': tool.get('input_schema')} for tool in body.get('tools') or []]
    output = body.get('output_config') if isinstance(body.get('output_config'), dict) else {}
    request = {'model': body.get('model') or '', 'system_messages': system, 'messages': messages, 'tools': tools,
               'tool_choice': _tool_choice(body.get('tool_choice')), 'effort': output.get('effort'),
               'max_tokens': body.get('max_tokens'),
               'sticky': (body.get('metadata') or {}).get('user_id')}
    return request, {'stream': bool(body.get('stream'))}


def _usage(request, result):
    prompt, completion = token_counts(result, request)
    usage = {'input_tokens': prompt, 'output_tokens': completion}
    if result.usage:
        usage['cache_read_input_tokens'] = result.usage.get('cached') or 0
        usage['cache_creation_input_tokens'] = 0
    return usage


def _content(result):
    content = [{'type': 'thinking', 'thinking': result.thought}] if result.thought else []
    if result.text or not result.tool_calls:
        content.append({'type': 'text', 'text': result.text})
    for call in result.tool_calls:
        try:
            arguments = json.loads(call['arguments'])
        except ValueError:
            arguments = {}
        content.append({'type': 'tool_use', 'id': call['id'], 'name': call['name'], 'input': arguments if isinstance(arguments, dict) else {}})
    return content


def reply(result, request, model, options):
    stop = 'tool_use' if result.tool_calls else STOP.get(result.stop, 'end_turn')
    return {'id': new_id('msg'), 'type': 'message', 'role': 'assistant', 'model': model, 'content': _content(result),
            'stop_reason': stop, 'stop_sequence': None, 'usage': _usage(request, result)}


class Stream:
    """Messages events: optional thinking deltas, text deltas, then one tool_use block per call."""

    def __init__(self, request, model, options):
        self.request, self.model = request, model
        self.index = None
        self.kind = None
        self.blocks = 0

    def _open_thinking(self):
        if self.kind == 'thinking' and self.index is not None:
            return b''
        data = self._close()
        self.index = self.blocks
        self.kind = 'thinking'
        self.blocks += 1
        return data + sse('content_block_start', {'type': 'content_block_start', 'index': self.index,
                                                  'content_block': {'type': 'thinking', 'thinking': ''}})

    def _open_text(self):
        if self.kind == 'text' and self.index is not None:
            return b''
        data = self._close()
        self.index = self.blocks
        self.kind = 'text'
        self.blocks += 1
        return data + sse('content_block_start', {'type': 'content_block_start', 'index': self.index,
                                                  'content_block': {'type': 'text', 'text': ''}})

    def _close(self):
        if self.index is None:
            return b''
        data = sse('content_block_stop', {'type': 'content_block_stop', 'index': self.index})
        self.index = None
        self.kind = None
        return data

    def start(self):
        # Measured usage only arrives when the agent is done; the opening estimate is corrected in message_delta.
        prompt = estimate_tokens(json.dumps(self.request, ensure_ascii=False))
        message = {'id': new_id('msg'), 'type': 'message', 'role': 'assistant', 'model': self.model, 'content': [],
                   'stop_reason': None, 'stop_sequence': None, 'usage': {'input_tokens': prompt, 'output_tokens': 0}}
        return sse('message_start', {'type': 'message_start', 'message': message})

    def event(self, kind, value):
        if kind == 'thought':
            if not value:
                return b''
            return self._open_thinking() + sse('content_block_delta', {'type': 'content_block_delta', 'index': self.index,
                                                                       'delta': {'type': 'thinking_delta', 'thinking': value}})
        if kind == 'text':
            return self._open_text() + sse('content_block_delta', {'type': 'content_block_delta', 'index': self.index,
                                                                    'delta': {'type': 'text_delta', 'text': value}})
        if kind == 'tool_calls':
            data = self._close()
            for call in value:
                index = self.blocks
                self.blocks += 1
                data += (sse('content_block_start', {'type': 'content_block_start', 'index': index,
                                                      'content_block': {'type': 'tool_use', 'id': call['id'], 'name': call['name'], 'input': {}}})
                         + sse('content_block_delta', {'type': 'content_block_delta', 'index': index,
                                                        'delta': {'type': 'input_json_delta', 'partial_json': call['arguments']}})
                         + sse('content_block_stop', {'type': 'content_block_stop', 'index': index}))
            return data
        return b''

    def end(self, result):
        data = self._close()
        if not self.blocks:
            data += self._open_text() + self._close()
        stop = 'tool_use' if result.tool_calls else STOP.get(result.stop, 'end_turn')
        return (data
                + sse('message_delta', {'type': 'message_delta', 'delta': {'stop_reason': stop, 'stop_sequence': None},
                                        'usage': _usage(self.request, result)})
                + sse('message_stop', {'type': 'message_stop'}))

    def error(self, problem):
        return sse('error', {'type': 'error', 'error': {'type': ERRORS.get(problem.status, 'api_error'), 'message': str(problem)}})


def error(problem):
    status = 529 if problem.status == 503 else problem.status
    return status, {'type': 'error', 'error': {'type': ERRORS.get(problem.status, 'api_error'), 'message': str(problem)}}


def models(names):
    return {'data': [{'id': name, 'type': 'model', 'display_name': name, 'created_at': 0} for name in names], 'has_more': False}


def count(request):
    return {'input_tokens': estimate_tokens(json.dumps(request, ensure_ascii=False))}
