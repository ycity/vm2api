"""OpenAI Chat Completions: POST /v1/chat/completions."""
import json

from ..api import ApiError, estimate_tokens, new_id, now, sse, token_counts

FINISH = {'end_turn': 'stop', 'tool_use': 'tool_calls', 'max_tokens': 'length', 'cancelled': 'stop',
          'refusal': 'content_filter'}
# What OpenAI calls the two refusals clients watch for; every other kind is its own type and code.
ERROR_CODES = {'context_too_long': ('invalid_request_error', 'context_length_exceeded'),
               'model_not_found': ('invalid_request_error', 'model_not_found')}


def _error_body(problem):
    kind, code = ERROR_CODES.get(problem.kind, (problem.kind, problem.kind))
    return {'message': str(problem), 'type': kind, 'param': problem.param, 'code': code}


def _parts(content, where):
    if isinstance(content, str):
        return [{'type': 'text', 'text': content}]
    parts = []
    for item in content if isinstance(content, list) else []:
        kind = item.get('type')
        if kind == 'text':
            parts.append({'type': 'text', 'text': item.get('text') or ''})
        elif kind == 'image_url':
            from ..protocols import data_url
            parts.append(data_url((item.get('image_url') or {}).get('url')))
        elif kind in ('refusal',):
            parts.append({'type': 'text', 'text': item.get('refusal') or ''})
        else:
            raise ApiError(400, 'unsupported content type %r in %s' % (kind, where), param=where)
    return parts


def _tool_choice(value):
    if value in (None, 'auto', 'none', 'required'):
        return value or 'auto'
    if isinstance(value, dict) and (value.get('function') or {}).get('name'):
        return {'name': value['function']['name']}
    raise ApiError(400, 'unsupported tool_choice', param='tool_choice')


def parse(body, params, query):
    messages, system = [], []
    listed = body.get('messages')
    if not isinstance(listed, list) or not listed:
        raise ApiError(400, 'messages must be a non-empty list', param='messages')
    for message in listed:
        role = message.get('role')
        if role in ('system', 'developer'):
            parts = _parts(message.get('content'), 'system')
            if any(part['type'] == 'image' for part in parts):
                raise ApiError(400, 'images are not allowed in system messages', param='messages')
            system.append({'role': 'system', 'content': parts})
        elif role == 'user':
            messages.append({'role': 'user', 'content': _parts(message.get('content'), 'user message')})
        elif role == 'assistant':
            calls = []
            for call in message.get('tool_calls') or []:
                function = call.get('function') or {}
                calls.append({'id': call.get('id') or new_id('call'), 'name': function.get('name') or '',
                              'arguments': function.get('arguments') if isinstance(function.get('arguments'), str) else json.dumps(function.get('arguments') or {})})
            content = message.get('content')
            parts = [{'type': 'text', 'text': part['text']} for part in _parts(content, 'assistant message') if part['type'] == 'text'] if content is not None else []
            messages.append({'role': 'assistant', 'content': parts, 'tool_calls': calls})
        elif role in ('tool', 'function'):
            messages.append({'role': 'tool', 'name': message.get('name') or '',
                             'tool_call_id': message.get('tool_call_id') or '',
                             'content': _parts(message.get('content'), 'tool result')})
        else:
            raise ApiError(400, 'unsupported role %r' % role, param='messages')
    tools = []
    for tool in body.get('tools') or []:
        if tool.get('type') != 'function':
            raise ApiError(400, 'only function tools are supported', param='tools')
        function = tool.get('function') or {}
        tools.append({'name': function.get('name') or '', 'description': function.get('description') or '',
                      'parameters': function.get('parameters')})
    output_schema = None
    rf = body.get('response_format')
    if isinstance(rf, dict) and rf.get('type') == 'json_schema' and isinstance(rf.get('json_schema'), dict):
        sch = rf['json_schema'].get('schema')
        if isinstance(sch, dict):
            output_schema = sch
    request = {'model': body.get('model') or '', 'system_messages': system, 'messages': messages, 'tools': tools,
               'tool_choice': _tool_choice(body.get('tool_choice')), 'effort': body.get('reasoning_effort'),
               'sticky': body.get('user'), 'output_schema': output_schema}
    options = {'stream': bool(body.get('stream')), 'usage': bool((body.get('stream_options') or {}).get('include_usage'))}
    return request, options


def _usage(request, result):
    prompt, completion = token_counts(result, request)
    cached = (result.usage or {}).get('cached') or 0
    # ACP reports uncached inputTokens separately from cachedReadTokens; OpenAI's prompt_tokens includes cached_tokens.
    total_prompt = prompt + cached
    usage = {'prompt_tokens': total_prompt, 'completion_tokens': completion, 'total_tokens': total_prompt + completion}
    if result.usage and ('cached' in result.usage or 'reasoning' in result.usage):
        usage['prompt_tokens_details'] = {'cached_tokens': cached}
        usage['completion_tokens_details'] = {'reasoning_tokens': result.usage.get('reasoning') or 0}
    return usage


def reply(result, request, model, options):
    message = {'role': 'assistant', 'content': result.text or None}
    if result.thought:
        message['reasoning_content'] = result.thought
    if result.tool_calls:
        message['tool_calls'] = [{'id': call['id'], 'type': 'function',
                                 'function': {'name': call['name'], 'arguments': call['arguments']}} for call in result.tool_calls]
    return {'id': new_id('chatcmpl'), 'object': 'chat.completion', 'created': now(), 'model': model,
            'choices': [{'index': 0, 'message': message, 'logprobs': None,
                         'finish_reason': 'tool_calls' if result.tool_calls else FINISH.get(result.stop, 'stop')}],
            'usage': _usage(request, result)}


def _chunk(model, delta, finish=None):
    return sse(None, {'id': 'chatcmpl-stream', 'object': 'chat.completion.chunk', 'created': now(), 'model': model,
                      'choices': [{'index': 0, 'delta': delta, 'logprobs': None, 'finish_reason': finish}]})


class Stream:
    """Chat Completions chunks, server-sent events without an event name."""

    def __init__(self, request, model, options):
        self.request, self.model, self.options = request, model, options

    def start(self):
        return _chunk(self.model, {'role': 'assistant', 'content': ''})

    def event(self, kind, value):
        if kind == 'thought':
            return _chunk(self.model, {'reasoning_content': value}) if value else b''
        if kind == 'text':
            return _chunk(self.model, {'content': value})
        if kind == 'tool_calls':
            return _chunk(self.model, {'tool_calls': [
                {'index': index, 'id': call['id'], 'type': 'function',
                 'function': {'name': call['name'], 'arguments': call['arguments']}} for index, call in enumerate(value)]})
        return b''

    def end(self, result):
        data = _chunk(self.model, {}, 'tool_calls' if result.tool_calls else FINISH.get(result.stop, 'stop'))
        if self.options.get('usage'):
            data += sse(None, {'id': 'chatcmpl-stream', 'object': 'chat.completion.chunk', 'created': now(), 'model': self.model,
                               'choices': [], 'usage': _usage(self.request, result)})
        return data + b'data: [DONE]\n\n'

    def error(self, problem):
        return sse(None, {'error': _error_body(problem)})


def error(problem):
    return problem.status, {'error': _error_body(problem)}


def models(names):
    return {'object': 'list', 'data': [{'id': name, 'object': 'model', 'created': 0, 'owned_by': 'antigravity-gateway'}
                                       for name in names]}


def count(request):
    return estimate_tokens(json.dumps(request, ensure_ascii=False))
