"""Gemini generateContent: POST /v1beta/models/{model}:generateContent|streamGenerateContent|countTokens."""
import json

from ..api import ApiError, estimate_tokens, new_id, now, sse, token_counts

FINISH = {'end_turn': 'STOP', 'tool_use': 'STOP', 'max_tokens': 'MAX_TOKENS', 'cancelled': 'STOP', 'refusal': 'SAFETY'}
STATUSES = {400: 'INVALID_ARGUMENT', 401: 'UNAUTHENTICATED', 403: 'PERMISSION_DENIED', 404: 'NOT_FOUND',
            413: 'INVALID_ARGUMENT', 429: 'RESOURCE_EXHAUSTED', 503: 'UNAVAILABLE', 529: 'UNAVAILABLE'}
MODES = {'AUTO': 'auto', 'ANY': 'required', 'NONE': 'none', 'VALIDATED': 'auto'}


def _mode(value):
    mode = str(value or '').upper()
    return MODES.get(mode)


def parse(body, params, query):
    mode = params['mode']
    source = body.get('systemInstruction')
    if isinstance(source, str):
        texts = [source]
    elif isinstance(source, dict):
        texts = [part.get('text') or '' for part in source.get('parts') or [] if isinstance(part, dict)]
    elif source:
        raise ApiError(400, 'systemInstruction must be a string or {parts: [...]}', param='systemInstruction')
    else:
        texts = []
    system = [{'role': 'system', 'content': [{'type': 'text', 'text': text}]} for text in texts if text]
    listed = body.get('contents')
    if not isinstance(listed, list) or not listed:
        raise ApiError(400, 'contents must be a non-empty list', param='contents')
    messages = []
    for entry in listed:
        role = entry.get('role')
        if role not in ('user', 'model'):
            raise ApiError(400, 'contents role must be "user" or "model"', param='contents')
        parts, calls = [], []
        if role == 'model':
            for part in entry.get('parts') or []:
                if isinstance(part, dict) and part.get('thought') is True:
                    continue
                call = part.get('functionCall') or part.get('function_call') or {} if isinstance(part, dict) else {}
                if call:
                    calls.append({'id': call.get('id') or new_id('call'), 'name': call.get('name') or '',
                                  'arguments': json.dumps(call.get('args') or {}, ensure_ascii=False)})
                elif isinstance(part, dict) and 'text' in part:
                    parts.append({'type': 'text', 'text': part.get('text') or ''})
            messages.append({'role': 'assistant', 'content': parts, 'tool_calls': calls})
            continue
        pending = []

        def flush():
            if pending:
                messages.append({'role': 'user', 'content': list(pending)})
                pending.clear()
        for part in entry.get('parts') or []:
            if not isinstance(part, dict):
                raise ApiError(400, 'each part must be an object', param='contents')
            if part.get('thought') is True:
                # The model's own thinking from an earlier turn, not something the caller said.
                continue
            if 'text' in part:
                pending.append({'type': 'text', 'text': part.get('text') or ''})
            elif 'inlineData' in part or 'inline_data' in part:
                data = part.get('inlineData') or part.get('inline_data') or {}
                pending.append({'type': 'image', 'data': data.get('data') or '',
                                'mime': data.get('mimeType') or data.get('mime_type') or 'image/png'})
            elif 'fileData' in part or 'file_data' in part:
                raise ApiError(400, 'only inline_data is supported; this gateway fetches no files', param='contents')
            elif 'functionCall' in part or 'function_call' in part:
                raise ApiError(400, 'function calls belong in a "model" turn', param='contents')
            elif 'functionResponse' in part or 'function_response' in part:
                # A result is its own turn: the model must see who said what.
                response = part.get('functionResponse') or part.get('function_response') or {}
                flush()
                tool_parts = [{'type': 'text', 'text': json.dumps(response.get('response'), ensure_ascii=False)}]
                for nested in response.get('parts') or []:
                    if not isinstance(nested, dict):
                        continue
                    if 'inlineData' in nested or 'inline_data' in nested:
                        data = nested.get('inlineData') or nested.get('inline_data') or {}
                        tool_parts.append({'type': 'image', 'data': data.get('data') or '',
                                           'mime': data.get('mimeType') or data.get('mime_type') or 'image/png'})
                    elif 'text' in nested:
                        tool_parts.append({'type': 'text', 'text': nested.get('text') or ''})
                messages.append({'role': 'tool', 'name': response.get('name') or '',
                                 'tool_call_id': response.get('id') or '', 'content': tool_parts})
            elif 'thought' in part or 'thoughtSignature' in part or 'thought_signature' in part:
                continue
            else:
                raise ApiError(400, 'unsupported part %r' % sorted(part)[:1], param='contents')
        flush()
    tools = []
    for tool in body.get('tools') or []:
        if not isinstance(tool, dict):
            raise ApiError(400, 'each tool must be an object', param='tools')
        for declaration in tool.get('functionDeclarations') or []:
            tools.append({'name': declaration.get('name') or '', 'description': declaration.get('description') or '',
                          'parameters': declaration.get('parameters')})
        # Anything else in `tools` is one of Google's own (search, URL context, code execution). This agent
        # has none of them and none is started for it, so the request goes on without.
    config = body.get('toolConfig') or {}
    calling = config.get('functionCallingConfig') or {}
    choice = _mode(calling.get('mode')) if calling else None
    if calling and choice is None:
        raise ApiError(400, 'unsupported functionCallingConfig mode', param='toolConfig')
    if calling.get('name'):
        choice = {'name': calling['name']}
    generation = body.get('generationConfig') or body.get('generation_config') or {}
    thinking = generation.get('thinkingConfig') or generation.get('thinking_config') or {}
    raw_level = str(thinking.get('thinkingLevel') or thinking.get('thinking_level') or '').strip().upper()
    if raw_level.startswith('THINKING_LEVEL_'):
        raw_level = raw_level[len('THINKING_LEVEL_'):]
    effort = {
        'MINIMAL': 'minimal', 'MIN': 'minimal', 'NONE': 'minimal', 'OFF': 'minimal', 'DISABLED': 'minimal',
        'LOW': 'low',
        'MEDIUM': 'medium', 'MED': 'medium',
        'HIGH': 'high',
        'XHIGH': 'xhigh', 'EXTRA_HIGH': 'xhigh', 'EXTRA-HIGH': 'xhigh', 'MAX': 'xhigh', 'ULTRA': 'xhigh',
    }.get(raw_level)
    raw_budget = thinking.get('thinkingBudget')
    if raw_budget is None:
        raw_budget = thinking.get('thinking_budget')
    if effort is None and raw_budget is not None and not isinstance(raw_budget, bool):
        try:
            budget = int(raw_budget)
        except (TypeError, ValueError):
            budget = None
        if budget is not None and budget >= 0:
            effort = ('minimal' if budget <= 1024 else
                      'low' if budget <= 4096 else
                      'medium' if budget <= 8192 else
                      'high' if budget <= 24576 else
                      'xhigh')
    inc_thoughts = thinking.get('includeThoughts')
    if inc_thoughts is None:
        inc_thoughts = thinking.get('include_thoughts')
    request = {'model': params['model'], 'system_messages': system, 'messages': messages, 'tools': tools,
               'tool_choice': choice or ('auto' if tools else 'none'), 'effort': effort,
               'max_tokens': generation.get('maxOutputTokens') or generation.get('max_output_tokens')}
    options = {'stream': mode == 'stream', 'sse': any(value == 'sse' for value in (query.get('alt') or [])),
               'include_thoughts': inc_thoughts is not False}
    return request, options


def _usage(result, request):
    prompt, completion = token_counts(result, request)
    cached = (result.usage or {}).get('cached') or 0
    reasoning = (result.usage or {}).get('reasoning') or 0
    # Gemini promptTokenCount includes cachedContentTokenCount; candidatesTokenCount excludes thoughtsTokenCount.
    total_prompt = prompt + cached
    candidates = max(0, completion - reasoning) if reasoning and completion >= reasoning else completion
    usage = {'promptTokenCount': total_prompt, 'candidatesTokenCount': candidates, 'totalTokenCount': total_prompt + completion}
    if cached:
        usage['cachedContentTokenCount'] = cached
    if reasoning:
        usage['thoughtsTokenCount'] = reasoning
    return usage


def _call_part(call):
    try:
        arguments = json.loads(call['arguments'])
    except ValueError:
        arguments = {}
    return {'functionCall': {'id': call['id'], 'name': call['name'], 'args': arguments if isinstance(arguments, dict) else {}}}


def _parts(result, include_thoughts=True):
    parts = [{'text': result.thought, 'thought': True}] if include_thoughts and result.thought else []
    if result.text or not result.tool_calls:
        parts.append({'text': result.text})
    parts.extend(_call_part(call) for call in result.tool_calls)
    return parts


def reply(result, request, model, options):
    return {'candidates': [{'content': {'role': 'model', 'parts': _parts(result, options.get('include_thoughts', True))},
                            'finishReason': FINISH.get(result.stop, 'STOP'), 'index': 0}],
            'usageMetadata': _usage(result, request), 'modelVersion': model, 'responseId': new_id('gem')}


class Stream:
    """A GenerateContentResponse per delta. Framed as server-sent events, or as a streamed JSON array."""

    def __init__(self, request, model, options):
        self.request, self.model, self.options = request, model, options
        self.identifier = new_id('gem')
        self.count = 0
        self.chunked = not options.get('sse')

    def _frame(self, payload):
        data = json.dumps(payload, ensure_ascii=False)
        if self.options.get('sse'):
            return ('data: %s\n\n' % data).encode()
        self.count += 1
        return ((',' if self.count > 1 else '[') + data).encode()

    def start(self):
        return b''

    def event(self, kind, value):
        if kind == 'thought':
            if not self.options.get('include_thoughts', True) or not value:
                return b''
            return self._frame({'candidates': [{'content': {'role': 'model', 'parts': [{'text': value, 'thought': True}]}, 'index': 0}],
                                'modelVersion': self.model, 'responseId': self.identifier})
        if kind == 'text':
            return self._frame({'candidates': [{'content': {'role': 'model', 'parts': [{'text': value}]}, 'index': 0}],
                                'modelVersion': self.model, 'responseId': self.identifier})
        if kind == 'tool_calls':
            return b''.join(self._frame({'candidates': [{'content': {'role': 'model', 'parts': [_call_part(call)]}, 'index': 0}],
                                         'modelVersion': self.model, 'responseId': self.identifier}) for call in value)
        return b''

    def end(self, result):
        data = self._frame({'candidates': [{'content': {'role': 'model', 'parts': []},
                                            'finishReason': FINISH.get(result.stop, 'STOP'), 'index': 0}],
                            'usageMetadata': _usage(result, self.request), 'modelVersion': self.model,
                            'responseId': self.identifier})
        return data + (b']' if self.chunked else b'')

    def error(self, problem):
        return self._frame({'error': {'code': problem.status, 'message': str(problem), 'status': STATUSES.get(problem.status, 'INTERNAL')}})


def error(problem):
    return problem.status, {'error': {'code': problem.status, 'message': str(problem), 'status': STATUSES.get(problem.status, 'INTERNAL')}}


def models(names):
    return {'models': [{'name': 'models/' + name, 'displayName': name,
                        'supportedGenerationMethods': ['generateContent', 'streamGenerateContent', 'countTokens']}
                       for name in names]}


def count(request):
    return {'totalTokens': estimate_tokens(json.dumps(request, ensure_ascii=False))}
