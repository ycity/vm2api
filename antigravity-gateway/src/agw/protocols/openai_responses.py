"""OpenAI Responses: POST /v1/responses."""
import json
import re
import shlex

from ..api import ApiError, estimate_tokens, new_id, now, sse, token_counts
from .openai_chat import FINISH, _error_body

SEALED_AGENT_PAYLOAD_RE = re.compile(r'^gAAAAA[A-Za-z0-9_-]+={0,2}$')

STATUS = {'end_turn': 'completed', 'tool_use': 'completed', 'max_tokens': 'incomplete', 'cancelled': 'completed',
          'refusal': 'incomplete'}
BUILTIN_CLIENT_TOOLS = ('local_shell', 'shell', 'apply_patch', 'computer', 'computer_use_preview', 'tool_search')
OUTPUT_KINDS = ('function_call_output', 'custom_tool_call_output', 'local_shell_call_output',
                'shell_call_output', 'apply_patch_call_output', 'computer_call_output', 'tool_search_output')
COMPACTION_KINDS = ('compaction', 'compaction_summary')
# OpenAI's clients send their built-in local shell tool as `{"type": "local_shell"}` with nothing else, and
# read the call back as an action whose `command` is a list (the Codex client does). The models behind this
# gateway know nothing of it unless told, so they are told.
LOCAL_SHELL_DESCRIPTION = 'Runs a command on the computer and returns what it printed.'
LOCAL_SHELL_PARAMETERS = {'type': 'object', 'required': ['command'], 'properties': {
    'command': {'type': 'array', 'items': {'type': 'string'}, 'description': 'The command and its arguments, one entry each.'},
    'timeout_ms': {'type': 'integer', 'description': 'How long the command may run.'},
    'working_directory': {'type': 'string'}, 'user': {'type': 'string'},
    'env': {'type': 'object', 'description': 'Environment variables and their values.'}}}


def _is_sealed_agent_payload(value):
    return isinstance(value, str) and bool(SEALED_AGENT_PAYLOAD_RE.match(value.strip()))


def _strip_encrypted_schema_flag(node):
    if isinstance(node, dict):
        return {
            k: _strip_encrypted_schema_flag(v)
            for k, v in node.items()
            if not (k == 'encrypted' and isinstance(v, bool))
        }
    if isinstance(node, list):
        return [_strip_encrypted_schema_flag(v) for v in node]
    return node


def _agent_message_parts(item):
    """Extract readable content parts from a Codex Multi-Agent v2 `agent_message` item."""
    author = str(item.get('author') or '').strip()
    recipient = str(item.get('recipient') or '').strip()
    content = item.get('content')
    if content is None:
        fallback = item.get('text') if isinstance(item.get('text'), str) else item.get('message')
        content = [{'type': 'input_text', 'text': fallback}] if isinstance(fallback, str) and fallback else []
    elif isinstance(content, str):
        content = [{'type': 'input_text', 'text': content}]
    elif not isinstance(content, list):
        content = []

    raw_parts = list(content)
    top_enc = item.get('encrypted_content')
    if isinstance(top_enc, str) and top_enc:
        raw_parts.append({'type': 'encrypted_content', 'encrypted_content': top_enc})

    is_inter_agent_msg = False
    has_header = False
    has_sealed = False
    for p in raw_parts:
        if isinstance(p, dict):
            pk = p.get('type')
            if pk in ('input_text', 'output_text', 'text', 'summary_text'):
                t = str(p.get('text') or '')
                if t.startswith('Message Type: MESSAGE\n'):
                    is_inter_agent_msg = True
                if t.startswith('Message Type:'):
                    has_header = True
            elif pk == 'encrypted_content':
                val = p.get('encrypted_content')
                if not isinstance(val, str) or not val:
                    val = p.get('text')
                if _is_sealed_agent_payload(val):
                    has_sealed = True

    if has_sealed and not is_inter_agent_msg:
        raise ApiError(
            400,
            "This subagent's task was sealed by another OpenAI session (gAAAAA...) and cannot be decrypted by Gemini.",
            'invalid_request_error',
            param='input',
        )

    sealed_note = (
        '[This message from %s was sealed by the server that answered that agent, '
        'and only that server can open it, so it was left out here. '
        'An agent\'s final result still reaches the agent that spawned it as text.]'
        % (author or 'another agent')
    )
    normalized = []
    for p in raw_parts:
        if isinstance(p, dict) and p.get('type') == 'encrypted_content':
            val = p.get('encrypted_content')
            if not isinstance(val, str) or not val:
                val = p.get('text')
            if isinstance(val, str) and val:
                normalized.append({'type': 'input_text', 'text': sealed_note if _is_sealed_agent_payload(val) else val})
            continue
        normalized.append(p)

    parts = _text_parts(normalized)
    if parts and not has_header and (author or recipient):
        if author and recipient:
            header = 'From %s to %s' % (author, recipient)
        elif author:
            header = 'From %s' % author
        else:
            header = 'To %s' % recipient
        parts.insert(0, {'type': 'text', 'text': header})
    return parts


def _compaction_text(item):
    for key in ('summary', 'content', 'text'):
        value = item.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return ''


def _text_parts(content):
    if isinstance(content, str):
        return [{'type': 'text', 'text': content}]
    parts = []
    for item in content if isinstance(content, list) else []:
        if isinstance(item, str):
            parts.append({'type': 'text', 'text': item})
            continue
        if not isinstance(item, dict):
            raise ApiError(400, 'unsupported content type %r' % type(item).__name__, param='input')
        kind = item.get('type')
        if kind in ('input_text', 'output_text', 'text', 'summary_text'):
            parts.append({'type': 'text', 'text': item.get('text') or ''})
        elif kind in ('input_image', 'image_url'):
            from ..protocols import data_url
            raw = item.get('image_url')
            url = raw.get('url') if isinstance(raw, dict) else (raw or item.get('url'))
            parts.append(data_url(url))
        elif kind == 'refusal':
            parts.append({'type': 'text', 'text': item.get('refusal') or ''})
        elif kind == 'encrypted_content':
            raw = item.get('encrypted_content')
            if not isinstance(raw, str) or not raw:
                raw = item.get('text')
            if isinstance(raw, str) and raw and not _is_sealed_agent_payload(raw):
                parts.append({'type': 'text', 'text': raw})
            continue
        elif kind in COMPACTION_KINDS:
            text = _compaction_text(item)
            if text:
                parts.append({'type': 'text', 'text': text})
        else:
            raise ApiError(400, 'unsupported content type %r' % kind, param='input')
    return parts


def _output_parts(output):
    if isinstance(output, str):
        return [{'type': 'text', 'text': output}]
    if isinstance(output, list):
        try:
            parts = _text_parts(output)
            if parts:
                return parts
        except ApiError:
            pass
    elif isinstance(output, dict) and output.get('type') in ('input_text', 'output_text', 'text', 'summary_text',
                                                            'input_image', 'image_url', 'refusal'):
        return _text_parts([output])
    return [{'type': 'text', 'text': json.dumps(output if output is not None else '', ensure_ascii=False)}]


def _full_name(raw_name, namespace):
    ns = str(namespace or '').strip()
    return ('%s.%s' % (ns, raw_name)) if ns and ns != 'functions' else raw_name


def _add_tools(raw_tools, tools, tool_kinds, tool_namespaces, namespace=''):
    for tool in raw_tools or []:
        if not isinstance(tool, dict):
            raise ApiError(400, 'each tool must be an object', param='tools')
        kind = str(tool.get('type') or '')
        if kind == 'namespace' and isinstance(tool.get('tools'), list):
            ns = str(tool.get('name') or '').strip()
            _add_tools(tool.get('tools'), tools, tool_kinds, tool_namespaces, '' if ns == 'functions' else ns)
            continue
        if kind.startswith('web_search') or kind == 'image_generation':
            # Server-hosted OpenAI tools: this agent has none of them, so skip gracefully like Gemini googleSearch.
            continue
        if kind == 'custom':
            source = tool.get('custom') if isinstance(tool.get('custom'), dict) else tool
            raw_name = str(source.get('name') or tool.get('name') or '').strip()
            if not raw_name:
                raise ApiError(400, 'custom tool name is required', param='tools')
            name = _full_name(raw_name, namespace)
            fmt = source.get('format') or tool.get('format')
            description = str(source.get('description') or tool.get('description') or '')
            input_desc = 'Raw text input for this custom tool.'
            if isinstance(fmt, dict) and isinstance(fmt.get('definition'), str) and fmt['definition'].strip():
                syntax = fmt.get('syntax') or fmt.get('type') or 'the tool'
                input_desc = 'Raw text input matching %s grammar.' % syntax
                # The client states the grammar the input has to follow (the Codex client does, for its
                # apply_patch tool). The models behind this gateway are not held to a grammar while they
                # write, as OpenAI's are, so the grammar goes where they can read it.
                grammar = 'The input is text in this %s grammar:\n%s' % (syntax, fmt['definition'].strip())
                description = (description + '\n\n' if description else '') + grammar
            # Here every tool is called with its arguments as JSON, whatever the client's description says of it.
            how = 'Call it with its `input` argument holding the whole text: here the call is made with JSON.'
            description = description + '\n\n' + how if description else how
            tools.append({'name': name, 'description': description,
                          'parameters': {'type': 'object', 'properties': {'input': {'type': 'string', 'description': input_desc}},
                                         'required': ['input']}})
            tool_kinds[name] = 'custom'
            if namespace:
                tool_namespaces[name] = (namespace, raw_name)
            continue
        if kind in BUILTIN_CLIENT_TOOLS:
            canonical = 'computer' if kind == 'computer_use_preview' else kind
            known = canonical == 'local_shell'
            tools.append({'name': canonical,
                          'description': str(tool.get('description') or (LOCAL_SHELL_DESCRIPTION if known else '')),
                          'parameters': tool.get('parameters') or (LOCAL_SHELL_PARAMETERS if known else {'type': 'object', 'properties': {}})})
            tool_kinds[canonical] = canonical
            continue
        if kind != 'function':
            raise ApiError(400, 'only function tools are supported', param='tools')
        source = tool.get('function') if isinstance(tool.get('function'), dict) else tool
        raw_name = str(source.get('name') or '').strip()
        name = _full_name(raw_name, namespace)
        tools.append({'name': name, 'description': str(source.get('description') or ''),
                      'parameters': _strip_encrypted_schema_flag(source.get('parameters'))})
        tool_kinds[name] = 'function'
        if namespace:
            tool_namespaces[name] = (namespace, raw_name)


def _tool_choice(value):
    if value in (None, 'auto', 'none', 'required'):
        return value or 'auto'
    if isinstance(value, dict):
        kind = str(value.get('type') or '')
        if kind in ('auto', 'none', 'required'):
            return kind
        if kind == 'allowed_tools':
            return 'required' if str(value.get('mode') or '').lower() == 'required' else 'auto'
        if kind in BUILTIN_CLIENT_TOOLS:
            return {'name': 'computer' if kind == 'computer_use_preview' else kind}
        name = value.get('name') or (value.get('function') or {}).get('name') or (value.get('custom') or {}).get('name')
        if name:
            return {'name': _full_name(str(name), value.get('namespace'))}
    raise ApiError(400, 'unsupported tool_choice', param='tool_choice')


def _append_call(messages, names, call_id, name, arguments):
    names[call_id] = name
    args = arguments if isinstance(arguments, str) else json.dumps(arguments if arguments is not None else {}, ensure_ascii=False)
    call = {'id': call_id, 'name': name, 'arguments': args}
    if messages and messages[-1]['role'] == 'assistant':
        messages[-1]['tool_calls'].append(call)
    else:
        messages.append({'role': 'assistant', 'content': [], 'tool_calls': [call]})


def parse(body, params, query):
    items = body.get('input')
    if isinstance(items, str):
        items = [{'type': 'message', 'role': 'user', 'content': items}]
    if not isinstance(items, list) or not items:
        raise ApiError(400, 'input must be a non-empty list or a string', param='input')
    instructions = body.get('instructions')
    system = [{'role': 'system', 'content': [{'type': 'text', 'text': instructions}]}] if instructions else []
    tools, tool_kinds, tool_namespaces = [], {}, {}
    _add_tools(body.get('tools'), tools, tool_kinds, tool_namespaces)
    messages, names, config_effort = [], {}, None
    leading_system = True
    for item in items:
        if not isinstance(item, dict):
            raise ApiError(400, 'each input item must be an object', param='input')
        kind = item.get('type') or ('message' if 'role' in item else None)
        if kind == 'configuration_update':
            upd = item.get('reasoning') if isinstance(item.get('reasoning'), dict) else {}
            if upd.get('effort') or item.get('effort'):
                config_effort = upd.get('effort') or item.get('effort')
            continue
        if kind == 'additional_tools' and isinstance(item.get('tools'), list):
            _add_tools(item.get('tools'), tools, tool_kinds, tool_namespaces)
            continue
        if kind in ('input_text', 'input_image'):
            leading_system = False
            messages.append({'role': 'user', 'content': _text_parts([item])})
            continue
        if kind == 'agent_message':
            leading_system = False
            parts = _agent_message_parts(item)
            if parts:
                messages.append({'role': 'user', 'content': parts})
            continue
        if kind == 'message':
            role = item.get('role')
            parts = _text_parts(item.get('content'))
            if role in ('system', 'developer'):
                if leading_system:
                    system.append({'role': 'system', 'content': parts})
                else:
                    text = '\n'.join(part['text'] for part in parts if part.get('type') == 'text').strip()
                    if text:
                        messages.append({'role': 'user', 'content': [{'type': 'text', 'text': '<system-reminder>\n%s\n</system-reminder>' % text}]})
            elif role == 'user':
                leading_system = False
                messages.append({'role': 'user', 'content': parts})
            elif role == 'assistant':
                leading_system = False
                messages.append({'role': 'assistant', 'content': [part for part in parts if part['type'] == 'text'], 'tool_calls': []})
            else:
                raise ApiError(400, 'unsupported role %r' % role, param='input')
        elif kind == 'function_call':
            leading_system = False
            call_id = item.get('call_id') or item.get('id') or new_id('call')
            name = _full_name(str(item.get('name') or ''), item.get('namespace'))
            _append_call(messages, names, call_id, name, item.get('arguments') or {})
        elif kind == 'custom_tool_call':
            leading_system = False
            call_id = item.get('call_id') or item.get('id') or new_id('call')
            name = _full_name(str(item.get('name') or ''), item.get('namespace'))
            raw_in = item.get('input')
            text_in = raw_in if isinstance(raw_in, str) else json.dumps(raw_in if raw_in is not None else '', ensure_ascii=False)
            _append_call(messages, names, call_id, name, {'input': text_in})
        elif kind in ('local_shell_call', 'shell_call'):
            leading_system = False
            call_id = item.get('call_id') or item.get('id') or new_id('call')
            action = dict(item.get('action')) if isinstance(item.get('action'), dict) else {}
            if kind == 'local_shell_call':
                action.pop('type', None)
            _append_call(messages, names, call_id, 'local_shell' if kind == 'local_shell_call' else 'shell', action)
        elif kind == 'apply_patch_call':
            leading_system = False
            call_id = item.get('call_id') or item.get('id') or new_id('call')
            op = item.get('operation') if isinstance(item.get('operation'), dict) else {}
            _append_call(messages, names, call_id, 'apply_patch', op)
        elif kind == 'computer_call':
            leading_system = False
            call_id = item.get('call_id') or item.get('id') or new_id('call')
            args = {'actions': item['actions']} if isinstance(item.get('actions'), list) else (item.get('action') if isinstance(item.get('action'), dict) else {})
            _append_call(messages, names, call_id, 'computer', args)
        elif kind == 'tool_search_call':
            leading_system = False
            call_id = item.get('call_id') or item.get('id') or new_id('call')
            _append_call(messages, names, call_id, 'tool_search', item.get('arguments') or {})
        elif kind in OUTPUT_KINDS:
            leading_system = False
            if kind == 'tool_search_output' and isinstance(item.get('tools'), list):
                _add_tools(item.get('tools'), tools, tool_kinds, tool_namespaces)
            fallback = kind.replace('_call_output', '').replace('_output', '') if kind != 'function_call_output' else ''
            if fallback == 'custom_tool':
                fallback = ''
            raw_out = {'status': item.get('status') or 'completed', 'output': item.get('output') or ''} if kind == 'apply_patch_call_output' else item.get('output')
            messages.append({'role': 'tool', 'name': names.get(item.get('call_id'), item.get('name') or fallback),
                             'tool_call_id': item.get('call_id') or item.get('id') or '',
                             'content': _output_parts(raw_out)})
        elif kind == 'reasoning':
            continue
        elif kind in COMPACTION_KINDS:
            text = _compaction_text(item)
            if text:
                leading_system = False
                messages.append({'role': 'assistant', 'content': [{'type': 'text', 'text': text}], 'tool_calls': []})
        else:
            raise ApiError(400, 'unsupported input item type %r' % kind, param='input')
    reasoning = body.get('reasoning') if isinstance(body.get('reasoning'), dict) else {}
    output_schema = None
    text_cfg = body.get('text')
    if isinstance(text_cfg, dict) and isinstance(text_cfg.get('format'), dict):
        fmt = text_cfg['format']
        if fmt.get('type') == 'json_schema' and isinstance(fmt.get('schema'), dict):
            output_schema = fmt['schema']
    request = {'model': body.get('model') or '', 'system_messages': system, 'messages': messages, 'tools': tools,
               'tool_choice': _tool_choice(body.get('tool_choice')), 'effort': config_effort or reasoning.get('effort'),
               'sticky': body.get('user') or body.get('prompt_cache_key'),
               'cache_key': body.get('prompt_cache_key'),
               'tool_kinds': tool_kinds, 'tool_namespaces': tool_namespaces,
               'output_schema': output_schema}
    return request, {'stream': bool(body.get('stream'))}


def _unwrap_custom_input(arguments):
    if isinstance(arguments, str):
        try:
            parsed = json.loads(arguments)
        except ValueError:
            return arguments
        if isinstance(parsed, dict) and isinstance(parsed.get('input'), str):
            return parsed['input']
        if isinstance(parsed, str):
            return parsed
        return arguments
    if isinstance(arguments, dict) and isinstance(arguments.get('input'), str):
        return arguments['input']
    return json.dumps(arguments if arguments is not None else '', ensure_ascii=False)


def _args_dict(arguments):
    if isinstance(arguments, dict):
        return arguments
    if isinstance(arguments, str):
        try:
            parsed = json.loads(arguments)
            if isinstance(parsed, dict):
                return parsed
        except ValueError:
            pass
    return {}


def _call_item(request, call):
    name = call['name']
    kind = (request.get('tool_kinds') or {}).get(name, 'function')
    ns_pair = (request.get('tool_namespaces') or {}).get(name)
    ns, raw_name = ns_pair if ns_pair else ('', name)
    if kind == 'custom':
        item = {'id': new_id('ctc'), 'type': 'custom_tool_call', 'status': 'completed', 'call_id': call['id'],
                'name': raw_name, 'input': _unwrap_custom_input(call['arguments'])}
        if ns:
            item['namespace'] = ns
        return item
    if kind == 'local_shell':
        given = _args_dict(call['arguments'])
        args = {key: value for key, value in given.items() if key not in ('type', 'cmd')}
        command = given.get('command', given.get('cmd'))
        if isinstance(command, str):
            # The client reads the command as a list: a line is split the way a shell would.
            try:
                command = shlex.split(command)
            except ValueError:
                command = [command]
        if isinstance(command, list):
            args['command'] = [str(word) for word in command]
        return {'id': new_id('lsh'), 'type': 'local_shell_call', 'status': 'completed', 'call_id': call['id'],
                'action': dict({'type': 'exec'}, **args)}
    if kind == 'shell':
        return {'id': new_id('sh'), 'type': 'shell_call', 'status': 'completed', 'call_id': call['id'], 'action': _args_dict(call['arguments'])}
    if kind == 'apply_patch':
        return {'id': new_id('ap'), 'type': 'apply_patch_call', 'status': 'completed', 'call_id': call['id'], 'operation': _args_dict(call['arguments'])}
    if kind == 'computer':
        args = _args_dict(call['arguments'])
        item = {'id': new_id('cmp'), 'type': 'computer_call', 'status': 'completed', 'call_id': call['id']}
        if isinstance(args.get('actions'), list):
            item['actions'] = args['actions']
        else:
            item['action'] = args
        return item
    if kind == 'tool_search':
        # An object, as OpenAI's clients read it; the agent states arguments as a line of JSON.
        return {'id': new_id('ts'), 'type': 'tool_search_call', 'status': 'completed', 'call_id': call['id'],
                'arguments': _args_dict(call['arguments'])}
    item = {'id': new_id('fc'), 'type': 'function_call', 'status': 'completed', 'call_id': call['id'],
            'name': raw_name, 'arguments': call['arguments']}
    if ns:
        item['namespace'] = ns
        item['encrypted_function_args'] = []
    return item


def _items(request, result):
    items = []
    if result.thought:
        items.append({'id': new_id('rs'), 'type': 'reasoning', 'status': 'completed',
                      'summary': [{'type': 'summary_text', 'text': result.thought}]})
    if result.text or not result.tool_calls:
        msg = {'id': new_id('msg'), 'type': 'message', 'status': 'completed', 'role': 'assistant',
               'content': [{'type': 'output_text', 'text': result.text, 'annotations': [], 'logprobs': []}]}
        if result.tool_calls:
            msg['phase'] = 'commentary'
        elif STATUS.get(result.stop, 'completed') == 'completed':
            msg['phase'] = 'final_answer'
        items.append(msg)
    for call in result.tool_calls:
        items.append(_call_item(request, call))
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
    items = _items(request, result)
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
    """Responses events. Optional reasoning item, one message item for text, then one call item per call."""

    def __init__(self, request, model, options):
        self.request, self.model = request, model
        self.sequence = 0
        self.snapshot = {'id': new_id('resp'), 'output': []}
        self.text = ''
        self.item = None
        self.thought = ''
        self.reasoning = None

    def _event(self, kind, **fields):
        self.sequence += 1
        return sse(kind, dict({'type': kind, 'sequence_number': self.sequence}, **fields))

    def _open_reasoning(self):
        item = {'id': new_id('rs'), 'type': 'reasoning', 'status': 'in_progress', 'summary': []}
        self.snapshot['output'].append(item)
        self.reasoning = (len(self.snapshot['output']) - 1, item['id'])
        self.thought = ''
        index, item_id = self.reasoning
        return (self._event('response.output_item.added', output_index=index, item=item)
                + self._event('response.reasoning_summary_part.added', item_id=item_id, output_index=index, summary_index=0,
                              part={'type': 'summary_text', 'text': ''}))

    def _close_reasoning(self):
        if self.reasoning is None:
            return b''
        index, item_id = self.reasoning
        self.reasoning = None
        part = self.snapshot['output'][index]
        summary_part = {'type': 'summary_text', 'text': self.thought}
        part['summary'] = [summary_part]
        part['status'] = 'completed'
        text = self.thought
        self.thought = ''
        return (self._event('response.reasoning_summary_text.done', item_id=item_id, output_index=index, summary_index=0, text=text)
                + self._event('response.reasoning_summary_part.done', item_id=item_id, output_index=index, summary_index=0, part=summary_part)
                + self._event('response.output_item.done', output_index=index, item=part))

    def _message(self):
        item = {'id': new_id('msg'), 'type': 'message', 'status': 'in_progress', 'role': 'assistant', 'content': []}
        self.snapshot['output'].append(item)
        self.item = (len(self.snapshot['output']) - 1, item['id'])
        self.text = ''
        index, item_id = self.item
        return (self._event('response.output_item.added', output_index=index, item=item)
                + self._event('response.content_part.added', item_id=item_id, output_index=index, content_index=0,
                              part={'type': 'output_text', 'text': '', 'annotations': []}))

    def start(self):
        head = {'response': dict(self.snapshot, object='response', created_at=now(), status='in_progress',
                                 model=self.model, output=[])}
        return self._event('response.created', **head) + self._event('response.in_progress', **head)

    def event(self, kind, value):
        if kind == 'thought':
            if not value:
                return b''
            data = self._close_message()
            if self.reasoning is None:
                data += self._open_reasoning()
            self.thought += value
            index, item_id = self.reasoning
            self.snapshot['output'][index]['summary'] = [{'type': 'summary_text', 'text': self.thought}]
            return data + self._event('response.reasoning_summary_text.delta', item_id=item_id, output_index=index,
                                      summary_index=0, delta=value)
        if kind == 'text':
            data = self._close_reasoning()
            if self.item is None:
                data += self._message()
            self.text += value
            index, item_id = self.item
            part = self.snapshot['output'][index]
            part['content'] = [{'type': 'output_text', 'text': self.text, 'annotations': []}]
            return data + self._event('response.output_text.delta', item_id=item_id, output_index=index, content_index=0, delta=value)
        if kind == 'tool_calls':
            data = self._close_reasoning() + self._close_message(phase='commentary')
            for call in value:
                item = _call_item(self.request, call)
                self.snapshot['output'].append(item)
                index = len(self.snapshot['output']) - 1
                if item['type'] == 'function_call':
                    added = dict(item, status='in_progress', arguments='')
                    data += (self._event('response.output_item.added', output_index=index, item=added)
                             + self._event('response.function_call_arguments.delta', item_id=item['id'], output_index=index, delta=item['arguments'])
                             + self._event('response.function_call_arguments.done', item_id=item['id'], output_index=index, arguments=item['arguments'])
                             + self._event('response.output_item.done', output_index=index, item=dict(item)))
                elif item['type'] == 'custom_tool_call':
                    added = dict(item, status='in_progress', input='')
                    data += (self._event('response.output_item.added', output_index=index, item=added)
                             + self._event('response.custom_tool_call_input.delta', item_id=item['id'], output_index=index, delta=item['input'])
                             + self._event('response.custom_tool_call_input.done', item_id=item['id'], output_index=index, input=item['input'])
                             + self._event('response.output_item.done', output_index=index, item=dict(item)))
                else:
                    added = dict(item, status='in_progress')
                    data += (self._event('response.output_item.added', output_index=index, item=added)
                             + self._event('response.output_item.done', output_index=index, item=dict(item)))
            return data
        return b''

    def _close_message(self, phase=None):
        if self.item is None:
            return b''
        index, item_id = self.item
        self.item = None
        part = self.snapshot['output'][index]
        part['status'] = 'completed'
        if phase:
            part['phase'] = phase
        if not part['content']:
            part['content'] = [{'type': 'output_text', 'text': self.text, 'annotations': []}]
        return (self._event('response.output_text.done', item_id=item_id, output_index=index, content_index=0, text=self.text)
                + self._event('response.content_part.done', item_id=item_id, output_index=index, content_index=0, part=part['content'][0])
                + self._event('response.output_item.done', output_index=index, item=part))

    def end(self, result):
        status = STATUS.get(result.stop, 'completed')
        end_phase = 'final_answer' if status == 'completed' else None
        data = self._close_reasoning() + self._close_message(phase=end_phase)
        if not any(item.get('type') != 'reasoning' for item in self.snapshot['output']):
            data += self._message() + self._close_message(phase=end_phase)
        body = dict(self.snapshot, object='response', created_at=now(), status=status,
                    model=self.model, parallel_tool_calls=True, usage=_usage(self.request, result))
        return data + self._event('response.completed', response=body)

    def error(self, problem):
        failed = dict(self.snapshot, object='response', created_at=now(), status='failed', model=self.model, output=[], error={'code': problem.kind, 'message': str(problem)})
        return self._event('response.failed', response=failed)


def error(problem):
    return problem.status, {'error': _error_body(problem)}


def count(request):
    return estimate_tokens(json.dumps(request, ensure_ascii=False))
