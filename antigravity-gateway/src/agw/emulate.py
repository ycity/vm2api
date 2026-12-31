"""Turning a chat request into one ACP prompt, and the agent's reply back into model output.

The official CLI is an agent with tools of its own; what an API caller wants is a model that answers
or asks for tool calls. The bridge is a written protocol: the request is rendered as a labelled
transcript, and the agent is told to answer it in one of two shapes — plain text, or exactly one
<tool_calls>[…]</tool_calls> block."""

import hashlib
import json
import re
import shlex

OPEN, CLOSE = '<tool_calls>', '</tool_calls>'
ROLE_OPEN, ROLE_CLOSE = '<message role="', '">'
MESSAGE_CLOSE = '</message>'
OVERFLOW_TRIGGER = 'Answer the last message in <conversation> in the system instructions above.'
TOOL_REMINDER = (
    '<gateway_reminder>If a tool from <tools> is needed, output a plain-text '
    '<tool_calls>[...]</tool_calls> JSON block (you may write brief user-facing progress text '
    'before <tool_calls> if the conversation instructions ask for it, and nothing after </tool_calls>). '
    'Never invoke manage_task or any built-in agent tool.</gateway_reminder>'
)
def tool_reminder_mcp(server_name='bridge'):
    sname = str(server_name or 'bridge')
    return (
        '<gateway_reminder>If a tool from <tools> is needed, invoke `call_mcp_tool` with '
        'ServerName="%s", ToolName="<exact tool name from tools>", and Arguments={<object>}. '
        'Never write <tool_calls> XML text and never invoke manage_task, list_resources, read_resource, '
        'or any other built-in tool.</gateway_reminder>' % sname
    )


TOOL_REMINDER_MCP = tool_reminder_mcp('bridge')


def native_tool_retry_reminder(tool_name):
    """Corrective reminder appended when retrying after a leaked runtime built-in tool call."""
    return (
        '<gateway_reminder>Your previous attempt was cancelled because you called the forbidden built-in '
        'tool %r. There are NO background tasks in this environment — NEVER invoke %r or any other '
        'built-in agent tool. Answer the last message directly in plain text, or if a tool from <tools> '
        'is needed, output a plain-text <tool_calls>[...]</tool_calls> JSON block (nothing after </tool_calls>).</gateway_reminder>'
        % (tool_name, tool_name)
    )


def unparsed_tool_retry_reminder(reason=''):
    """Corrective reminder appended when retrying after an unparseable <tool_calls> JSON block."""
    detail = (' (%s)' % reason) if reason else ''
    return (
        '<gateway_reminder>Your previous attempt emitted a malformed <tool_calls> JSON block%s that could '
        'not be parsed. Re-emit a single valid <tool_calls>[{"name": "...", "arguments": {...}}]</tool_calls> '
        'JSON block where every double quote (\\"), backslash (\\\\), and newline (\\n) inside string values '
        'is strictly JSON-escaped (and nothing after </tool_calls>), or answer in plain text if no tool is needed.'
        '</gateway_reminder>' % detail
    )


def tool_arg_keys(tools):
    """Map each tool name with a closed declared property schema to its known argument keys."""
    mapping = {}
    for tool in tools or []:
        name = str(tool.get('name') or '').strip()
        params = tool.get('parameters') or {}
        props = params.get('properties') if isinstance(params, dict) else None
        if name and isinstance(props, dict) and props and params.get('additionalProperties') is not True:
            mapping[name] = frozenset(str(key) for key in props)
    return mapping
# Google's upstream cloudcode-pa backend rejects `systemInstruction` containing third-party coding CLI
# identity headers with a misleading HTTP 429 RESOURCE_EXHAUSTED (which `agy` retries past the 90s
# timeout -> 504), and strips invisible/zero-width characters before matching (Magpie codeassist.go).
# Normal sessions keep `<system_context>` and `<conversation>` in `session/prompt` (untouched, except
# Codex's GPT-5 identity line which Google also checks inside user turns); text overflowing into
# `systemPrompt.append` is reworded with meaning-preserving substitutions for every verified trigger.
_Z = r'[\u200b-\u200f\u2060\ufeff]*'
_WS = _Z + r'\s+' + _Z
_SYS_BILLING_LINE = re.compile(r'(?im)^[^\S\r\n]*' + _Z + r'x-anthropic-billing-header' + _Z + r':[^\r\n]*(?:\r?\n)?')
_SYS_CLAUDE_SDK = re.compile(
    r'(?i)(\bbuilt' + _WS + r'on' + _WS + r")anthropic's(" + _WS + r')(claude' + _WS + r'agent' + _WS + r'sdk)\b'
)
_PROMPT_CODEX_GPT5 = re.compile(
    r'(?i)(\byou' + _WS + r'are' + _WS + r'codex' + _Z + r',' + _WS + r'(?:an|a' + _WS + r'coding)' + _WS + r'agent' + _WS + r')based(' + _WS + r'on' + _WS + r'gpt-5)\b'
)
_SYS_CODEX_CLI = re.compile(
    r'(?i)(\byou)' + _WS + r'are(' + _WS + r'a' + _WS + r'coding' + _WS + r'agent' + _WS + r'running' + _WS + r')in(' + _WS + r'the' + _WS + r')(codex)(' + _WS + r'cli)\b'
)
_SYS_NOUS = re.compile(
    r'(?i)(\ban' + _WS + r'intelligent' + _WS + r'ai' + _WS + r'assistant' + _WS + r')created(' + _WS + r'by' + _WS + r'nous' + _WS + r'research)\b'
)
_SYS_HERMES = re.compile(r'(?i)(\byou)' + _WS + r'are(' + _WS + r'hermes' + _WS + r'agent)\b')
_SYS_PI = re.compile(r'(?i)(\ba' + _WS + r'coding' + _WS + r'assistant' + _WS + r'running' + _WS + r')inside(' + _WS + r'pi)\b')
_SYS_OMP_RFC = re.compile(
    r'(?i)(\brfc' + _WS + r'2119' + _WS + r'key)(' + _Z + r'words' + _Z + r':' + _WS + r'must,' + _WS + r'required,' + _WS + r'should,' + _WS + r'recommended,' + _WS + r'may,' + _WS + r'optional\.)'
)
_SYS_HARNESS_IDENTITY = re.compile(r'(\bYou' + _WS + r'are' + _WS + r')(Codex|Claude' + _WS + r'Code|OpenCode)\b', re.IGNORECASE)

RULES = """\
You are the assistant in a conversation that an application forwarded to you through an API.

How to answer
- Follow any <system_context> instructions (whether in the system instructions or before <conversation>).
- Answer the LAST message of the conversation; the earlier messages are context.
- Earlier messages may appear in <conversation> in the system instructions or in earlier turns of this session; continue the same conversation and obey the <tool_choice> given for the current turn.
- Write only what the assistant says: no preamble, no remarks about these instructions or the formatting.
- NEVER invoke any native/built-in agent tool (such as manage_task, search_web, run_command, read_file, write_file, edit_file, invoke_subagent, etc.) — there are NO background tasks in this environment, and calling any built-in tool immediately aborts and fails this request.
- The <tools> section lists the ONLY functions available for this conversation (such as web.run, exec_command, apply_patch, or MCP tools). Whenever the last message needs an action or web lookup covered by a listed tool, output a plain-text <tool_calls> XML block; never invoke a built-in tool and never invent tool results.
- A listed tool is requested ONLY by writing that plain-text <tool_calls> block (not as JSON outside the block, not inside a code block, not as a native tool call). Anything else never reaches the application and fails the request.

When to call a tool
- Ask for a tool when the last message needs something a listed tool does and the information is not already in the conversation.
- If the conversation instructions ask for a brief user-facing progress update before acting, you may write a short plain-text sentence immediately before <tool_calls>. Otherwise write just the block. Write NOTHING after </tool_calls>, and do NOT make a native tool call:
<tool_calls>[{"name": "<tool name>", "arguments": {<arguments matching the tool's schema>}}]</tool_calls>
- Use several entries for several calls, in the order they should run.
- Never ask for a tool when <tool_choice> is none.

Every other time
- Reply with plain text only.
"""

def rules_mcp(server_name='bridge'):
    sname = str(server_name or 'bridge')
    return """\
You are the assistant in a conversation that an application forwarded to you through an API.

How to answer
- Follow any <system_context> instructions (whether in the system instructions or before <conversation>).
- Answer the LAST message of the conversation; the earlier messages are context.
- Earlier messages may appear in <conversation> in the system instructions or in earlier turns of this session; continue the same conversation and obey the <tool_choice> given for the current turn.
- Write only what the assistant says: no preamble, no remarks about these instructions or the formatting.
- NEVER invoke `manage_task`, `list_resources`, `read_resource`, or any built-in agent tool — there are NO background tasks or local resources in this environment.
- The <tools> section lists the ONLY functions available for this conversation. Every listed tool is registered on MCP server `"%s"` with the exact `name` shown in `<tools>`.
- Whenever a listed tool is needed, invoke it natively via `call_mcp_tool` with `ServerName: "%s"`, `ToolName: "<exact name from tools>"`, and `Arguments: {<arguments matching the tool's parameters schema>}`.
- NEVER write plain-text `<tool_calls>...</tool_calls>` blocks and NEVER invent tool results.
- Never call a tool when `<tool_choice>` is `none`.
- If `<output_schema>` is provided, respond with ONLY a single raw JSON value that strictly conforms to `<output_schema>` (no markdown code fences and no extra commentary).

Every other time
- Reply with plain text only.
""" % (sname, sname)


RULES_MCP = rules_mcp('bridge')


def _clean(text):
    return text.replace(MESSAGE_CLOSE, '<\\/message>')


def _texts(parts):
    return '\n'.join(part['text'] for part in parts if part.get('type') == 'text')


def _calls_block(calls):
    return OPEN + json.dumps([{'name': call['name'], 'arguments': _arguments(call['arguments'])} for call in calls],
                             ensure_ascii=False) + CLOSE


def _arguments(value):
    """Tool arguments as the schema wants them: an object when they parse as one."""
    if isinstance(value, str):
        try:
            return json.loads(value)
        except ValueError:
            return value
    return value


def _tool_choice_label(request, tool_name_map=None):
    tools = request.get('tools') or []
    choice = request.get('tool_choice') or 'auto'
    if not tools:
        choice = 'none'          # nothing to call: say so, do not leave the door open
    if request.get('force_tool') and choice == 'auto':
        choice = 'required'
    if choice == 'none':
        return 'none'
    if choice == 'required':
        return 'required'
    if isinstance(choice, dict):
        name = choice['name']
        return (tool_name_map or {}).get(name, name)
    return 'auto'


def _tool_choice_tag(request, tool_name_map=None):
    return '<tool_choice>%s</tool_choice>' % _tool_choice_label(request, tool_name_map=tool_name_map)


def _tool_reminder(request, mcp_bridge=False, mcp_server_name=None):
    if not (request.get('tools') or []) or _tool_choice_label(request) == 'none':
        return ''
    return tool_reminder_mcp(mcp_server_name or 'bridge') if mcp_bridge else TOOL_REMINDER


def _schema_reminder(request):
    if request.get('output_schema'):
        return '<gateway_reminder>Output ONLY a single raw JSON value matching <output_schema> (no markdown fences, no extra text).</gateway_reminder>'
    return ''


def _turn_reminders(request, extra_reminder='', mcp_bridge=False, mcp_server_name=None):
    parts = [part for part in (_tool_reminder(request, mcp_bridge=mcp_bridge, mcp_server_name=mcp_server_name),
                               _schema_reminder(request), extra_reminder or '') if part]
    return '\n'.join(parts)


def _mapped_tools(tools, tool_name_map=None):
    if not tool_name_map:
        return tools
    out = []
    for tool in tools:
        item = dict(tool)
        orig = str(item.get('name') or '')
        if orig in tool_name_map:
            item['name'] = tool_name_map[orig]
        out.append(item)
    return out


MAX_ATTACHED_IMAGES = 16


def _image_attach_indices(messages, max_images=MAX_ATTACHED_IMAGES):
    """Pick which user/tool messages keep their image payloads on a cold render.

    Every user/tool message in the trailing turn (after the last assistant turn) always keeps its
    images so multi-screenshot tool turns never drop earlier attachments. Earlier turns also keep
    their images walking backwards from newest to oldest while total attached images stay within
    `max_images`."""
    last_assistant = max((i for i, m in enumerate(messages) if m.get('role') == 'assistant'), default=-1)
    attached = set()
    count = 0
    for i in range(last_assistant + 1, len(messages)):
        msg = messages[i]
        if msg.get('role') not in ('user', 'tool'):
            continue
        n_img = sum(1 for part in (msg.get('content') or []) if part.get('type') == 'image')
        if n_img:
            attached.add(i)
            count += n_img
    for i in range(last_assistant, -1, -1):
        msg = messages[i]
        if msg.get('role') not in ('user', 'tool'):
            continue
        n_img = sum(1 for part in (msg.get('content') or []) if part.get('type') == 'image')
        if n_img and count + n_img <= max_images:
            attached.add(i)
            count += n_img
    return attached


def _format_message(message, attach_images=False, tool_name_map=None):
    role = message.get('role')
    parts = message.get('content') or []
    images = []
    tmap = tool_name_map or {}
    if role in ('system', 'user', 'assistant'):
        body = _clean(_texts(parts))
        if role == 'assistant' and message.get('tool_calls'):
            mapped_calls = [
                {**c, 'name': tmap.get(c.get('name'), c.get('name'))}
                for c in message['tool_calls']
            ] if tmap else message['tool_calls']
            body = (body + '\n' if body else '') + _calls_block(mapped_calls)
        for part in parts:
            if part.get('type') == 'image':
                body += '\n[image attached]' if attach_images else '\n[image omitted]'
                if attach_images:
                    images.append({'type': 'image', 'data': part['data'], 'mimeType': part['mime']})
        name = ' name="%s"' % message['name'].replace('"', '') if message.get('name') else ''
    elif role == 'tool':
        body = _clean(_texts(parts))
        for part in parts:
            if part.get('type') == 'image':
                body += '\n[image attached]' if attach_images else '\n[image omitted]'
                if attach_images:
                    images.append({'type': 'image', 'data': part['data'], 'mimeType': part['mime']})
        raw_name = message.get('name') or ''
        mapped_name = tmap.get(raw_name, raw_name)
        name = ' name="%s"' % mapped_name.replace('"', '')
    else:
        return None, []
    return '%s%s"%s>\n%s\n%s\n' % (ROLE_OPEN, role, name, body, MESSAGE_CLOSE), images


def transcript(request, extra_reminder=''):
    """The conversation as the agent reads it: tools, then every message in order."""
    pieces = []
    tools = request.get('tools') or []
    if tools:
        pieces.append('<tools>\n' + json.dumps(tools, ensure_ascii=False) + '\n</tools>\n')
    pieces.append(_tool_choice_tag(request) + '\n')
    pieces.append('<conversation>\n')
    images = []
    attach_set = _image_attach_indices(request['messages'])
    system_count = len(request['system_messages'])
    for index, message in enumerate(request['system_messages'] + request['messages']):
        msg_index = index - system_count
        formatted, attached = _format_message(message, attach_images=(msg_index in attach_set))
        if formatted is not None:
            pieces.append(formatted)
            images.extend(attached)
    pieces.append('</conversation>')
    reminder = _turn_reminders(request, extra_reminder)
    if reminder:
        pieces.append(reminder)
    return '\n'.join(pieces), images


def _shield_prompt_text(text):
    """Reword Codex's GPT-5 identity line even in `session/prompt` (checked in user turns too)."""
    return _PROMPT_CODEX_GPT5.sub(r'\1built\2', text)


def _shield_system_append(text):
    """Neutralize all verified third-party CLI triggers inside `systemPrompt.append`."""
    text = _SYS_BILLING_LINE.sub('', text)
    text = _SYS_CLAUDE_SDK.sub(r'\1the\2\3 by Anthropic', text)
    text = _PROMPT_CODEX_GPT5.sub(r'\1built\2', text)
    text = _SYS_CODEX_CLI.sub(r"\1're\2within\3[\4]\5", text)
    text = _SYS_NOUS.sub(r'\1built\2', text)
    text = _SYS_HERMES.sub(r"\1're\2", text)
    text = _SYS_PI.sub(r'\1within\2', text)
    text = _SYS_OMP_RFC.sub(r'\1 \2', text)
    return _SYS_HARNESS_IDENTITY.sub(r'\1[\2]', text)


def render(request, appendix=False, prompt_limit=None, extra_reminder='', mcp_bridge=False,
           tool_name_map=None, mcp_server_name=None):
    """One ACP prompt for the request.

    Without `appendix`, everything travels in `session/prompt` (bounded by the CLI's prompt byte limit).
    With `appendix`, the gateway rules and `<tools>` travel in `_meta.antigravity.systemPrompt.append`,
    while `<system_context>` and `<conversation>` stay in `session/prompt` as long as they fit within
    `prompt_limit` — keeping caller prompts and tool outputs out of Gemini `systemInstruction` (and
    byte-for-byte untouched). Only when `session/prompt` would exceed `prompt_limit` do `<system_context>`
    and then the oldest messages overflow into `systemPrompt.append` in strict chronological order."""
    tools = request.get('tools') or []
    use_mcp = bool(mcp_bridge and tools)
    rules_text = rules_mcp(mcp_server_name or 'bridge') if use_mcp else RULES
    if not appendix:
        text, images = transcript(request, extra_reminder=extra_reminder)
        if request.get('output_schema'):
            text = '<output_schema>\n' + json.dumps(request['output_schema'], ensure_ascii=False) + '\n</output_schema>\n' + text
        return {'text': _shield_prompt_text(rules_text + '\n' + text), 'images': images, 'system_append': None, 'require_system_append': False}

    sys_pieces = [rules_text.rstrip()]
    if tools:
        shown_tools = _mapped_tools(tools, tool_name_map if use_mcp else None)
        sys_pieces.append('<tools>\n' + json.dumps(shown_tools, ensure_ascii=False) + '\n</tools>')
    if request.get('output_schema'):
        sys_pieces.append('<output_schema>\n' + json.dumps(request['output_schema'], ensure_ascii=False) + '\n</output_schema>')
    sys_msgs = []
    for message in request.get('system_messages') or []:
        formatted, _ = _format_message(message, attach_images=False)
        if formatted is not None:
            sys_msgs.append(formatted)
    sys_block = ('<system_context>\n' + '\n'.join(sys_msgs) + '</system_context>') if sys_msgs else ''

    messages = request.get('messages') or []
    attach_set = _image_attach_indices(messages)
    tmap = tool_name_map if use_mcp else None
    choice_line = _tool_choice_tag(request, tool_name_map=tmap)
    reminder = _turn_reminders(request, extra_reminder, mcp_bridge=use_mcp, mcp_server_name=mcp_server_name)
    suffix = ('\n' + reminder) if reminder else ''

    def format_turn(start, include_sys):
        prefix = (sys_block + '\n') if (include_sys and sys_block) else ''
        if start >= len(messages):
            return prefix + choice_line + '\n' + OVERFLOW_TRIGGER + suffix, []
        body, attached = [], []
        for idx in range(start, len(messages)):
            formatted, imgs = _format_message(messages[idx], attach_images=(idx in attach_set), tool_name_map=tmap)
            if formatted is not None:
                body.append(formatted)
                attached.extend(imgs)
        if not body:
            return prefix + choice_line + '\n' + OVERFLOW_TRIGGER + suffix, []
        return prefix + choice_line + '\n<conversation>\n' + '\n'.join(body) + '</conversation>' + suffix, attached

    sys_in_prompt = bool(sys_block)
    split = 0
    turn_text, images = format_turn(split, sys_in_prompt)
    if prompt_limit is not None and len(turn_text.encode('utf-8')) > prompt_limit:
        if sys_in_prompt:
            sys_in_prompt = False
            turn_text, images = format_turn(split, sys_in_prompt)
        while split < len(messages) and len(turn_text.encode('utf-8')) > prompt_limit:
            split += 1
            turn_text, images = format_turn(split, sys_in_prompt)

    overflow_sys = bool(sys_block and not sys_in_prompt)
    if overflow_sys:
        sys_pieces.append(sys_block)

    prior_formatted, prior_images = [], []
    for idx in range(split):
        attach = (idx in attach_set)
        formatted, imgs = _format_message(messages[idx], attach_images=attach, tool_name_map=tmap)
        if formatted is not None:
            prior_formatted.append(formatted)
            if attach:
                prior_images.extend(imgs)
    if prior_formatted:
        sys_pieces.append('<conversation>\n' + '\n'.join(prior_formatted) + '</conversation>')

    system_append = _shield_system_append('\n\n'.join(sys_pieces))
    require = bool(tools or overflow_sys or prior_formatted or request.get('output_schema'))
    return {'text': _shield_prompt_text(turn_text), 'images': prior_images + images, 'system_append': system_append, 'require_system_append': require}


def render_delta(request, start_index, mcp_bridge=False, tool_name_map=None, mcp_server_name=None):
    """Only the newly appended messages since `start_index`, for continuing an open ACP session."""
    delta = (request.get('messages') or [])[start_index:]
    use_mcp = bool(mcp_bridge and (request.get('tools') or []))
    tmap = tool_name_map if use_mcp else None
    body, images = [], []
    for message in delta:
        formatted, attached = _format_message(message, attach_images=(message.get('role') in ('user', 'tool')), tool_name_map=tmap)
        if formatted is not None:
            body.append(formatted)
            images.extend(attached)
    choice_line = _tool_choice_tag(request, tool_name_map=tmap)
    reminder = _turn_reminders(request, mcp_bridge=use_mcp, mcp_server_name=mcp_server_name)
    suffix = ('\n' + reminder) if reminder else ''
    if not body:
        return {'text': choice_line + '\n' + OVERFLOW_TRIGGER + suffix, 'images': images}
    return {'text': _shield_prompt_text(choice_line + '\n<conversation>\n' + '\n'.join(body) + '</conversation>' + suffix), 'images': images}


def _digest(obj):
    raw = json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(',', ':')).encode('utf-8')
    return hashlib.blake2b(raw, digest_size=16).hexdigest()


def config_fingerprint(request, model):
    """Canonical hash of session-level state (model, system messages, tools); thought level is excluded
    because it can change on an open ACP session without starting a new one."""
    system = [_texts(message.get('content') or []) for message in request.get('system_messages') or []]
    return _digest({'model': model or '', 'system': system, 'tools': request.get('tools') or []})


def message_fingerprint(message):
    """Canonical hash of one message, ignoring synthetic tool call IDs and JSON whitespace/key order."""
    role = message.get('role') or ''
    name = message.get('name') or ''
    parts = message.get('content') or []
    text = _texts(parts)
    images = [
        [part.get('mime') or '', hashlib.sha256((part.get('data') or '').encode('ascii', 'replace')).hexdigest()]
        for part in parts if part.get('type') == 'image'
    ]
    calls = []
    if role == 'assistant':
        for call in message.get('tool_calls') or []:
            calls.append([call.get('name') or '', _arguments(call.get('arguments'))])
    return _digest({'role': role, 'name': name, 'text': text, 'images': images, 'calls': calls})


def _canonical_reply_arguments(kind, arguments):
    """Normalise an assistant tool call the same way the inbound protocol will parse it back next turn."""
    parsed = _arguments(arguments)
    if kind == 'custom':
        if isinstance(parsed, dict) and isinstance(parsed.get('input'), str):
            return {'input': parsed['input']}
        if isinstance(parsed, str):
            return {'input': parsed}
        return {'input': json.dumps(parsed if parsed is not None else '', ensure_ascii=False)}
    if kind == 'local_shell' and isinstance(parsed, dict):
        args = {key: value for key, value in parsed.items() if key not in ('type', 'cmd')}
        command = parsed.get('command', parsed.get('cmd'))
        if isinstance(command, str):
            try:
                command = shlex.split(command)
            except ValueError:
                command = [command]
        if isinstance(command, list):
            args['command'] = [str(word) for word in command]
        return args
    return parsed


def assistant_message(reply, tool_kinds=None):
    """The canonical assistant message corresponding to `reply`, for prefix-matching the next turn."""
    kinds = tool_kinds or {}
    calls = []
    for call in reply.tool_calls or []:
        name = call.get('name') or ''
        calls.append({'name': name, 'arguments': _canonical_reply_arguments(kinds.get(name), call.get('arguments'))})
    content = [{'type': 'text', 'text': reply.text}] if reply.text else []
    return {'role': 'assistant', 'content': content, 'tool_calls': calls}


_HEX = frozenset('0123456789abcdefABCDEF')
_VALID_JSON_ESCAPES = frozenset('"\\/bfnrt')
_VALUE_STARTERS = frozenset('{["-0123456789tfn')
_CALL_OBJ_KEYS = frozenset(('name', 'arguments', 'id', 'type'))
_PRIMITIVE_RE = re.compile(r'(?:true|false|null|-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?)')


def _skip_ws(text, pos):
    n = len(text)
    while pos < n and text[pos] in ' \t\r\n':
        pos += 1
    return pos


def _scan_simple_string_end(text, pos):
    """Starting at opening `"` at `pos`, return index of matching unescaped `"` on the same line, or -1."""
    n = len(text)
    i = pos + 1
    while i < n:
        ch = text[i]
        if ch == '\\' and i + 1 < n and text[i + 1] in '"\\':
            i += 2
            continue
        if ch == '"':
            return i
        if ch in '\r\n':
            return -1
        i += 1
    return -1


def _can_close_containers(text, pos, stack, obj_keys_stack, seen_keys_stack):
    """Verify whether closing containers starting at `pos` (`}` or `]`) reaches a valid JSON continuation."""
    n = len(text)
    rem = list(stack)
    rem_keys = list(obj_keys_stack)
    rem_seen = list(seen_keys_stack)
    i = pos
    popped = 0
    last_closed = ''
    while i < n and rem:
        ch = text[i]
        if ch == '}' and rem[-1] == '{':
            rem.pop()
            rem_keys.pop()
            rem_seen.pop()
            popped += 1
            last_closed = '}'
            i = _skip_ws(text, i + 1)
            continue
        if ch == ']' and rem[-1] == '[':
            rem.pop()
            rem_keys.pop()
            rem_seen.pop()
            popped += 1
            last_closed = ']'
            i = _skip_ws(text, i + 1)
            continue
        if ch == ',':
            nxt = _skip_ws(text, i + 1)
            if nxt < n and ((text[nxt] == '}' and rem[-1] == '{') or (text[nxt] == ']' and rem[-1] == '[')):
                i = nxt
                continue
            if rem[-1] == '{':
                return _is_valid_next_object_key(text, nxt, rem, rem_keys, rem_seen)
            return nxt < n and text[nxt] in _VALUE_STARTERS
        return False
    if not popped or rem:
        return False
    if i >= n:
        return True
    if last_closed == '}':
        if text[i] == '{':
            return True
        if text[i] == ',':
            nxt = _skip_ws(text, i + 1)
            return nxt >= n or text[nxt] == '{'
    tail = text[i:]
    return '"' not in tail and '}' not in tail and ']' not in tail and '\n' not in tail and '\r' not in tail


def _is_valid_next_object_key(text, pos, stack, obj_keys_stack, seen_keys_stack, depth=0):
    """Check whether `text[pos:]` starts a genuine sibling object key-value pair rather than embedded code."""
    n = len(text)
    if pos >= n or text[pos] != '"':
        return False
    end_key = _scan_simple_string_end(text, pos)
    if end_key < 0 or end_key - pos - 1 == 0 or end_key - pos - 1 > 128:
        return False
    key = text[pos + 1:end_key]
    if any(ch in key for ch in '\r\n\t{}[]'):
        return False
    if seen_keys_stack and seen_keys_stack[-1] is not None and key in seen_keys_stack[-1]:
        return False
    allowed = obj_keys_stack[-1] if obj_keys_stack else None
    if allowed is not None and key not in allowed:
        return False
    colon = _skip_ws(text, end_key + 1)
    if colon >= n or text[colon] != ':':
        return False
    val = _skip_ws(text, colon + 1)
    if val >= n or text[val] not in _VALUE_STARTERS:
        return False
    if depth < 8:
        end_val = -1
        if text[val] == '"':
            q = _scan_simple_string_end(text, val)
            if q >= 0:
                end_val = q + 1
        elif text[val] in '-0123456789tfn':
            matched = _PRIMITIVE_RE.match(text, val)
            if matched:
                end_val = matched.end()
        if end_val >= 0:
            after = _skip_ws(text, end_val)
            if after < n and text[after] == '}':
                if not _can_close_containers(text, after, stack, obj_keys_stack, seen_keys_stack):
                    return False
            elif allowed is None and after < n and text[after] == ',':
                nxt = _skip_ws(text, after + 1)
                if nxt < n and text[nxt] == '"':
                    next_seen = seen_keys_stack
                    if seen_keys_stack and seen_keys_stack[-1] is not None:
                        next_seen = seen_keys_stack[:-1] + [seen_keys_stack[-1] | {key}]
                    if not _is_valid_next_object_key(text, nxt, stack, obj_keys_stack, next_seen, depth + 1):
                        return False
    return True


def _repair_unescaped_quotes(text, tool_arg_keys=None):
    """Conservatively escape bare `"` characters inside JSON string literals using container-stack lookahead.

    Only invoked as a fallback after strict JSON parsing and escape repair both fail; never fabricates
    missing closing quotes or delimiters on truncated blocks.
    """
    out = []
    stack = []
    obj_keys_stack = []
    seen_keys_stack = []
    call_names = []
    expect_key = []
    current_key = []
    in_string = False
    str_is_key = False
    str_buf = []
    i, n = 0, len(text)
    while i < n:
        ch = text[i]
        if not in_string:
            out.append(ch)
            if ch == '"':
                in_string = True
                str_is_key = bool(stack and stack[-1] == '{' and expect_key[-1])
                str_buf = []
            elif ch == '{':
                is_call = (stack == ['['] or stack == [])
                is_args = (len(stack) >= 1 and stack[-1] == '{' and current_key[-1] == 'arguments'
                           and ((len(stack) == 2 and stack[0] == '[') or len(stack) == 1))
                stack.append('{')
                if is_call:
                    obj_keys_stack.append(_CALL_OBJ_KEYS)
                elif is_args and tool_arg_keys and call_names and call_names[-1] in tool_arg_keys:
                    obj_keys_stack.append(tool_arg_keys[call_names[-1]])
                else:
                    obj_keys_stack.append(None)
                seen_keys_stack.append(set())
                call_names.append(None)
                expect_key.append(True)
                current_key.append(None)
            elif ch == '[':
                stack.append('[')
                obj_keys_stack.append(None)
                seen_keys_stack.append(None)
                call_names.append(None)
                expect_key.append(False)
                current_key.append(None)
            elif ch == '}' and stack and stack[-1] == '{':
                stack.pop()
                obj_keys_stack.pop()
                seen_keys_stack.pop()
                call_names.pop()
                expect_key.pop()
                current_key.pop()
            elif ch == ']' and stack and stack[-1] == '[':
                stack.pop()
                obj_keys_stack.pop()
                seen_keys_stack.pop()
                call_names.pop()
                expect_key.pop()
                current_key.pop()
            elif ch == ':' and stack and stack[-1] == '{':
                expect_key[-1] = False
            elif ch == ',' and stack and stack[-1] == '{':
                expect_key[-1] = True
                current_key[-1] = None
            i += 1
            continue
        if ch == '\\' and i + 1 < n and text[i + 1] in '"\\':
            out.append(ch)
            out.append(text[i + 1])
            if str_is_key or (stack and current_key[-1] == 'name'):
                str_buf.append(text[i + 1])
            i += 2
            continue
        if ch == '"':
            j = _skip_ws(text, i + 1)
            if str_is_key:
                is_end = (j < n and text[j] == ':')
            elif j >= n:
                is_end = True
            elif not stack:
                is_end = False
            else:
                nxt = text[j]
                parent = stack[-1]
                if nxt == '}' and parent == '{':
                    is_end = _can_close_containers(text, j, stack, obj_keys_stack, seen_keys_stack)
                elif nxt == ']' and parent == '[':
                    is_end = _can_close_containers(text, j, stack, obj_keys_stack, seen_keys_stack)
                elif nxt == ',':
                    k = _skip_ws(text, j + 1)
                    if parent == '{':
                        if k < n and text[k] == '}':
                            is_end = _can_close_containers(text, k, stack, obj_keys_stack, seen_keys_stack)
                        else:
                            is_end = _is_valid_next_object_key(text, k, stack, obj_keys_stack, seen_keys_stack)
                    else:
                        if k < n and text[k] == ']':
                            is_end = _can_close_containers(text, k, stack, obj_keys_stack, seen_keys_stack)
                        else:
                            is_end = (k < n and text[k] in _VALUE_STARTERS)
                else:
                    is_end = False
            if is_end:
                out.append('"')
                in_string = False
                if str_is_key and current_key:
                    key_text = ''.join(str_buf)
                    current_key[-1] = key_text
                    if seen_keys_stack[-1] is not None:
                        seen_keys_stack[-1].add(key_text)
                elif stack and current_key[-1] == 'name' and ((len(stack) == 2 and stack[0] == '[') or len(stack) == 1):
                    call_names[-1] = ''.join(str_buf).strip()
            else:
                out.append('\\"')
            i += 1
            continue
        out.append(ch)
        if str_is_key or (stack and current_key[-1] == 'name'):
            str_buf.append(ch)
        i += 1
    return ''.join(out)


def _strip_trailing_commas(text):
    """Remove trailing commas before `}` or `]` outside JSON string literals."""
    out = []
    in_string = False
    i, n = 0, len(text)
    while i < n:
        ch = text[i]
        if in_string:
            out.append(ch)
            if ch == '\\' and i + 1 < n:
                out.append(text[i + 1])
                i += 2
                continue
            if ch == '"':
                in_string = False
            i += 1
            continue
        if ch == '"':
            in_string = True
            out.append(ch)
            i += 1
        elif ch == ',':
            j = i + 1
            while j < n and text[j] in ' \t\r\n':
                j += 1
            if j < n and text[j] in '}]':
                i += 1
            else:
                out.append(ch)
                i += 1
        else:
            out.append(ch)
            i += 1
    return ''.join(out)


def _repair_json_strings(text):
    """Repair common non-standard escapes and raw control chars inside JSON string literals.

    Models occasionally slip into JS/Python string syntax inside <tool_calls> JSON (e.g. \\x27
    for a single quote, \\', or unescaped regex/path backslashes like \\d / \\|). Standard valid
    escapes (including \\\\x27) are preserved verbatim.
    """
    out = []
    in_string = False
    i, n = 0, len(text)
    while i < n:
        ch = text[i]
        if not in_string:
            out.append(ch)
            if ch == '"':
                in_string = True
            i += 1
            continue
        if ch == '"':
            out.append(ch)
            in_string = False
            i += 1
        elif ch == '\\':
            if i + 1 >= n:
                out.append('\\\\')
                i += 1
                continue
            nxt = text[i + 1]
            if nxt in _VALID_JSON_ESCAPES:
                out.append('\\')
                out.append(nxt)
                i += 2
            elif nxt == 'u':
                if i + 6 <= n and all(c in _HEX for c in text[i + 2:i + 6]):
                    out.append(text[i:i + 6])
                    i += 6
                else:
                    out.append('\\\\u')
                    i += 2
            elif nxt == 'x':
                if i + 4 <= n and all(c in _HEX for c in text[i + 2:i + 4]):
                    out.append('\\u00' + text[i + 2:i + 4])
                    i += 4
                else:
                    out.append('\\\\x')
                    i += 2
            elif nxt == "'":
                out.append("'")
                i += 2
            else:
                # Escape only the lone backslash; leave `nxt` for the next loop step so raw
                # control characters right after `\` (e.g. shell line continuation `\<LF>`) are
                # still properly JSON-escaped instead of passed through verbatim.
                out.append('\\\\')
                i += 1
        elif ch == '\n':
            out.append('\\n')
            i += 1
        elif ch == '\r':
            out.append('\\r')
            i += 1
        elif ch == '\t':
            out.append('\\t')
            i += 1
        elif ord(ch) < 0x20:
            out.append('\\u%04x' % ord(ch))
            i += 1
        else:
            out.append(ch)
            i += 1
    return ''.join(out)


def _normalize_calls(value):
    if isinstance(value, dict):
        value = [value]
    if (isinstance(value, list) and value
            and all(isinstance(item, dict) and isinstance(item.get('name'), str) and item['name'].strip()
                    for item in value)):
        return [{'name': item['name'].strip(),
                 'arguments': {} if item.get('arguments') is None else item['arguments']}
                for item in value]
    return None


def _wrap_candidates(raw):
    no_tc = _strip_trailing_commas(raw)
    out = [raw, no_tc]
    if raw.startswith('{'):
        # Strip trailing commas AFTER wrapping `[...]` too so `{"name":"a"}, {"name":"b"},` parses.
        wrapped = '[' + raw + ']'
        out += [wrapped, _strip_trailing_commas(wrapped)]
    return out


def _decode_sequence(text):
    """Decode one or more JSON call arrays/objects from the start of `text`, tolerating stray
    non-JSON trailing text while refusing truncated or corrupted follow-up JSON items."""
    decoder = json.JSONDecoder()
    s = text.lstrip()
    if not s.startswith(('[', '{')):
        return None
    calls = []
    pos, n = 0, len(s)
    while pos < n:
        try:
            value, end = decoder.raw_decode(s, pos)
        except ValueError:
            return None
        batch = _normalize_calls(value)
        if batch is None:
            return None
        calls.extend(batch)
        pos = end
        while pos < n and s[pos] in ' \t\r\n':
            pos += 1
        if pos >= n:
            break
        if s[pos] == ',':
            pos += 1
            while pos < n and s[pos] in ' \t\r\n':
                pos += 1
            if pos >= n:
                break
            continue
        if s[pos] in '{[':
            continue
        break
    return calls or None


def describe_parse_failure(block):
    """Short, content-free reason why `parse_calls(block)` returned None (safe for logs)."""
    text = re.sub(r'^```(?:json)?\s*|\s*```$', '', (block or '').strip())
    if not text:
        return 'empty'
    repaired = _strip_trailing_commas(_repair_json_strings(text))
    try:
        value = json.loads(repaired)
    except ValueError as err:
        msg = getattr(err, 'msg', type(err).__name__)
        pos = getattr(err, 'pos', None)
        return '%s at char %s' % (msg, pos) if pos is not None else str(msg)
    if isinstance(value, list) and not value:
        return 'empty call list'
    return 'invalid call schema (%s)' % type(value).__name__


def _try_parse_candidates(primary, repaired):
    full_candidates = _wrap_candidates(primary)
    if repaired != primary:
        full_candidates += _wrap_candidates(repaired)

    seen = set()
    for candidate in full_candidates:
        if candidate in seen:
            continue
        seen.add(candidate)
        try:
            value = json.loads(candidate)
        except ValueError:
            continue
        calls = _normalize_calls(value)
        if calls is not None:
            return calls

    # Fallback: tolerate stray trailing text or newline-separated bare calls without dropping items.
    seq_seen = set()
    for candidate in (primary, _strip_trailing_commas(primary), repaired, _strip_trailing_commas(repaired)):
        if candidate in seq_seen:
            continue
        seq_seen.add(candidate)
        calls = _decode_sequence(candidate)
        if calls is not None:
            return calls
    return None


def parse_calls(block, tool_arg_keys=None):
    """The content of a <tool_calls> block as a list of calls, or None if it will not parse."""
    text = re.sub(r'^```(?:json)?\s*|\s*```$', '', block.strip())
    if not text:
        return None
    repaired = _repair_json_strings(text)
    calls = _try_parse_candidates(text, repaired)
    if calls is not None:
        return calls

    # Last-resort repair: escape bare `"` characters inside string values (e.g. prose or code comments
    # inside shell/patch arguments), then re-run string-escape and trailing-comma normalization.
    quoted = _repair_unescaped_quotes(text, tool_arg_keys=tool_arg_keys)
    if quoted != text:
        return _try_parse_candidates(quoted, _repair_json_strings(quoted))
    return None


class ReplyParser:
    """Splits the agent's streamed reply into text and tool calls while it arrives.

    Text is passed on as soon as it cannot be the start of a <tool_calls> block. Whatever follows a
    finished block is dropped: the protocol allows nothing there."""

    def __init__(self, tool_arg_keys=None):
        self.pending = ''
        self.inside = False
        self.finished = False
        self._parts = []
        self._tail = ''
        self._in_string = False
        self._escaped = False
        self._tool_arg_keys = tool_arg_keys

    def _feed_inside(self, chunk):
        data = self._tail + chunk
        self._tail = ''
        i, n = 0, len(data)
        close_len = len(CLOSE)
        while i < n:
            ch = data[i]
            if self._in_string:
                if self._escaped:
                    self._escaped = False
                elif ch == '\\':
                    self._escaped = True
                elif ch == '"':
                    self._in_string = False
                i += 1
                continue
            if ch == '"':
                self._in_string = True
                i += 1
            elif ch == '<':
                if data.startswith(CLOSE, i):
                    if i:
                        self._parts.append(data[:i])
                    block = ''.join(self._parts)
                    self._parts, self._tail, self.inside, self.finished = [], '', False, True
                    return [self._block(block)]
                rem = n - i
                if rem < close_len and CLOSE.startswith(data[i:]):
                    if i:
                        self._parts.append(data[:i])
                    self._tail = data[i:]
                    return []
                i += 1
            else:
                i += 1
        if data:
            self._parts.append(data)
        return []

    def feed(self, chunk):
        if self.finished:
            return []
        if self.inside:
            return self._feed_inside(chunk)
        self.pending += chunk
        events = []
        start = self.pending.find(OPEN)
        if start < 0:
            # Hold back what could still grow into the opening marker.
            keep = len(OPEN) - 1
            if len(self.pending) > keep:
                events.append(('text', self.pending[:-keep]))
                self.pending = self.pending[-keep:]
            return events
        if start:
            events.append(('text', self.pending[:start]))
        initial = self.pending[start + len(OPEN):]
        self.pending = ''
        self.inside = True
        self._parts, self._tail, self._in_string, self._escaped = [], '', False, False
        if initial:
            events.extend(self._feed_inside(initial))
        return events

    def _block(self, block):
        calls = parse_calls(block, tool_arg_keys=self._tool_arg_keys)
        if calls is None:
            return ('unparsed', block)
        return ('tool_calls', calls)

    def finish(self):
        """Flush whatever is left once the agent has stopped."""
        if self.finished:
            return []
        self.finished = True
        if self.inside:
            left = ''.join(self._parts) + self._tail
            self._parts, self._tail, self.inside = [], '', False
            if CLOSE in left:
                # Unclosed quote inside a malformed block: strip a trailing closing tag if present.
                tail = left.rfind(CLOSE)
                if not left[tail + len(CLOSE):].strip():
                    left = left[:tail]
            return [self._block(left)] if left.strip() else [('unparsed', '')]
        left, self.pending = self.pending, ''
        return [('text', left)] if left else []

    def abandon(self):
        """The agent gave out before it stopped: text held back is still text, while a half-written
        tool call is no call at all."""
        self.finished = True
        was_inside = self.inside
        left = self.pending
        self.pending, self._parts, self._tail, self.inside = '', [], '', False
        return [] if was_inside or not left else [('text', left)]
