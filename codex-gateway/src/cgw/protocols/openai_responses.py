"""OpenAI Responses API parser and SSE/JSON formatter for `codex app-server`.

Used by both the vm2api ABI 2 endpoint (`POST /internal/v1/codex/responses`) and the standalone
gateway (`POST /v1/responses`). Translates OpenAI Responses `input`/`instructions`/`tools`/`reasoning`
into official `codex app-server` `thread/start` + `thread/inject_items` + `turn/start` parameters
and parked `item/tool/call` responses, and formats streaming events back to standard OpenAI Responses
SSE frames or complete JSON responses."""
import hashlib
import json
import re

from ..api import ApiError, estimate_tokens, new_id, now, sse, token_counts

BUILTIN_CLIENT_TOOLS = ('local_shell', 'shell', 'apply_patch', 'computer', 'computer_use_preview', 'tool_search')
OUTPUT_KINDS = ('function_call_output', 'custom_tool_call_output', 'local_shell_call_output',
                'shell_call_output', 'apply_patch_call_output', 'computer_call_output', 'tool_search_output')
RESERVED_TOOL_NAMESPACES = frozenset({
    'functions',
    'web',
    'multi_tool_use',
    'python',
    'browser',
    'computer',
    'container',
    'file_search',
    'terminal',
    'tool_search',
    'mcp',
    'collaboration',
})
VALID_TOOL_IDENT_RE = re.compile(r'^[a-zA-Z0-9_-]+$')
SEALED_AGENT_PAYLOAD_RE = re.compile(r'^gAAAAA[A-Za-z0-9_-]+={0,2}$')
MAX_NAMESPACE_NAME_LEN = 64
MAX_NAMESPACE_DESC_LEN = 1024
LOCAL_SHELL_DESCRIPTION = 'Runs a command on the computer and returns what it printed.'
LOCAL_SHELL_SCHEMA = {
    'type': 'object',
    'required': ['command'],
    'properties': {
        'command': {'type': 'array', 'items': {'type': 'string'}, 'description': 'Command and arguments.'},
        'timeout_ms': {'type': 'integer'},
        'working_directory': {'type': 'string'},
        'user': {'type': 'string'},
        'env': {'type': 'object'},
    },
}


def _full_name(name, namespace=None):
    ns = str(namespace or '').strip()
    return ('%s.%s' % (ns, name)) if ns and ns != 'functions' else name


def _normalize_orig_namespace(namespace):
    ns = str(namespace or '').strip()
    return '' if ns == 'functions' else ns


def _is_reserved_namespace(name):
    low = name.lower()
    return low in RESERVED_TOOL_NAMESPACES or low.startswith('mcp__')


def _is_reserved_tool_name(name):
    return name.lower().startswith('mcp__')


def _safe_ident(raw):
    cleaned = re.sub(r'[^a-zA-Z0-9_-]+', '_', str(raw or '')).strip('_')
    return cleaned or 'x'


def _fit_ident(prefix, raw, max_len=None, suffix=''):
    base = prefix + _safe_ident(raw)
    if max_len is None or len(base) + len(suffix) <= max_len:
        return base + suffix
    digest = hashlib.blake2b(str(raw).encode('utf-8'), digest_size=4).hexdigest()
    tail = '_' + digest + suffix
    keep = max(len(prefix), max_len - len(tail))
    return base[:keep] + tail


def _alloc_wire_namespace(orig_ns, used_wire_ns, reserved_direct_ns):
    if (orig_ns and len(orig_ns) <= MAX_NAMESPACE_NAME_LEN
            and VALID_TOOL_IDENT_RE.match(orig_ns)
            and not _is_reserved_namespace(orig_ns)
            and orig_ns not in used_wire_ns):
        used_wire_ns.add(orig_ns)
        return orig_ns
    cand = _fit_ident('ns_', orig_ns, max_len=MAX_NAMESPACE_NAME_LEN)
    if cand not in used_wire_ns and cand not in reserved_direct_ns:
        used_wire_ns.add(cand)
        return cand
    idx = 2
    while True:
        cand = _fit_ident('ns_', orig_ns, max_len=MAX_NAMESPACE_NAME_LEN, suffix='_%d' % idx)
        if cand not in used_wire_ns and cand not in reserved_direct_ns:
            used_wire_ns.add(cand)
            return cand
        idx += 1


def _alloc_wire_tool_name(orig_name, used_wire_names, reserved_direct_names):
    if (orig_name and VALID_TOOL_IDENT_RE.match(orig_name)
            and not _is_reserved_tool_name(orig_name)
            and orig_name not in used_wire_names):
        used_wire_names.add(orig_name)
        return orig_name
    cand = _fit_ident('fn_', orig_name)
    if cand not in used_wire_names and cand not in reserved_direct_names:
        used_wire_names.add(cand)
        return cand
    idx = 2
    while True:
        cand = _fit_ident('fn_', orig_name, suffix='_%d' % idx)
        if cand not in used_wire_names and cand not in reserved_direct_names:
            used_wire_names.add(cand)
            return cand
        idx += 1


def _precollect_direct_names(raw_tools, parent_ns, direct_ns, direct_tools_by_ns):
    for tool in raw_tools or []:
        if not isinstance(tool, dict):
            continue
        kind = str(tool.get('type') or '')
        if kind == 'namespace' and isinstance(tool.get('tools'), list):
            raw_ns = _normalize_orig_namespace(tool.get('name'))
            eff_ns = ('%s_%s' % (parent_ns, raw_ns)) if (parent_ns and raw_ns) else (raw_ns or parent_ns)
            if (eff_ns and len(eff_ns) <= MAX_NAMESPACE_NAME_LEN
                    and VALID_TOOL_IDENT_RE.match(eff_ns)
                    and not _is_reserved_namespace(eff_ns)):
                direct_ns.add(eff_ns)
            _precollect_direct_names(tool.get('tools'), eff_ns, direct_ns, direct_tools_by_ns)
            continue
        if kind == 'function':
            src = tool.get('function') if isinstance(tool.get('function'), dict) else tool
            tname = str(src.get('name') or '').strip()
        elif kind == 'custom':
            src = tool.get('custom') if isinstance(tool.get('custom'), dict) else tool
            tname = str(src.get('name') or tool.get('name') or '').strip()
        elif kind in BUILTIN_CLIENT_TOOLS:
            tname = 'computer' if kind == 'computer_use_preview' else kind
        else:
            tname = ''
        if tname and VALID_TOOL_IDENT_RE.match(tname) and not _is_reserved_tool_name(tname):
            direct_tools_by_ns.setdefault(parent_ns, set()).add(tname)


def restore_tool_call(call, tool_maps=None):
    """Map wire `(namespace, name)` emitted by `codex app-server` back to original client names."""
    wire_name = str((call or {}).get('name') or '')
    raw_ns = (call or {}).get('namespace')
    wire_ns = _normalize_orig_namespace(raw_ns) if raw_ns is not None else ''
    maps = tool_maps if isinstance(tool_maps, dict) else {}
    tool_from_wire = maps.get('tool_from_wire') or {}
    if (wire_ns, wire_name) in tool_from_wire:
        orig_ns, orig_name = tool_from_wire[(wire_ns, wire_name)]
        return orig_ns or None, orig_name
    ns_from_wire = maps.get('ns_from_wire') or {}
    orig_ns = ns_from_wire.get(wire_ns, wire_ns) if wire_ns else ''
    return orig_ns or None, wire_name


def _to_wire_tool(orig_ns, orig_name, tool_maps=None):
    norm_ns = _normalize_orig_namespace(orig_ns)
    maps = tool_maps if isinstance(tool_maps, dict) else {}
    tool_to_wire = maps.get('tool_to_wire') or {}
    if (norm_ns, orig_name) in tool_to_wire:
        return tool_to_wire[(norm_ns, orig_name)]
    ns_to_wire = maps.get('ns_to_wire') or {}
    wire_ns = ns_to_wire.get(norm_ns, norm_ns) if norm_ns else ''
    return wire_ns, orig_name


def _convert_tools(raw_tools):
    """Convert Responses API `tools` into official `codex app-server` `dynamicTools` + metadata.

    Flattens the implicit Responses `functions` namespace into top-level tools, aliases reserved or
    invalid namespace/tool identifiers losslessly for round-trip restoration, merges duplicate
    namespaces, deduplicates duplicate tool names in-place, drops empty namespaces, and truncates
    namespace descriptions to the CLI's 1024-character limit."""
    entries = []              # ordered list of top-level function dicts and namespace dicts
    top_tool_idx = {}         # orig_name -> index in entries
    ns_entries = {}           # orig_ns -> namespace dict in entries
    ns_tool_idx = {}          # orig_ns -> {orig_name -> index in ns['tools']}
    used_wire_ns = set()
    used_wire_tools = {}      # orig_ns -> set of allocated wire tool names
    tool_kinds = {}           # full_name -> 'function'|'custom'|'local_shell'|...
    tool_maps = {
        'ns_to_wire': {},
        'ns_from_wire': {},
        'tool_to_wire': {},
        'tool_from_wire': {},
    }
    web_search = 'disabled'

    direct_ns = set()
    direct_tools_by_ns = {}
    _precollect_direct_names(raw_tools, '', direct_ns, direct_tools_by_ns)

    def ensure_ns(orig_ns, desc):
        clean_desc = str(desc or '')[:MAX_NAMESPACE_DESC_LEN]
        if orig_ns in ns_entries:
            if not ns_entries[orig_ns]['description'] and clean_desc:
                ns_entries[orig_ns]['description'] = clean_desc
            return ns_entries[orig_ns]
        wire_ns = _alloc_wire_namespace(orig_ns, used_wire_ns, direct_ns)
        tool_maps['ns_to_wire'][orig_ns] = wire_ns
        tool_maps['ns_from_wire'][wire_ns] = orig_ns
        entry = {
            'type': 'namespace',
            'name': wire_ns,
            'description': clean_desc,
            'tools': [],
        }
        ns_entries[orig_ns] = entry
        ns_tool_idx[orig_ns] = {}
        entries.append(entry)
        return entry

    def ingest(items, parent_ns, top_level):
        nonlocal web_search
        for tool in items or []:
            if not isinstance(tool, dict):
                if top_level:
                    raise ApiError(400, 'each tool must be an object', 'invalid_request_error', param='tools')
                continue
            kind = str(tool.get('type') or '')
            if kind.startswith('web_search'):
                web_search = 'live'
                continue
            if kind == 'image_generation':
                continue
            if kind == 'namespace' and isinstance(tool.get('tools'), list):
                raw_ns = _normalize_orig_namespace(tool.get('name'))
                eff_ns = ('%s_%s' % (parent_ns, raw_ns)) if (parent_ns and raw_ns) else (raw_ns or parent_ns)
                if eff_ns:
                    ensure_ns(eff_ns, tool.get('description'))
                ingest(tool.get('tools'), eff_ns, False)
                continue
            spec, tkind, orig_name = _convert_single_tool(tool, parent_ns)
            if spec is None:
                continue
            wire_ns = tool_maps['ns_to_wire'].get(parent_ns, '') if parent_ns else ''
            existing_pair = tool_maps['tool_to_wire'].get((parent_ns, orig_name))
            if existing_pair is not None:
                wire_name = existing_pair[1]
            else:
                scope_used = used_wire_tools.setdefault(parent_ns, set())
                scope_direct = direct_tools_by_ns.get(parent_ns) or set()
                wire_name = _alloc_wire_tool_name(orig_name, scope_used, scope_direct)
                tool_maps['tool_to_wire'][(parent_ns, orig_name)] = (wire_ns, wire_name)
                tool_maps['tool_from_wire'][(wire_ns, wire_name)] = (parent_ns, orig_name)
            spec['name'] = wire_name
            tool_kinds[_full_name(orig_name, parent_ns)] = tkind
            if parent_ns:
                ns_entry = ns_entries[parent_ns]
                idx_map = ns_tool_idx[parent_ns]
                if orig_name in idx_map:
                    ns_entry['tools'][idx_map[orig_name]] = spec
                else:
                    idx_map[orig_name] = len(ns_entry['tools'])
                    ns_entry['tools'].append(spec)
            else:
                if orig_name in top_tool_idx:
                    entries[top_tool_idx[orig_name]] = spec
                else:
                    top_tool_idx[orig_name] = len(entries)
                    entries.append(spec)

    ingest(raw_tools, '', True)
    dynamic_tools = [e for e in entries if e.get('type') != 'namespace' or e.get('tools')]
    return dynamic_tools, tool_kinds, web_search, tool_maps


def _convert_single_tool(tool, namespace=''):
    kind = str(tool.get('type') or '')
    if kind == 'function':
        src = tool.get('function') if isinstance(tool.get('function'), dict) else tool
        name = str(src.get('name') or '').strip()
        if not name:
            raise ApiError(400, 'function tool name is required', 'invalid_request_error', param='tools')
        schema = src.get('parameters')
        if not isinstance(schema, dict):
            schema = {'type': 'object', 'properties': {}}
        else:
            schema = _strip_encrypted_schema_flag(schema)
        return {
            'type': 'function',
            'name': name,
            'description': str(src.get('description') or ''),
            'inputSchema': schema,
        }, 'function', name
    if kind == 'custom':
        src = tool.get('custom') if isinstance(tool.get('custom'), dict) else tool
        name = str(src.get('name') or tool.get('name') or '').strip()
        if not name:
            raise ApiError(400, 'custom tool name is required', 'invalid_request_error', param='tools')
        desc = str(src.get('description') or tool.get('description') or '')
        fmt = src.get('format') or tool.get('format')
        input_desc = 'Raw text input for this custom tool.'
        if isinstance(fmt, dict) and isinstance(fmt.get('definition'), str) and fmt['definition'].strip():
            syntax = fmt.get('syntax') or fmt.get('type') or 'custom'
            input_desc = 'Raw text input matching %s grammar.' % syntax
            grammar = 'Input grammar (%s):\n%s' % (syntax, fmt['definition'].strip())
            desc = (desc + '\n\n' + grammar) if desc else grammar
        desc = (desc + '\n\nPass the complete raw text in the `input` field.').strip()
        return {
            'type': 'function',
            'name': name,
            'description': desc,
            'inputSchema': {
                'type': 'object',
                'properties': {'input': {'type': 'string', 'description': input_desc}},
                'required': ['input'],
            },
        }, 'custom', name
    if kind in BUILTIN_CLIENT_TOOLS:
        canonical = 'computer' if kind == 'computer_use_preview' else kind
        desc = str(tool.get('description') or (LOCAL_SHELL_DESCRIPTION if canonical == 'local_shell' else ''))
        schema = tool.get('parameters') if isinstance(tool.get('parameters'), dict) else (
            LOCAL_SHELL_SCHEMA if canonical == 'local_shell' else {'type': 'object', 'properties': {}})
        return {
            'type': 'function',
            'name': canonical,
            'description': desc,
            'inputSchema': schema,
        }, canonical, canonical
    return None, '', ''


def _is_sealed_agent_payload(value):
    return isinstance(value, str) and bool(SEALED_AGENT_PAYLOAD_RE.match(value.strip()))


def _strip_encrypted_schema_flag(node):
    """Strip Codex Multi-Agent v2 boolean `"encrypted": true` annotations from tool schemas
    while leaving ordinary properties literally named `encrypted` (whose value is a dict) intact."""
    if isinstance(node, dict):
        return {
            k: _strip_encrypted_schema_flag(v)
            for k, v in node.items()
            if not (k == 'encrypted' and isinstance(v, bool))
        }
    if isinstance(node, list):
        return [_strip_encrypted_schema_flag(v) for v in node]
    return node


def _agent_message_to_user_message(item):
    """Normalize a Codex Multi-Agent v2 `agent_message` input item into a standard user message.

    Plaintext `encrypted_content` parts (emitted when an upstream did not mark
    `encrypted_function_args: []`) are preserved as `input_text`. Native OpenAI sealed
    `gAAAAA...` payloads cannot be opened by `codex app-server`: inter-agent `MESSAGE`
    items get an explanatory placeholder, while sealed `NEW_TASK` / unlabeled tasks fail
    fast with 400 rather than silently dropping the task into `"Continue."`.
    """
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
            "This subagent's task was sealed by another OpenAI session (gAAAAA...) and cannot be decrypted by this gateway.",
            'invalid_request_error',
            param='input',
        )

    sealed_note = (
        '[This message from %s was sealed by the server that answered that agent, '
        'and only that server can open it, so it was left out here. '
        'An agent\'s final result still reaches the agent that spawned it as text.]'
        % (author or 'another agent')
    )
    parts = []
    for p in raw_parts:
        if isinstance(p, str):
            parts.append({'type': 'input_text', 'text': p})
            continue
        if not isinstance(p, dict):
            continue
        pk = p.get('type')
        if pk in ('input_text', 'output_text', 'text', 'summary_text'):
            parts.append({'type': 'input_text', 'text': str(p.get('text') or '')})
        elif pk in ('input_image', 'image_url'):
            raw = p.get('image_url')
            url = raw.get('url') if isinstance(raw, dict) else (raw or p.get('url'))
            if isinstance(url, str) and url.strip():
                img = {'type': 'input_image', 'image_url': url.strip()}
                if p.get('detail') in ('low', 'high', 'auto'):
                    img['detail'] = p['detail']
                parts.append(img)
        elif pk == 'refusal':
            if p.get('refusal'):
                parts.append({'type': 'input_text', 'text': str(p['refusal'])})
        elif pk == 'encrypted_content':
            val = p.get('encrypted_content')
            if not isinstance(val, str) or not val:
                val = p.get('text')
            if isinstance(val, str) and val:
                parts.append({'type': 'input_text', 'text': sealed_note if _is_sealed_agent_payload(val) else val})

    if not parts:
        return None
    if not has_header and (author or recipient):
        if author and recipient:
            header = 'From %s to %s' % (author, recipient)
        elif author:
            header = 'From %s' % author
        else:
            header = 'To %s' % recipient
        parts.insert(0, {'type': 'input_text', 'text': header})
    return {'type': 'message', 'role': 'user', 'content': parts}


def _content_to_user_inputs(content):
    """Convert Responses message content into official `codex app-server` `UserInput[]`."""
    if isinstance(content, str):
        return [{'type': 'text', 'text': content}]
    out = []
    for part in content if isinstance(content, list) else []:
        if isinstance(part, str):
            out.append({'type': 'text', 'text': part})
            continue
        if not isinstance(part, dict):
            continue
        kind = part.get('type')
        if kind in ('input_text', 'output_text', 'text', 'summary_text'):
            text = part.get('text')
            if text is not None:
                out.append({'type': 'text', 'text': str(text)})
        elif kind in ('input_image', 'image_url'):
            raw = part.get('image_url')
            url = raw.get('url') if isinstance(raw, dict) else (raw or part.get('url'))
            if isinstance(url, str) and url.strip():
                item = {'type': 'image', 'url': url.strip()}
                if part.get('detail') in ('low', 'high', 'auto'):
                    item['detail'] = part['detail']
                out.append(item)
        elif kind == 'refusal':
            if part.get('refusal'):
                out.append({'type': 'text', 'text': str(part['refusal'])})
        elif kind == 'encrypted_content':
            val = part.get('encrypted_content')
            if not isinstance(val, str) or not val:
                val = part.get('text')
            if isinstance(val, str) and val and not _is_sealed_agent_payload(val):
                out.append({'type': 'text', 'text': val})
    return out


def _output_to_dynamic_content(output):
    """Convert Responses tool output (`output` string/list/object) into `DynamicToolCallOutputContentItem[]`."""
    if isinstance(output, str):
        return [{'type': 'inputText', 'text': output}]
    if isinstance(output, list):
        items = []
        for part in output:
            if isinstance(part, str):
                items.append({'type': 'inputText', 'text': part})
            elif isinstance(part, dict):
                kind = part.get('type')
                if kind in ('input_text', 'output_text', 'text'):
                    items.append({'type': 'inputText', 'text': str(part.get('text') or '')})
                elif kind in ('input_image', 'image_url'):
                    raw = part.get('image_url')
                    url = raw.get('url') if isinstance(raw, dict) else (raw or part.get('url'))
                    if isinstance(url, str) and url.strip():
                        items.append({'type': 'inputImage', 'imageUrl': url.strip()})
                else:
                    items.append({'type': 'inputText', 'text': json.dumps(part, ensure_ascii=False)})
        if items:
            return items
    return [{'type': 'inputText', 'text': json.dumps(output if output is not None else '', ensure_ascii=False)}]


def _canonical_json_str(raw):
    if isinstance(raw, str):
        s = raw.strip()
        try:
            return json.dumps(json.loads(s), sort_keys=True, ensure_ascii=False, separators=(',', ':'))
        except ValueError:
            return s
    return json.dumps(raw if raw is not None else {}, sort_keys=True, ensure_ascii=False, separators=(',', ':'))


def _item_hash(item, tool_maps=None):
    """Hash a conversation item canonically so volatile transport fields (id/status/annotations,
    string vs content-part list, or JSON key order in tool arguments) do not break warm prefix reuse."""
    sanitized = _sanitize_history_item(item, tool_maps=tool_maps) if isinstance(item, dict) else None
    if sanitized is not None:
        if sanitized.get('type') == 'function_call':
            sanitized = dict(sanitized, arguments=_canonical_json_str(sanitized.get('arguments')))
        return hashlib.blake2b(json.dumps(sanitized, sort_keys=True, ensure_ascii=False).encode('utf-8'), digest_size=12).hexdigest()
    return hashlib.blake2b(json.dumps(item, sort_keys=True, ensure_ascii=False).encode('utf-8'), digest_size=12).hexdigest()


def _normalize_service_tier(raw):
    text = str(raw or '').strip().lower()
    if text in ('priority', 'fast'):
        return 'fast'
    if text in ('flex', 'default', 'auto'):
        return text
    return None


def _compaction_to_user_message(item):
    """Convert a Responses `compaction` / `compaction_summary` item carrying plaintext summary text
    into a user `<conversation_summary>` message; skip opaque sealed `gAAAAA...` blobs."""
    summary = item.get('summary')
    parts = []
    if isinstance(summary, str) and summary.strip():
        parts.append(summary.strip())
    elif isinstance(summary, list):
        for p in summary:
            if isinstance(p, dict):
                t = str(p.get('text') or '').strip()
                if t:
                    parts.append(t)
    if not parts:
        for key in ('content', 'text'):
            v = item.get(key)
            if isinstance(v, str) and v.strip():
                parts.append(v.strip())
                break
    if not parts:
        enc = str(item.get('encrypted_content') or '').strip()
        if enc and not _is_sealed_agent_payload(enc) and ('<summary>' in enc or '\n' in enc or ' ' in enc):
            parts.append(enc)
    text = '\n'.join(parts).strip()
    if not text:
        return None
    return {
        'type': 'message',
        'role': 'user',
        'content': [{'type': 'input_text', 'text': '<conversation_summary>\n' + text + '\n</conversation_summary>'}],
    }


def _sanitize_history_item(item, tool_maps=None):
    """Convert a Responses input item into a clean raw ResponseItem suitable for `thread/inject_items`."""
    kind = item.get('type') or ('message' if 'role' in item else None)
    if kind == 'agent_message':
        return _agent_message_to_user_message(item)
    if kind in ('compaction', 'compaction_summary'):
        return _compaction_to_user_message(item)
    if kind == 'message':
        role = item.get('role')
        if role == 'system':
            role = 'developer'
        if role not in ('user', 'assistant', 'developer'):
            return None
        content = item.get('content')
        parts = []
        if isinstance(content, str):
            parts.append({'type': 'output_text' if role == 'assistant' else 'input_text', 'text': content})
        elif isinstance(content, list):
            for p in content:
                if isinstance(p, str):
                    parts.append({'type': 'output_text' if role == 'assistant' else 'input_text', 'text': p})
                elif isinstance(p, dict):
                    pk = p.get('type')
                    if pk in ('input_text', 'output_text', 'text', 'summary_text'):
                        parts.append({'type': 'output_text' if role == 'assistant' else 'input_text', 'text': str(p.get('text') or '')})
                    elif pk in ('input_image', 'image_url') and role != 'assistant':
                        raw = p.get('image_url')
                        url = raw.get('url') if isinstance(raw, dict) else (raw or p.get('url'))
                        if isinstance(url, str) and url.strip():
                            parts.append({'type': 'input_image', 'image_url': url.strip()})
        if not parts:
            return None
        return {'type': 'message', 'role': role, 'content': parts}
    if kind == 'function_call':
        args = item.get('arguments')
        if not isinstance(args, str):
            args = json.dumps(args if args is not None else {}, ensure_ascii=False)
        wire_ns, wire_name = _to_wire_tool(item.get('namespace'), str(item.get('name') or ''), tool_maps)
        out = {
            'type': 'function_call',
            'call_id': str(item.get('call_id') or item.get('id') or new_id('call')),
            'name': wire_name,
            'arguments': args,
        }
        if wire_ns:
            out['namespace'] = wire_ns
        return out
    if kind == 'custom_tool_call':
        raw_in = item.get('input')
        text_in = raw_in if isinstance(raw_in, str) else json.dumps(raw_in if raw_in is not None else '', ensure_ascii=False)
        wire_ns, wire_name = _to_wire_tool(item.get('namespace'), str(item.get('name') or ''), tool_maps)
        out = {
            'type': 'function_call',
            'call_id': str(item.get('call_id') or item.get('id') or new_id('call')),
            'name': wire_name,
            'arguments': json.dumps({'input': text_in}, ensure_ascii=False),
        }
        if wire_ns:
            out['namespace'] = wire_ns
        return out
    if kind in OUTPUT_KINDS:
        out = item.get('output')
        out_str = out if isinstance(out, str) else json.dumps(out if out is not None else '', ensure_ascii=False)
        return {
            'type': 'function_call_output',
            'call_id': str(item.get('call_id') or item.get('id') or ''),
            'output': out_str,
        }
    return None



_UNSUPPORTED_STRICT_SCHEMA_KEYS = frozenset({
    'dependentRequired', 'dependentSchemas', 'dependencies',
    'minProperties', 'maxProperties', 'propertyNames', 'patternProperties',
    'unevaluatedProperties', 'if', 'then', 'else', 'not', '$schema', '$id',
})


def _infer_enum_type(vals):
    if not vals:
        return None
    types = set()
    for v in vals:
        if v is None:
            types.add('null')
        elif isinstance(v, bool):
            types.add('boolean')
        elif isinstance(v, int):
            types.add('integer')
        elif isinstance(v, float):
            types.add('number')
        elif isinstance(v, str):
            types.add('string')
        else:
            return None
    return next(iter(types)) if len(types) == 1 else sorted(types)


def _schema_allows_null(node):
    if not isinstance(node, dict):
        return False
    t = node.get('type')
    if t == 'null' or (isinstance(t, list) and 'null' in t):
        return True
    for kw in ('anyOf', 'oneOf'):
        if isinstance(node.get(kw), list) and any(
            isinstance(x, dict) and x.get('type') == 'null' for x in node[kw]
        ):
            return True
    return False


def _make_schema_nullable(node):
    if not isinstance(node, dict) or _schema_allows_null(node):
        return node
    if 'anyOf' in node and isinstance(node['anyOf'], list):
        out = dict(node)
        out['anyOf'] = list(node['anyOf']) + [{'type': 'null'}]
        return out
    return {'anyOf': [node, {'type': 'null'}]}


def normalize_strict_output_schema(schema):
    """Normalize a JSON Schema so OpenAI's strict:true Structured Outputs (used by codex
    app-server's turn/start outputSchema) accepts non-strict caller schemas such as Codex/Astra
    guardian auto-review (`required` subset of `properties`, untyped `enum`, `dependentRequired`)."""
    if not isinstance(schema, dict):
        return schema
    if '$ref' in schema:
        return {'$ref': schema['$ref']}
    node = {k: v for k, v in schema.items() if k not in _UNSUPPORTED_STRICT_SCHEMA_KEYS}
    if 'oneOf' in node and isinstance(node['oneOf'], list):
        existing = list(node.get('anyOf') or []) if isinstance(node.get('anyOf'), list) else []
        node['anyOf'] = existing + list(node.pop('oneOf'))
    if 'enum' in node and 'type' not in node and isinstance(node['enum'], list):
        inferred = _infer_enum_type(node['enum'])
        if inferred:
            node['type'] = inferred
    for defs_key in ('$defs', 'definitions'):
        if defs_key in node and isinstance(node[defs_key], dict):
            node[defs_key] = {k: normalize_strict_output_schema(v) for k, v in node[defs_key].items()}
    for kw in ('anyOf', 'allOf'):
        if kw in node and isinstance(node[kw], list):
            node[kw] = [normalize_strict_output_schema(x) for x in node[kw]]
    if 'items' in node and isinstance(node['items'], dict):
        node['items'] = normalize_strict_output_schema(node['items'])
    if 'prefixItems' in node and isinstance(node['prefixItems'], list):
        node['prefixItems'] = [normalize_strict_output_schema(x) for x in node['prefixItems']]
    t = node.get('type')
    is_obj = t == 'object' or (isinstance(t, list) and 'object' in t) or isinstance(node.get('properties'), dict)
    if is_obj:
        if 'type' not in node:
            node['type'] = 'object'
        node['additionalProperties'] = False
        props = node.get('properties')
        if isinstance(props, dict):
            orig_req = set(node.get('required') or []) if isinstance(node.get('required'), list) else set()
            new_props = {}
            for k, v in props.items():
                nv = normalize_strict_output_schema(v)
                if k not in orig_req:
                    nv = _make_schema_nullable(nv)
                new_props[k] = nv
            node['properties'] = new_props
            node['required'] = list(new_props.keys())
        else:
            node['properties'] = {}
            node['required'] = []
    return node


def parse(body, headers=None, session=None):
    """Parse an OpenAI Responses API body into normalized `envd` run parameters + metadata."""
    if not isinstance(body, dict):
        raise ApiError(400, 'request body must be a JSON object', 'invalid_request_error')
    model = str(body.get('model') or '').strip()
    if not model:
        raise ApiError(400, 'model is required', 'invalid_request_error', param='model')
    raw_input = body.get('input')
    if isinstance(raw_input, str):
        items = [{'type': 'message', 'role': 'user', 'content': raw_input}]
    elif isinstance(raw_input, list) and raw_input:
        items = raw_input
    else:
        raise ApiError(400, 'input must be a non-empty list or string', 'invalid_request_error', param='input')

    base_parts = []
    if isinstance(body.get('instructions'), str) and body['instructions'].strip():
        base_parts.append(body['instructions'].strip())
    dev_parts = []
    raw_tools = list(body.get('tools') or [])
    reasoning_cfg = body.get('reasoning') if isinstance(body.get('reasoning'), dict) else {}
    effort = reasoning_cfg.get('effort')
    summary = reasoning_cfg.get('summary')

    # Extract leading system/developer instructions and inline additional_tools / configuration_update
    conv_items = []
    leading = True
    for item in items:
        if not isinstance(item, dict):
            raise ApiError(400, 'each input item must be an object', 'invalid_request_error', param='input')
        kind = item.get('type') or ('message' if 'role' in item else None)
        if kind == 'configuration_update':
            upd = item.get('reasoning') if isinstance(item.get('reasoning'), dict) else {}
            if upd.get('effort') or item.get('effort'):
                effort = upd.get('effort') or item.get('effort')
            continue
        if kind == 'additional_tools' and isinstance(item.get('tools'), list):
            raw_tools.extend(item['tools'])
            continue
        if kind == 'reasoning':
            # Skip prior encrypted/opaque reasoning blobs cleanly
            continue
        if kind == 'message' and item.get('role') in ('system', 'developer') and leading:
            texts = [p['text'] for p in _content_to_user_inputs(item.get('content')) if p.get('type') == 'text' and p.get('text')]
            joined = '\n'.join(texts).strip()
            if joined:
                if item.get('role') == 'system':
                    base_parts.append(joined)
                else:
                    dev_parts.append(joined)
            continue
        leading = False
        conv_items.append(item)

    dynamic_tools, tool_kinds, web_search, tool_maps = _convert_tools(raw_tools)

    # Extract output_schema from text.format when json_schema is requested.
    # codex app-server forwards outputSchema with strict:true (`codex_output_schema`), so normalize
    # non-strict schemas (e.g. Codex/Astra guardian review with partial `required` / `dependentRequired`).
    output_schema = None
    text_cfg = body.get('text')
    if isinstance(text_cfg, dict) and isinstance(text_cfg.get('format'), dict):
        fmt = text_cfg['format']
        if fmt.get('type') == 'json_schema' and isinstance(fmt.get('schema'), dict):
            output_schema = normalize_strict_output_schema(fmt['schema'])

    # Split trailing tool outputs (for parked tool_resume) or trailing user messages (for warm_followup / turn_start)
    trailing_tool_outputs = []
    idx = len(conv_items) - 1
    while idx >= 0:
        it = conv_items[idx]
        kind = it.get('type') or ('message' if 'role' in it else None)
        if kind in OUTPUT_KINDS:
            trailing_tool_outputs.append({
                'call_id': str(it.get('call_id') or it.get('id') or ''),
                'content_items': _output_to_dynamic_content(it.get('output')),
                'success': True,
            })
            idx -= 1
        else:
            break
    trailing_tool_outputs.reverse()

    trailing_user_inputs = []
    history_end = len(conv_items)
    if not trailing_tool_outputs:
        j = len(conv_items) - 1
        user_slice = []
        while j >= 0:
            it = conv_items[j]
            kind = it.get('type') or ('message' if 'role' in it else None)
            if kind == 'message' and it.get('role') == 'user':
                user_slice.append(it)
                j -= 1
            elif kind in ('input_text', 'input_image'):
                user_slice.append({'type': 'message', 'role': 'user', 'content': [it]})
                j -= 1
            elif kind == 'agent_message':
                msg = _agent_message_to_user_message(it)
                if msg is not None:
                    user_slice.append(msg)
                j -= 1
            else:
                break
        if user_slice:
            user_slice.reverse()
            for u in user_slice:
                trailing_user_inputs.extend(_content_to_user_inputs(u.get('content')))
            history_end = j + 1

    history_items = []
    for it in conv_items[:history_end]:
        sanitized = _sanitize_history_item(it, tool_maps=tool_maps)
        if sanitized is not None:
            history_items.append(sanitized)

    item_hashes = [_item_hash(it, tool_maps=tool_maps) for it in conv_items]

    # Determine stable session_key for warm thread & parked tool reuse
    hdrs = {str(k).lower(): v for k, v in (headers or {}).items()} if isinstance(headers, dict) else {}
    raw_cache_key = (
        body.get('prompt_cache_key')
        or body.get('conversation_id')
        or body.get('session_id')
        or (session or {}).get('prompt_cache_key')
        or (session or {}).get('session_id')
        or (session or {}).get('conversation_id')
        or hdrs.get('session-id')
        or hdrs.get('session_id')
        or hdrs.get('x-session-id')
        or hdrs.get('conversation-id')
        or hdrs.get('conversation_id')
        or hdrs.get('x-conversation-id')
    )
    if isinstance(raw_cache_key, str) and raw_cache_key.strip():
        session_key = 'pk:' + hashlib.blake2b(raw_cache_key.strip().encode('utf-8'), digest_size=16).hexdigest()
    elif item_hashes:
        # Derive fallback session key from (model, first user/item hash) so small dynamic changes
        # in system/developer instructions (e.g. timestamps) still find the warm thread.
        seed = (model + '\0' + item_hashes[0]).encode('utf-8')
        session_key = 'm0:' + hashlib.blake2b(seed, digest_size=16).hexdigest()
    else:
        session_key = None

    return {
        'model': model,
        'stream': bool(body.get('stream', False)),
        'session_key': session_key,
        'base_instructions': '\n\n'.join(base_parts) or None,
        'developer_instructions': '\n\n'.join(dev_parts) or None,
        'dynamic_tools': dynamic_tools,
        'tool_kinds': tool_kinds,
        'tool_maps': tool_maps,
        'web_search': web_search,
        'effort': str(effort) if effort else None,
        'summary': str(summary) if summary else None,
        'service_tier': _normalize_service_tier(body.get('service_tier')),
        'output_schema': output_schema,
        'history_items': history_items,
        'user_inputs': trailing_user_inputs,
        'tool_outputs': trailing_tool_outputs,
        'item_hashes': item_hashes,
        'estimated_input_tokens': estimate_tokens(json.dumps(items, ensure_ascii=False)),
    }


def _build_usage_obj(usage, fallback_in=0, fallback_out=0):
    c = token_counts(usage, fallback_in=fallback_in, fallback_out=fallback_out)
    return {
        'input_tokens': c['input_tokens'],
        'input_tokens_details': {'cached_tokens': c['cached_tokens']},
        'output_tokens': c['output_tokens'],
        'output_tokens_details': {'reasoning_tokens': c['reasoning_tokens']},
        'total_tokens': c['total_tokens'],
    }


def _build_tool_output_item(call, tool_kinds, tool_maps=None):
    ns, name = restore_tool_call(call, tool_maps)
    full = _full_name(name, ns)
    kind = tool_kinds.get(full) or tool_kinds.get(name) or 'function'
    call_id = str(call.get('call_id') or new_id('call'))
    args_str = call.get('arguments')
    if not isinstance(args_str, str):
        args_str = json.dumps(args_str if args_str is not None else {}, ensure_ascii=False)
    if kind == 'custom':
        raw_input = args_str
        try:
            parsed = json.loads(args_str)
            if isinstance(parsed, dict) and 'input' in parsed:
                raw_input = str(parsed['input'])
        except ValueError:
            pass
        item = {
            'id': new_id('ctc'),
            'type': 'custom_tool_call',
            'status': 'completed',
            'call_id': call_id,
            'name': name,
            'input': raw_input,
        }
        if ns:
            item['namespace'] = ns
        return item
    if kind == 'local_shell':
        try:
            parsed = json.loads(args_str)
            action = dict(parsed) if isinstance(parsed, dict) else {}
        except ValueError:
            action = {}
        action['type'] = 'exec'
        return {
            'id': new_id('lsh'),
            'type': 'local_shell_call',
            'status': 'completed',
            'call_id': call_id,
            'action': action,
        }
    item = {
        'id': new_id('fc'),
        'type': 'function_call',
        'status': 'completed',
        'call_id': call_id,
        'name': name,
        'arguments': args_str,
    }
    if ns:
        item['namespace'] = ns
        item['encrypted_function_args'] = []
    return item


def build_response_object(response_id, model, status, output_items, usage=None, created_at=None,
                          incomplete_reason=None, error=None, service_tier=None):
    resp = {
        'id': response_id,
        'object': 'response',
        'created_at': created_at or now(),
        'status': status,
        'model': model,
        'output': output_items,
        'error': error,
        'incomplete_details': {'reason': incomplete_reason} if incomplete_reason else None,
        'usage': usage,
    }
    if service_tier:
        resp['service_tier'] = service_tier
    return resp


def format_json(parsed_req, result, response_id=None):
    """Build a complete non-streaming OpenAI Responses JSON object."""
    rid = response_id or new_id('resp')
    created = now()
    output = []
    rs = result.get('reasoning_summary') or ''
    rt = result.get('reasoning') or ''
    if rs or rt:
        r_item = {
            'id': new_id('rs'),
            'type': 'reasoning',
            'summary': [{'type': 'summary_text', 'text': rs}] if rs else [],
        }
        if rt:
            r_item['content'] = [{'type': 'reasoning_text', 'text': rt}]
        output.append(r_item)
    text = result.get('text') or ''
    if text:
        output.append({
            'id': new_id('msg'),
            'type': 'message',
            'role': 'assistant',
            'status': 'completed',
            'content': [{'type': 'output_text', 'text': text, 'annotations': []}],
        })
    for call in result.get('tool_calls') or []:
        output.append(_build_tool_output_item(call, parsed_req.get('tool_kinds') or {}, parsed_req.get('tool_maps')))
    stop = result.get('stop_reason') or 'end_turn'
    status = 'completed'
    incomplete = None
    if stop == 'max_tokens':
        status = 'incomplete'
        incomplete = 'max_output_tokens'
    elif stop == 'cancelled':
        status = 'incomplete'
        incomplete = 'cancelled'
    elif stop == 'error':
        status = 'failed'
    usage = _build_usage_obj(
        result.get('usage'),
        fallback_in=parsed_req.get('estimated_input_tokens', 0),
        fallback_out=estimate_tokens(text + rs + rt),
    )
    return build_response_object(
        rid, parsed_req['model'], status, output, usage=usage, created_at=created,
        incomplete_reason=incomplete, error=result.get('error') if status == 'failed' else None,
        service_tier=parsed_req.get('service_tier'),
    )


class StreamEmitter:
    """Translates live `envd` turn events into compliant OpenAI Responses SSE byte frames."""

    def __init__(self, parsed_req, response_id=None):
        self.parsed_req = parsed_req
        self.model = parsed_req['model']
        self.tool_kinds = parsed_req.get('tool_kinds') or {}
        self.tool_maps = parsed_req.get('tool_maps') or {}
        self.service_tier = parsed_req.get('service_tier')
        self.response_id = response_id or new_id('resp')
        self.created_at = now()
        self.seq = 0
        self.started = False
        self.output_items = []
        self.reasoning_item = None
        self.reasoning_idx = None
        self.reasoning_summary_parts = []
        self.reasoning_text_parts = []
        self.msg_item = None
        self.msg_idx = None
        self.msg_text_parts = []
        self.emitted_calls = set()

    def _frame(self, event_name, payload):
        payload = dict(payload, type=event_name, sequence_number=self.seq)
        self.seq += 1
        return sse(event_name, payload)

    def start_frames(self):
        if self.started:
            return []
        self.started = True
        base = build_response_object(
            self.response_id, self.model, 'in_progress', [], usage=None,
            created_at=self.created_at, service_tier=self.service_tier,
        )
        return [
            self._frame('response.created', {'response': dict(base, status='in_progress')}),
            self._frame('response.in_progress', {'response': base}),
        ]

    def _ensure_reasoning_open(self):
        frames = self.start_frames()
        if self.reasoning_item is None:
            self.reasoning_idx = len(self.output_items)
            self.reasoning_item = {
                'id': new_id('rs'),
                'type': 'reasoning',
                'summary': [],
            }
            self.output_items.append(self.reasoning_item)
            frames.append(self._frame('response.output_item.added', {
                'output_index': self.reasoning_idx,
                'item': self.reasoning_item,
            }))
            frames.append(self._frame('response.reasoning_summary_part.added', {
                'item_id': self.reasoning_item['id'],
                'output_index': self.reasoning_idx,
                'summary_index': 0,
                'part': {'type': 'summary_text', 'text': ''},
            }))
        return frames

    def _close_reasoning(self):
        if self.reasoning_item is None:
            return []
        frames = []
        summary_text = ''.join(self.reasoning_summary_parts)
        raw_text = ''.join(self.reasoning_text_parts)
        if summary_text:
            self.reasoning_item['summary'] = [{'type': 'summary_text', 'text': summary_text}]
        if raw_text:
            self.reasoning_item['content'] = [{'type': 'reasoning_text', 'text': raw_text}]
        frames.append(self._frame('response.reasoning_summary_text.done', {
            'item_id': self.reasoning_item['id'],
            'output_index': self.reasoning_idx,
            'summary_index': 0,
            'text': summary_text,
        }))
        frames.append(self._frame('response.reasoning_summary_part.done', {
            'item_id': self.reasoning_item['id'],
            'output_index': self.reasoning_idx,
            'summary_index': 0,
            'part': {'type': 'summary_text', 'text': summary_text},
        }))
        frames.append(self._frame('response.output_item.done', {
            'output_index': self.reasoning_idx,
            'item': self.reasoning_item,
        }))
        self.reasoning_item = None
        return frames

    def _ensure_message_open(self):
        frames = self.start_frames()
        frames.extend(self._close_reasoning())
        if self.msg_item is None:
            self.msg_idx = len(self.output_items)
            self.msg_item = {
                'id': new_id('msg'),
                'type': 'message',
                'role': 'assistant',
                'status': 'in_progress',
                'content': [],
            }
            self.output_items.append(self.msg_item)
            frames.append(self._frame('response.output_item.added', {
                'output_index': self.msg_idx,
                'item': self.msg_item,
            }))
            frames.append(self._frame('response.content_part.added', {
                'item_id': self.msg_item['id'],
                'output_index': self.msg_idx,
                'content_index': 0,
                'part': {'type': 'output_text', 'text': '', 'annotations': []},
            }))
        return frames

    def _close_message(self):
        if self.msg_item is None:
            return []
        text = ''.join(self.msg_text_parts)
        part = {'type': 'output_text', 'text': text, 'annotations': []}
        self.msg_item['status'] = 'completed'
        self.msg_item['content'] = [part]
        frames = [
            self._frame('response.output_text.done', {
                'item_id': self.msg_item['id'],
                'output_index': self.msg_idx,
                'content_index': 0,
                'text': text,
            }),
            self._frame('response.content_part.done', {
                'item_id': self.msg_item['id'],
                'output_index': self.msg_idx,
                'content_index': 0,
                'part': part,
            }),
            self._frame('response.output_item.done', {
                'output_index': self.msg_idx,
                'item': self.msg_item,
            }),
        ]
        self.msg_item = None
        return frames

    def on_event(self, event):
        kind = event.get('type')
        if kind == 'reasoning_summary_delta':
            delta = event.get('delta') or ''
            if not delta:
                return []
            frames = self._ensure_reasoning_open()
            self.reasoning_summary_parts.append(delta)
            frames.append(self._frame('response.reasoning_summary_text.delta', {
                'item_id': self.reasoning_item['id'],
                'output_index': self.reasoning_idx,
                'summary_index': 0,
                'delta': delta,
            }))
            return frames
        if kind == 'reasoning_delta':
            delta = event.get('delta') or ''
            if not delta:
                return []
            frames = self._ensure_reasoning_open()
            self.reasoning_text_parts.append(delta)
            frames.append(self._frame('response.reasoning_text.delta', {
                'item_id': self.reasoning_item['id'],
                'output_index': self.reasoning_idx,
                'content_index': 0,
                'delta': delta,
            }))
            return frames
        if kind == 'text_delta':
            delta = event.get('delta') or ''
            if not delta:
                return []
            frames = self._ensure_message_open()
            self.msg_text_parts.append(delta)
            frames.append(self._frame('response.output_text.delta', {
                'item_id': self.msg_item['id'],
                'output_index': self.msg_idx,
                'content_index': 0,
                'delta': delta,
            }))
            return frames
        if kind == 'tool_call':
            call = event.get('call') or {}
            cid = call.get('call_id')
            if cid and cid in self.emitted_calls:
                return []
            if cid:
                self.emitted_calls.add(cid)
            frames = self.start_frames()
            frames.extend(self._close_reasoning())
            frames.extend(self._close_message())
            item = _build_tool_output_item(call, self.tool_kinds, self.tool_maps)
            out_idx = len(self.output_items)
            self.output_items.append(item)
            adding = dict(item, status='in_progress')
            if item['type'] == 'function_call':
                adding['arguments'] = ''
                frames.append(self._frame('response.output_item.added', {'output_index': out_idx, 'item': adding}))
                frames.append(self._frame('response.function_call_arguments.delta', {
                    'item_id': item['id'],
                    'output_index': out_idx,
                    'delta': item['arguments'],
                }))
                frames.append(self._frame('response.function_call_arguments.done', {
                    'item_id': item['id'],
                    'output_index': out_idx,
                    'arguments': item['arguments'],
                }))
            elif item['type'] == 'custom_tool_call':
                adding['input'] = ''
                frames.append(self._frame('response.output_item.added', {'output_index': out_idx, 'item': adding}))
                frames.append(self._frame('response.custom_tool_call_input.delta', {
                    'item_id': item['id'],
                    'output_index': out_idx,
                    'delta': item['input'],
                }))
                frames.append(self._frame('response.custom_tool_call_input.done', {
                    'item_id': item['id'],
                    'output_index': out_idx,
                    'input': item['input'],
                }))
            else:
                frames.append(self._frame('response.output_item.added', {'output_index': out_idx, 'item': adding}))
            frames.append(self._frame('response.output_item.done', {'output_index': out_idx, 'item': item}))
            return frames
        return []

    def finish(self, result):
        frames = self.start_frames()
        frames.extend(self._close_reasoning())
        frames.extend(self._close_message())
        stop = result.get('stop_reason') or 'end_turn'
        usage = _build_usage_obj(
            result.get('usage'),
            fallback_in=self.parsed_req.get('estimated_input_tokens', 0),
            fallback_out=estimate_tokens(''.join(self.msg_text_parts)),
        )
        if stop == 'error':
            err = result.get('error') or {'code': 'codex_turn_failed', 'message': 'turn failed'}
            resp = build_response_object(
                self.response_id, self.model, 'failed', self.output_items, usage=usage,
                created_at=self.created_at, error={'code': err.get('code', 'codex_turn_failed'),
                                                   'message': err.get('message', 'turn failed')},
                service_tier=self.service_tier,
            )
            frames.append(self._frame('response.failed', {'response': resp}))
            return frames
        if stop in ('max_tokens', 'cancelled'):
            reason = 'max_output_tokens' if stop == 'max_tokens' else 'cancelled'
            resp = build_response_object(
                self.response_id, self.model, 'incomplete', self.output_items, usage=usage,
                created_at=self.created_at, incomplete_reason=reason, service_tier=self.service_tier,
            )
            frames.append(self._frame('response.incomplete', {'response': resp}))
            return frames
        resp = build_response_object(
            self.response_id, self.model, 'completed', self.output_items, usage=usage,
            created_at=self.created_at, service_tier=self.service_tier,
        )
        frames.append(self._frame('response.completed', {'response': resp}))
        return frames
