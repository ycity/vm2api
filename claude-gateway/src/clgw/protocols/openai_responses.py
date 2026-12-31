"""OpenAI Responses (`/v1/responses`) protocol adapter for claude-gateway.

Supports Codex CLI and standard OpenAI Responses clients (`instructions`, `input` items including
messages, images, `function_call`/`function_call_output`, `custom_tool_call`/`custom_tool_call_output`,
`local_shell_call`/`local_shell_call_output`, `tools` including `function`, `custom`, `namespace`,
and `local_shell`/`shell`/`apply_patch`, plus `reasoning.effort`)."""
import json
import re

from ..api import ApiError, estimate_tokens, new_id, now, sse, token_counts
from . import common

BUILTIN_CLIENT_TOOLS = ('local_shell', 'shell', 'apply_patch', 'computer', 'computer_use_preview')
OUTPUT_KINDS = ('function_call_output', 'custom_tool_call_output', 'local_shell_call_output',
                'shell_call_output', 'apply_patch_call_output', 'computer_call_output')
DATA_URL_RE = re.compile(r'^data:([^;,]+);base64,(.+)$', re.S)

LOCAL_SHELL_SCHEMA = {
    'type': 'object',
    'required': ['command'],
    'properties': {
        'command': {'type': 'array', 'items': {'type': 'string'}, 'description': 'Command and arguments.'},
        'timeout_ms': {'type': 'integer'},
        'working_directory': {'type': 'string'},
    },
}


def _image_url_to_anthropic_block(url):
    m = DATA_URL_RE.match(str(url or '').strip())
    if not m:
        return None
    return {
        'type': 'image',
        'source': {
            'type': 'base64',
            'media_type': m.group(1).strip() or 'image/png',
            'data': m.group(2).strip(),
        },
    }


def _parse_content_blocks(content):
    if isinstance(content, str):
        return [{'type': 'text', 'text': content}]
    if not isinstance(content, list):
        return [{'type': 'text', 'text': str(content or '')}]
    blocks = []
    for part in content:
        if isinstance(part, str):
            blocks.append({'type': 'text', 'text': part})
        elif isinstance(part, dict):
            ptype = part.get('type')
            if ptype in ('input_text', 'output_text', 'text'):
                blocks.append({'type': 'text', 'text': str(part.get('text') or '')})
            elif ptype in ('input_image', 'image_url'):
                raw_url = part.get('image_url')
                url = raw_url.get('url') if isinstance(raw_url, dict) else raw_url
                img = _image_url_to_anthropic_block(url)
                if img is not None:
                    blocks.append(img)
    return blocks


def _extract_tools(raw_tools, parent_ns='', out=None):
    if out is None:
        out = []
    for tool in raw_tools or []:
        if not isinstance(tool, dict):
            continue
        kind = str(tool.get('type') or '')
        if kind.startswith('web_search') or kind == 'image_generation':
            continue
        if kind == 'namespace' and isinstance(tool.get('tools'), list):
            ns = str(tool.get('name') or '').strip()
            eff = ('%s.%s' % (parent_ns, ns)) if (parent_ns and ns) else (ns or parent_ns)
            _extract_tools(tool.get('tools'), eff, out)
            continue
        if kind == 'function':
            src = tool.get('function') if isinstance(tool.get('function'), dict) else tool
            name = str(src.get('name') or '').strip()
            if name:
                out.append({
                    'orig_name': name,
                    'orig_ns': parent_ns,
                    'description': str(src.get('description') or ''),
                    'input_schema': src.get('parameters') or {'type': 'object', 'properties': {}},
                    'tool_kind': 'function',
                })
        elif kind == 'custom':
            src = tool.get('custom') if isinstance(tool.get('custom'), dict) else tool
            name = str(src.get('name') or tool.get('name') or '').strip()
            if name:
                desc = str(src.get('description') or tool.get('description') or '')
                fmt = src.get('format') or tool.get('format')
                if isinstance(fmt, dict) and fmt.get('definition'):
                    desc = (desc + '\nGrammar/format:\n' + str(fmt['definition'])).strip()
                out.append({
                    'orig_name': name,
                    'orig_ns': parent_ns,
                    'description': desc,
                    'input_schema': {
                        'type': 'object',
                        'required': ['input'],
                        'properties': {'input': {'type': 'string', 'description': 'Raw tool input string.'}},
                    },
                    'tool_kind': 'custom',
                })
        elif kind in BUILTIN_CLIENT_TOOLS:
            name = 'computer' if kind == 'computer_use_preview' else kind
            schema = LOCAL_SHELL_SCHEMA if kind in ('local_shell', 'shell') else {'type': 'object', 'properties': {}}
            out.append({
                'orig_name': name,
                'orig_ns': parent_ns,
                'description': str(tool.get('description') or ('Execute %s tool.' % name)),
                'input_schema': schema,
                'tool_kind': kind,
            })
    return out


def parse(body, headers=None):
    if not isinstance(body, dict):
        raise ApiError(400, 'request body must be a JSON object', 'invalid_request_error')
    reasoning = body.get('reasoning') if isinstance(body.get('reasoning'), dict) else {}
    model, effort = common.split_model_and_effort(body.get('model'), explicit_effort=reasoning.get('effort'))

    sys_parts = []
    if isinstance(body.get('instructions'), str) and body['instructions'].strip():
        sys_parts.append(body['instructions'].strip())

    raw_input = body.get('input')
    if isinstance(raw_input, str):
        items = [{'type': 'message', 'role': 'user', 'content': raw_input}]
    elif isinstance(raw_input, list):
        items = raw_input
    else:
        raise ApiError(400, 'input must be a string or list', 'invalid_request_error', param='input')

    messages = []

    def append_block(role, block):
        if messages and messages[-1]['role'] == role:
            messages[-1]['content'].append(block)
        else:
            messages.append({'role': role, 'content': [block]})

    for item in items:
        if not isinstance(item, dict):
            continue
        itype = str(item.get('type') or 'message')
        if itype == 'message':
            role = str(item.get('role') or 'user').lower()
            blocks = _parse_content_blocks(item.get('content'))
            if role in ('system', 'developer'):
                txt = '\n'.join(b['text'] for b in blocks if b.get('type') == 'text' and b.get('text'))
                if txt:
                    if not messages:
                        sys_parts.append(txt)
                    else:
                        append_block('user', {'type': 'text', 'text': '<developer>\n%s\n</developer>' % txt})
            elif role in ('user', 'assistant'):
                for b in blocks:
                    append_block(role, b)
        elif itype in ('function_call', 'custom_tool_call', 'local_shell_call', 'shell_call', 'apply_patch_call'):
            cid = str(item.get('call_id') or item.get('id') or new_id('call'))
            ns = str(item.get('namespace') or '').strip()
            raw_name = str(item.get('name') or itype.replace('_call', ''))
            full_name = ('%s.%s' % (ns, raw_name)) if (ns and ns != 'functions') else raw_name
            if itype == 'custom_tool_call':
                inp = {'input': str(item.get('input') or '')}
            elif itype in ('local_shell_call', 'shell_call'):
                action = item.get('action') if isinstance(item.get('action'), dict) else {}
                inp = action or {'command': item.get('command') or []}
            else:
                raw_args = item.get('arguments')
                if isinstance(raw_args, dict):
                    inp = raw_args
                else:
                    try:
                        parsed_args = json.loads(str(raw_args or '{}'))
                        inp = parsed_args if isinstance(parsed_args, dict) else {'value': parsed_args}
                    except ValueError:
                        inp = {'raw': str(raw_args or '')}
            append_block('assistant', {'type': 'tool_use', 'id': cid, 'name': full_name, 'input': inp})
        elif itype in OUTPUT_KINDS:
            cid = str(item.get('call_id') or '')
            raw_out = item.get('output')
            if isinstance(raw_out, list):
                content = _parse_content_blocks(raw_out)
            elif isinstance(raw_out, str):
                content = raw_out
            else:
                content = json.dumps(raw_out if raw_out is not None else '', ensure_ascii=False)
            append_block('user', {'type': 'tool_result', 'tool_use_id': cid, 'content': content, 'is_error': False})

    if not messages:
        raise ApiError(400, 'input contains no user or assistant messages', 'invalid_request_error', param='input')

    system_prompt = sys_parts if sys_parts else None
    raw_tools = _extract_tools(body.get('tools') or [])
    tools, tool_maps, tool_aliases = common.build_tool_specs(raw_tools)
    thinking = {'type': 'adaptive'} if effort else None
    prefix_hashes = common.compute_prefix_hashes(messages)
    trailing_tool_outputs, trailing_user_blocks = common.extract_trailing_tool_outputs(messages)
    session_key = common.derive_session_key(body, headers, system_prompt, messages)
    est_in = common.estimate_request_tokens(system_prompt, messages, tools)

    return {
        'protocol': 'openai_responses',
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


def _build_output_items(parsed_req, result):
    items = []
    thinking = result.get('thinking') or ''
    if thinking:
        items.append({
            'id': new_id('rs'),
            'type': 'reasoning',
            'status': 'completed',
            'summary': [{'type': 'summary_text', 'text': thinking}],
        })
    text = result.get('text') or ''
    if text:
        items.append({
            'id': new_id('msg'),
            'type': 'message',
            'status': 'completed',
            'role': 'assistant',
            'content': [{'type': 'output_text', 'text': text, 'annotations': []}],
        })
    tool_kinds = (parsed_req.get('tool_maps') or {}).get('tool_kinds') or {}
    for call in result.get('tool_calls') or []:
        name = str(call.get('name') or '')
        cid = str(call.get('id') or call.get('call_id') or new_id('call'))
        kind = tool_kinds.get(name, 'function')
        inp = call.get('input') if isinstance(call.get('input'), dict) else {}
        args = call.get('arguments') or json.dumps(inp, ensure_ascii=False)
        if kind == 'custom':
            items.append({
                'id': new_id('fc'),
                'type': 'custom_tool_call',
                'status': 'completed',
                'call_id': cid,
                'name': name,
                'input': str(inp.get('input')) if 'input' in inp else args,
            })
        else:
            item = {
                'id': new_id('fc'),
                'type': 'function_call',
                'status': 'completed',
                'call_id': cid,
                'name': name,
                'arguments': args,
            }
            if '.' in name:
                ns, short = name.rsplit('.', 1)
                item['namespace'] = ns
                item['name'] = short
            items.append(item)
    return items


def _usage_obj(parsed_req, result):
    c = token_counts(result.get('usage'), fallback_in=parsed_req.get('estimated_input_tokens', 0),
                     fallback_out=estimate_tokens(result.get('text') or ''))
    return {
        'input_tokens': c['input_tokens'],
        'input_tokens_details': {'cached_tokens': c['cache_read_input_tokens']},
        'output_tokens': c['output_tokens'],
        'output_tokens_details': {'reasoning_tokens': c['reasoning_tokens']},
        'total_tokens': c['total_tokens'],
    }


def format_json(parsed_req, result):
    rid = result.get('message_id') or new_id('resp')
    stop = result.get('stop_reason') or 'end_turn'
    status = 'incomplete' if stop == 'max_tokens' else 'completed'
    return {
        'id': rid,
        'object': 'response',
        'created_at': now(),
        'status': status,
        'model': result.get('model') or parsed_req['model'],
        'output': _build_output_items(parsed_req, result),
        'usage': _usage_obj(parsed_req, result),
        'incomplete_details': {'reason': 'max_output_tokens'} if status == 'incomplete' else None,
        'error': None,
    }


class StreamEmitter:
    def __init__(self, parsed_req):
        self.parsed_req = parsed_req
        self.resp_id = new_id('resp')
        self.created = now()
        self.seq = 0
        self.output_index = 0
        self.text_item_id = None
        self.text_output_idx = None
        self.text_parts = []
        self.rs_item_id = None
        self.rs_output_idx = None
        self.rs_parts = []
        self.final_items = []

    def _ev(self, etype, payload):
        body = dict(payload, type=etype, sequence_number=self.seq)
        self.seq += 1
        return sse(etype, body)

    def start_frames(self):
        base = {
            'id': self.resp_id,
            'object': 'response',
            'created_at': self.created,
            'status': 'in_progress',
            'model': self.parsed_req['model'],
            'output': [],
        }
        return [
            self._ev('response.created', {'response': dict(base)}),
            self._ev('response.in_progress', {'response': dict(base)}),
        ]

    def _close_reasoning(self):
        if self.rs_item_id is None:
            return []
        full = ''.join(self.rs_parts)
        item = {
            'id': self.rs_item_id,
            'type': 'reasoning',
            'status': 'completed',
            'summary': [{'type': 'summary_text', 'text': full}],
        }
        self.final_items.append(item)
        frames = [
            self._ev('response.reasoning_summary_text.done', {
                'item_id': self.rs_item_id, 'output_index': self.rs_output_idx, 'summary_index': 0, 'text': full,
            }),
            self._ev('response.output_item.done', {'output_index': self.rs_output_idx, 'item': item}),
        ]
        self.rs_item_id = None
        self.rs_output_idx = None
        return frames

    def _close_text(self):
        if self.text_item_id is None:
            return []
        full = ''.join(self.text_parts)
        item = {
            'id': self.text_item_id,
            'type': 'message',
            'status': 'completed',
            'role': 'assistant',
            'content': [{'type': 'output_text', 'text': full, 'annotations': []}],
        }
        self.final_items.append(item)
        frames = [
            self._ev('response.output_text.done', {
                'item_id': self.text_item_id, 'output_index': self.text_output_idx, 'content_index': 0, 'text': full,
            }),
            self._ev('response.content_part.done', {
                'item_id': self.text_item_id, 'output_index': self.text_output_idx, 'content_index': 0,
                'part': {'type': 'output_text', 'text': full, 'annotations': []},
            }),
            self._ev('response.output_item.done', {'output_index': self.text_output_idx, 'item': item}),
        ]
        self.text_item_id = None
        self.text_output_idx = None
        return frames

    def on_event(self, event):
        kind = event.get('type')
        frames = []
        if kind == 'thinking_delta':
            delta = event.get('delta') or ''
            if not delta:
                return []
            if self.rs_item_id is None:
                self.rs_item_id = new_id('rs')
                self.rs_output_idx = self.output_index
                self.output_index += 1
                frames.append(self._ev('response.output_item.added', {
                    'output_index': self.rs_output_idx,
                    'item': {'id': self.rs_item_id, 'type': 'reasoning', 'status': 'in_progress', 'summary': []},
                }))
            self.rs_parts.append(delta)
            frames.append(self._ev('response.reasoning_summary_text.delta', {
                'item_id': self.rs_item_id, 'output_index': self.rs_output_idx, 'summary_index': 0, 'delta': delta,
            }))
        elif kind == 'text_delta':
            delta = event.get('delta') or ''
            if not delta:
                return []
            frames.extend(self._close_reasoning())
            if self.text_item_id is None:
                self.text_item_id = new_id('msg')
                self.text_output_idx = self.output_index
                self.output_index += 1
                frames.append(self._ev('response.output_item.added', {
                    'output_index': self.text_output_idx,
                    'item': {'id': self.text_item_id, 'type': 'message', 'status': 'in_progress',
                             'role': 'assistant', 'content': []},
                }))
                frames.append(self._ev('response.content_part.added', {
                    'item_id': self.text_item_id, 'output_index': self.text_output_idx, 'content_index': 0,
                    'part': {'type': 'output_text', 'text': '', 'annotations': []},
                }))
            self.text_parts.append(delta)
            frames.append(self._ev('response.output_text.delta', {
                'item_id': self.text_item_id, 'output_index': self.text_output_idx, 'content_index': 0, 'delta': delta,
            }))
        elif kind == 'tool_call':
            frames.extend(self._close_reasoning())
            frames.extend(self._close_text())
            call = event.get('call') or {}
            tool_kinds = (self.parsed_req.get('tool_maps') or {}).get('tool_kinds') or {}
            name = str(call.get('name') or '')
            cid = str(call.get('id') or call.get('call_id') or new_id('call'))
            tkind = tool_kinds.get(name, 'function')
            inp = call.get('input') if isinstance(call.get('input'), dict) else {}
            args = call.get('arguments') or json.dumps(inp, ensure_ascii=False)
            idx = self.output_index
            self.output_index += 1
            fid = new_id('fc')
            if tkind == 'custom':
                raw_in = str(inp.get('input')) if 'input' in inp else args
                item = {'id': fid, 'type': 'custom_tool_call', 'status': 'completed',
                        'call_id': cid, 'name': name, 'input': raw_in}
                frames.append(self._ev('response.output_item.added', {
                    'output_index': idx,
                    'item': dict(item, status='in_progress', input=''),
                }))
                frames.append(self._ev('response.custom_tool_call_input.delta', {
                    'item_id': fid, 'output_index': idx, 'delta': raw_in,
                }))
                frames.append(self._ev('response.custom_tool_call_input.done', {
                    'item_id': fid, 'output_index': idx, 'input': raw_in,
                }))
                frames.append(self._ev('response.output_item.done', {'output_index': idx, 'item': item}))
                self.final_items.append(item)
            else:
                item = {'id': fid, 'type': 'function_call', 'status': 'completed',
                        'call_id': cid, 'name': name, 'arguments': args}
                if '.' in name:
                    ns, short = name.rsplit('.', 1)
                    item['namespace'] = ns
                    item['name'] = short
                frames.append(self._ev('response.output_item.added', {
                    'output_index': idx,
                    'item': dict(item, status='in_progress', arguments=''),
                }))
                frames.append(self._ev('response.function_call_arguments.delta', {
                    'item_id': fid, 'output_index': idx, 'delta': args,
                }))
                frames.append(self._ev('response.function_call_arguments.done', {
                    'item_id': fid, 'output_index': idx, 'arguments': args,
                }))
                frames.append(self._ev('response.output_item.done', {'output_index': idx, 'item': item}))
                self.final_items.append(item)
        return frames

    def finish(self, result):
        frames = []
        frames.extend(self._close_reasoning())
        frames.extend(self._close_text())
        stop = result.get('stop_reason') or 'end_turn'
        status = 'incomplete' if stop == 'max_tokens' else 'completed'
        resp = {
            'id': self.resp_id,
            'object': 'response',
            'created_at': self.created,
            'status': status,
            'model': result.get('model') or self.parsed_req['model'],
            'output': self.final_items,
            'usage': _usage_obj(self.parsed_req, result),
            'incomplete_details': {'reason': 'max_output_tokens'} if status == 'incomplete' else None,
            'error': None,
        }
        frames.append(self._ev('response.completed' if status == 'completed' else 'response.incomplete', {'response': resp}))
        return frames
