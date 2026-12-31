"""Shared canonical request normalization, tool-name mapping, and prefix hashing across all protocols."""
import hashlib
import json
import re

from ..api import estimate_tokens
from ..claude_rpc import MCP_TOOL_PREFIX

VALID_WIRE_RE = re.compile(r'^[a-zA-Z0-9_-]+$')
MAX_WIRE_NAME_LEN = 64 - len(MCP_TOOL_PREFIX)  # keep `mcp__t__<wire_name>` <= 64 chars
EFFORT_SUFFIXES = ('low', 'medium', 'high', 'xhigh', 'max')


def split_model_and_effort(raw_model, explicit_effort=None):
    """Parse optional effort suffix like `claude-opus-5-5-high` into `(model, effort)`."""
    model = str(raw_model or 'claude-sonnet-5-5').strip()
    effort = str(explicit_effort).strip().lower() if explicit_effort else None
    if not effort:
        for suf in EFFORT_SUFFIXES:
            tag = '-' + suf
            if model.endswith(tag) and len(model) > len(tag) + 3:
                cand = model[:-len(tag)]
                if cand.startswith('claude-'):
                    model = cand
                    effort = suf
                    break
    if effort not in EFFORT_SUFFIXES:
        effort = None
    return model, effort


def _safe_wire_name(orig_name, used):
    raw = str(orig_name or '').strip()
    base = re.sub(r'[^a-zA-Z0-9_-]+', '_', raw).strip('_') or 'tool'
    if base.lower().startswith('mcp__'):
        base = 'fn_' + base
    if len(base) <= MAX_WIRE_NAME_LEN and VALID_WIRE_RE.match(base) and base not in used:
        used.add(base)
        return base
    digest = hashlib.blake2b(raw.encode('utf-8'), digest_size=4).hexdigest()
    keep = max(4, MAX_WIRE_NAME_LEN - len(digest) - 1)
    cand = base[:keep] + '_' + digest
    idx = 2
    while cand in used:
        tail = '_%s_%d' % (digest, idx)
        cand = base[:max(4, MAX_WIRE_NAME_LEN - len(tail))] + tail
        idx += 1
    used.add(cand)
    return cand


def build_tool_specs(raw_tools):
    """Convert canonical tool defs `[{orig_name, orig_ns, description, input_schema, tool_kind}]`
    into MCP wire specs + lossless bidirectional maps + `toolAliases`."""
    used = set()
    specs = []
    wire_to_orig = {}
    orig_to_wire = {}
    tool_aliases = {}
    tool_kinds = {}

    for t in raw_tools or []:
        orig_name = str(t.get('orig_name') or '').strip()
        if not orig_name:
            continue
        orig_ns = str(t.get('orig_ns') or '').strip()
        full = ('%s.%s' % (orig_ns, orig_name)) if orig_ns else orig_name
        if full in orig_to_wire:
            continue
        wire = _safe_wire_name(full, used)
        schema = t.get('input_schema')
        if not isinstance(schema, dict):
            schema = {'type': 'object', 'properties': {}}
        elif 'type' not in schema:
            schema = dict(schema, type='object')
        specs.append({
            'wire_name': wire,
            'name': wire,
            'orig_name': full,
            'raw_name': orig_name,
            'orig_ns': orig_ns,
            'description': str(t.get('description') or ''),
            'input_schema': schema,
            'tool_kind': str(t.get('tool_kind') or 'function'),
        })
        wire_to_orig[wire] = full
        wire_to_orig[MCP_TOOL_PREFIX + wire] = full
        orig_to_wire[full] = wire
        tool_kinds[full] = str(t.get('tool_kind') or 'function')
        # Single-hop alias so if model emits bare `orig_name` (e.g. from system prompt mention),
        # Claude Code routes it straight to our in-band MCP tool!
        if full != MCP_TOOL_PREFIX + wire:
            tool_aliases[full] = MCP_TOOL_PREFIX + wire
        if orig_name != full and orig_name not in tool_aliases:
            tool_aliases[orig_name] = MCP_TOOL_PREFIX + wire

    return specs, {
        'wire_to_orig': wire_to_orig,
        'orig_to_wire': orig_to_wire,
        'tool_kinds': tool_kinds,
    }, tool_aliases


def hash_obj(obj):
    raw = json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(',', ':')).encode('utf-8')
    return hashlib.sha256(raw).hexdigest()[:24]


def extend_prefix_hash(prev_hash, message):
    """Deterministic rolling hash over canonical conversation turns for Tier 1 / Tier 2 cache matching."""
    norm_blocks = []
    content = message.get('content')
    if isinstance(content, str):
        norm_blocks.append({'t': 'text', 'v': content})
    elif isinstance(content, list):
        for blk in content:
            if not isinstance(blk, dict):
                continue
            btype = blk.get('type')
            if btype == 'thinking':
                continue
            if btype == 'text':
                norm_blocks.append({'t': 'text', 'v': str(blk.get('text') or '')})
            elif btype == 'tool_use':
                norm_blocks.append({
                    't': 'tool_use',
                    'id': str(blk.get('id') or ''),
                    'n': str(blk.get('name') or ''),
                    'i': blk.get('input') if isinstance(blk.get('input'), dict) else {},
                })
            elif btype == 'tool_result':
                norm_blocks.append({
                    't': 'tool_result',
                    'id': str(blk.get('tool_use_id') or ''),
                    'e': bool(blk.get('is_error', False)),
                    'c': blk.get('content'),
                })
            elif btype == 'image':
                src = blk.get('source') if isinstance(blk.get('source'), dict) else {}
                data = str(src.get('data') or '')
                norm_blocks.append({'t': 'image', 'h': hashlib.sha256(data.encode('utf-8')).hexdigest()[:16]})
    return hash_obj({'p': prev_hash, 'r': message.get('role'), 'b': norm_blocks})


def compute_prefix_hashes(messages):
    out = []
    cur = ''
    for msg in messages or []:
        cur = extend_prefix_hash(cur, msg)
        out.append(cur)
    return out


def extract_trailing_tool_outputs(messages):
    """Extract trailing `tool_result` blocks + any accompanying user blocks from the final user message."""
    if not messages or messages[-1].get('role') != 'user':
        return [], []
    content = messages[-1].get('content')
    if not isinstance(content, list):
        return [], []
    tool_outputs = []
    extra_user = []
    for blk in content:
        if not isinstance(blk, dict):
            continue
        if blk.get('type') == 'tool_result':
            tool_outputs.append({
                'tool_use_id': str(blk.get('tool_use_id') or ''),
                'content': blk.get('content'),
                'is_error': bool(blk.get('is_error', False)),
            })
        else:
            extra_user.append(blk)
    return tool_outputs, extra_user


def derive_session_key(body, headers, system_prompt, messages):
    """Stable session affinity key from explicit client headers/metadata or first-turn fingerprint."""
    hdrs = {str(k).lower(): str(v).strip() for k, v in (headers or {}).items() if v is not None}
    for hkey in ('x-session-id', 'session_id', 'x-claude-session-id', 'x-codex-session-id'):
        if hdrs.get(hkey):
            return 'hdr:' + hdrs[hkey]
    for bkey in ('prompt_cache_key', 'conversation_id', 'session_id'):
        if isinstance(body, dict) and body.get(bkey):
            return 'body:' + str(body[bkey]).strip()
    meta = body.get('metadata') if isinstance(body, dict) and isinstance(body.get('metadata'), dict) else {}
    uid = meta.get('user_id')
    if isinstance(uid, str) and uid.strip():
        try:
            parsed_uid = json.loads(uid)
            if isinstance(parsed_uid, dict) and parsed_uid.get('session_id'):
                return 'meta:' + str(parsed_uid['session_id']).strip()
        except ValueError:
            pass
        if '_session_' in uid:
            return 'meta:' + uid.split('_session_', 1)[1].strip()
        return 'meta:' + uid.strip()[:64]
    first_msg = messages[0] if messages else {}
    return 'fp:' + hash_obj({'sys': system_prompt, 'first': first_msg})


def estimate_request_tokens(system_prompt, messages, tools):
    parts = []
    if system_prompt:
        parts.append(json.dumps(system_prompt, ensure_ascii=False))
    if tools:
        parts.append(json.dumps(tools, ensure_ascii=False))
    if messages:
        parts.append(json.dumps(messages, ensure_ascii=False))
    return estimate_tokens('\n'.join(parts))
