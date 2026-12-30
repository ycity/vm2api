#!/usr/bin/env python3
"""Pure unit tests for codex-gateway (proxy rules, protocols, rate-limit & catalog translation)."""
import calendar
import io
import json
import os
import shutil
import sys
import tarfile
import tempfile
from pathlib import Path

sys.path.insert(0, os.environ.get('CGW_SRC') or str(Path(__file__).resolve().parents[1] / 'src'))

from cgw import codex_rpc, egress, envd, envs, model_catalog, runtime, vmhost
from cgw.protocols import anthropic, openai_chat, openai_responses

passed = 0
failed = 0


def check(cond, name):
    global passed, failed
    if cond:
        print('PASS  %s' % name)
        passed += 1
    else:
        print('FAIL  %s' % name)
        failed += 1


# 1. Proxy parsing & fail-closed boundaries
for bad in ('', '   ', 'ftp://1.2.3.4:21', 'http://', 'socks5://host:99999'):
    try:
        egress.parse_proxy(bad)
        check(False, 'reject invalid proxy %r' % bad)
    except ValueError:
        check(True, 'reject invalid proxy %r' % bad)

try:
    egress.parse_proxy('direct://', allow_direct=False)
    check(False, 'reject direct:// when allow_direct=False')
except ValueError:
    check(True, 'reject direct:// when allow_direct=False')

check(egress.parse_proxy('direct://', allow_direct=True)['scheme'] == 'direct', 'allow direct:// when allow_direct=True')
px = egress.parse_proxy('socks5h://user%40a:p%3Ass@203.0.113.10:1080')
check(px['scheme'] == 'socks5h' and px['user'] == 'user@a' and px['password'] == 'p:ss' and px['port'] == 1080,
      'parse socks5h proxy with URL-encoded credentials')

# 2. Target blocking (loopback, RFC1918, link-local, localhost)
for forbidden in ('127.0.0.1', '10.0.0.1', '192.168.1.5', '169.254.169.254', '::1', 'localhost', 'foo.localhost'):
    try:
        egress._check_target(forbidden, 443)
        check(False, 'block forbidden target %s' % forbidden)
    except ValueError:
        check(True, 'block forbidden target %s' % forbidden)

check(egress._check_target('chatgpt.com', 443) == ('chatgpt.com', 443), 'allow public hostname target')

# 3. OpenAI Responses parsing: tools (function, custom, local_shell, namespace, web_search) + history split
parsed = openai_responses.parse({
    'model': 'gpt-5.4',
    'instructions': 'Be concise.',
    'stream': True,
    'prompt_cache_key': 'sess_abc',
    'service_tier': 'priority',
    'reasoning': {'effort': 'high', 'summary': 'concise'},
    'tools': [
        {'type': 'function', 'name': 'get_weather', 'description': 'Weather', 'parameters': {'type': 'object'}},
        {'type': 'custom', 'name': 'apply_patch', 'description': 'Patch files', 'format': {'type': 'grammar', 'syntax': 'lark', 'definition': 'start: TEXT'}},
        {'type': 'local_shell'},
        {'type': 'web_search'},
    ],
    'input': [
        {'type': 'message', 'role': 'developer', 'content': 'Dev rule'},
        {'type': 'message', 'role': 'user', 'content': 'First question'},
        {'type': 'message', 'role': 'assistant', 'content': 'First answer'},
        {'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'Second question'}]},
    ],
})
check(parsed['model'] == 'gpt-5.4' and parsed['service_tier'] == 'fast' and parsed['effort'] == 'high', 'parse model/tier/effort')
check(parsed['web_search'] == 'live', 'web_search tool enables live web_search')
check(len(parsed['dynamic_tools']) == 3, 'convert function/custom/local_shell to dynamicTools')
check(parsed['tool_kinds']['apply_patch'] == 'custom' and parsed['tool_kinds']['local_shell'] == 'local_shell', 'track adapted tool kinds')
check(len(parsed['history_items']) == 2 and parsed['user_inputs'] == [{'type': 'text', 'text': 'Second question'}],
      'split prior history items from trailing user turn')

# 4. StreamEmitter produces valid OpenAI Responses SSE sequence (reasoning + text + function_call + custom_tool_call + completed)
em = openai_responses.StreamEmitter(parsed, response_id='resp_unit_1')
frames = []
frames.extend(em.on_event({'type': 'reasoning_summary_delta', 'delta': 'Step 1'}))
frames.extend(em.on_event({'type': 'text_delta', 'delta': 'Hello '}))
frames.extend(em.on_event({'type': 'text_delta', 'delta': 'world'}))
frames.extend(em.on_event({'type': 'tool_call', 'call': {'call_id': 'c1', 'name': 'apply_patch', 'arguments': '{"input":"*** Begin Patch"}'}}))
frames.extend(em.finish({'stop_reason': 'tool_use', 'usage': {'input_tokens': 50, 'cached_tokens': 40, 'output_tokens': 12, 'reasoning_tokens': 3, 'total_tokens': 62}}))
joined = b''.join(frames).decode('utf-8')
check('event: response.created' in joined and 'event: response.completed' in joined, 'SSE emits created & completed')
check('event: response.reasoning_summary_text.delta' in joined, 'SSE emits reasoning summary delta')
check('event: response.custom_tool_call_input.done' in joined and '*** Begin Patch' in joined, 'SSE maps custom tool back to custom_tool_call')
check('"cached_tokens":40' in joined and '"reasoning_tokens":3' in joined, 'SSE includes exact cached & reasoning usage')

# 5. Chat & Anthropic protocol adapters
chat_req = openai_chat.parse({'model': 'gpt-5.4', 'messages': [{'role': 'system', 'content': 'Hi'}, {'role': 'user', 'content': 'Ping'}]})
chat_out = openai_chat.format_json(chat_req, {'text': 'Pong', 'stop_reason': 'end_turn', 'usage': {'input_tokens': 10, 'output_tokens': 2, 'total_tokens': 12}})
check(chat_out['choices'][0]['message']['content'] == 'Pong' and chat_out['usage']['total_tokens'] == 12, 'openai_chat roundtrip')

anth_req = anthropic.parse({'model': 'gpt-5.4', 'system': 'Sys', 'messages': [{'role': 'user', 'content': 'Hello'}]})
anth_out = anthropic.format_json(anth_req, {'text': 'World', 'stop_reason': 'end_turn', 'usage': {'input_tokens': 100, 'cached_tokens': 80, 'output_tokens': 5, 'total_tokens': 105}})
check(anth_out['usage']['input_tokens'] == 20 and anth_out['usage']['cache_read_input_tokens'] == 80, 'anthropic disjoint input/cache_read tokens')

# 6. Rate limits -> /wham/usage & x-codex-* headers + model catalog translation
wham, hdrs, rc = vmhost.translate_rate_limits_to_wham({
    'accountId': 'acct_1',
    'ordinaryUsageAllowed': True,
    'rateLimits': {
        'planType': 'pro',
        'primary': {'usedPercent': 22, 'windowDurationMins': 300, 'resetsAt': 1900000000},
        'secondary': {'usedPercent': 40, 'windowDurationMins': 10080, 'resetsAt': 1900500000},
        'credits': {'hasCredits': True, 'unlimited': False, 'balance': '10.0'},
    },
    'rateLimitResetCredits': {'availableCount': 2, 'credits': [{'expiresAt': 1900900000, 'status': 'available'}]},
}, {'account': {'email': 'u@example.com', 'planType': 'pro'}})
check(wham['email'] == 'u@example.com' and wham['rate_limit']['primary_window']['used_percent'] == 22, 'rate limits -> wham usage')
check(hdrs.get('x-codex-primary-used-percent') == '22' and hdrs.get('x-codex-credits-has-credits') == 'true', 'rate limits -> x-codex headers')
check(rc['available_count'] == 2 and len(rc['credits']) == 1, 'rateLimitResetCredits translated')

cat = vmhost.translate_models_to_catalog({'data': [{'id': 'gpt-5.4', 'model': 'gpt-5.4', 'displayName': 'GPT-5.4', 'hidden': False,
                                                    'defaultReasoningEffort': 'medium',
                                                    'supportedReasoningEfforts': [{'reasoningEffort': 'high', 'description': 'H'}]}]})
check(cat['models'][0]['slug'] == 'gpt-5.4' and cat['models'][0]['supported_reasoning_levels'][0]['effort'] == 'high',
      'model/list -> vm2api catalog shape')

# 7. Turn error classification & runtime helper extraction (codex-code-mode-host)
err_mnf = envd._classify_turn_error({'message': "The 'gpt-5.4' model is not supported when using Codex with a ChatGPT account.", 'codexErrorInfo': 'modelNotFound'})
check(err_mnf['status'] == 400 and err_mnf['code'] == 'model_not_found', 'modelNotFound classifies as HTTP 400 model_not_found')
err_emb_400 = envd._classify_turn_error({
    'codexErrorInfo': 'other',
    'message': json.dumps({
        'type': 'error',
        'error': {
            'message': "Invalid Value: 'tools'. Function 'collaboration.followup_task' is reserved for use by this model.",
            'type': 'invalid_request_error',
            'param': 'tools',
            'code': None,
        },
        'status': 400,
    }),
})
check(err_emb_400['status'] == 400 and err_emb_400['code'] == 'invalid_request',
      'embedded OpenAI 400 invalid_request_error under other classifies as HTTP 400 instead of 502')
err_prefixed_400 = envd._classify_turn_error({
    'codexErrorInfo': 'other',
    'message': 'unexpected status 400 Bad Request: {"error":{"type":"invalid_request_error","code":"invalid_value","message":"bad param"}}',
})
check(err_prefixed_400['status'] == 400 and err_prefixed_400['code'] == 'invalid_value',
      'prefixed embedded invalid_request_error preserves error code and returns HTTP 400')
err_emb_503 = envd._classify_turn_error({
    'codexErrorInfo': 'other',
    'message': '{"type":"error","error":{"type":"server_error","message":"overloaded"},"status":503}',
})
check(err_emb_503['status'] == 503, 'embedded 503 error retains HTTP 503 status')
err_plain_other = envd._classify_turn_error({'codexErrorInfo': 'other', 'message': 'stream closed unexpectedly'})
check(err_plain_other['status'] == 502 and err_plain_other['code'] == 'other',
      'non-JSON other error still classifies as HTTP 502')
check(envd.DISABLED_BUILTIN_FEATURES.get('multi_agent') is False and envd.DISABLED_BUILTIN_FEATURES.get('plugins') is False,
      'multi_agent and plugins disabled in built-in features')

tmp_rt = Path(tempfile.mkdtemp(prefix='cgw-rt-test-'))
try:
    tgz = tmp_rt / 'fake.tgz'
    with tarfile.open(tgz, 'w:gz') as tf:
        for rel, payload in [
            ('package/vendor/x86_64-unknown-linux-musl/bin/codex', b'\x7fELFcodex-bin'),
            ('package/vendor/x86_64-unknown-linux-musl/bin/codex-code-mode-host', b'\x7fELFcm-host-bin'),
        ]:
            ti = tarfile.TarInfo(rel)
            ti.size = len(payload)
            tf.addfile(ti, io.BytesIO(payload))
    m_codex = runtime._extract_elf_binary(tgz, tmp_rt / 'codex', 'codex', required=True)
    m_cm = runtime._extract_elf_binary(tgz, tmp_rt / 'codex-code-mode-host', 'codex-code-mode-host', required=False)
    check(bool(m_codex) and (tmp_rt / 'codex').read_bytes() == b'\x7fELFcodex-bin', 'extract official codex ELF binary')
    check(bool(m_cm) and (tmp_rt / 'codex-code-mode-host').read_bytes() == b'\x7fELFcm-host-bin', 'extract sibling codex-code-mode-host ELF binary')
finally:
    shutil.rmtree(tmp_rt, ignore_errors=True)

# 8. Official clientInfo handshake identity & canonical item_hashes cache stability
ci = codex_rpc.default_client_info('0.177.3')
check(ci['name'] == 'codex_cli_rs' and ci['version'] == '0.177.3' and 'gateway' not in ci['name'],
      'default clientInfo uses official codex_cli_rs identity')
ci_ov = codex_rpc.default_client_info('override')
check(ci_ov['name'] == 'codex_cli_rs' and ci_ov['version'] == codex_rpc.DEFAULT_CLIENT_VERSION,
      'override runtime version falls back to official default version')

p_str = openai_responses.parse({
    'model': 'gpt-6.2-astra',
    'input': [
        {'role': 'user', 'content': 'Hello'},
        {'type': 'message', 'id': 'msg_1', 'status': 'completed', 'role': 'assistant',
         'content': [{'type': 'output_text', 'text': 'Hi', 'annotations': []}]},
        {'type': 'function_call', 'id': 'fc_1', 'status': 'completed', 'call_id': 'c1', 'name': 'f', 'arguments': '{"b":2, "a":1}'},
    ],
})
p_arr = openai_responses.parse({
    'model': 'gpt-6.2-astra',
    'input': [
        {'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'Hello'}]},
        {'role': 'assistant', 'content': 'Hi'},
        {'type': 'function_call', 'call_id': 'c1', 'name': 'f', 'arguments': '{"a":1,"b":2}'},
    ],
})
check(p_str['item_hashes'] == p_arr['item_hashes'],
      'canonical item_hashes match across content shapes, volatile ids/status, and JSON key order')

# 9. Layer-3 hardening: official baseInstructions preservation & timezone validation
b_ext, d_ext = envd.resolve_thread_instructions('You are a helpful travel assistant.', 'Be brief.', preserve_official=True)
check(b_ext is None and d_ext == 'You are a helpful travel assistant.\n\nBe brief.',
      'non-Codex system prompt routes to developerInstructions so official base_instructions stays intact')
codex_sys = 'You are Codex, an agent based on GPT-6. You and the user share a workspace.'
b_off, d_off = envd.resolve_thread_instructions(codex_sys, 'Project rule', preserve_official=True)
check(b_off == codex_sys and d_off == 'Project rule',
      'official Codex baseInstructions passes through without duplication')
check(envs.validate_timezone('America/Los_Angeles') == 'America/Los_Angeles', 'accept valid IANA timezone')
check(envs.validate_timezone('Asia/Taipei') == 'Asia/Taipei', 'accept Asia/Taipei timezone')
check(envs.validate_timezone('../etc/passwd') == '' and envs.validate_timezone('Not/A_Real_Zone') == '',
      'reject invalid or traversal timezone values')

# 10. Stable m0 session_key across dynamic system prompt timestamps & chat prompt_cache_key passthrough
p_ts1 = openai_responses.parse({
    'model': 'gpt-6.2-astra',
    'instructions': 'Time is 17:05',
    'input': [{'role': 'user', 'content': 'First question'}],
})
p_ts2 = openai_responses.parse({
    'model': 'gpt-6.2-astra',
    'instructions': 'Time is 17:06',
    'input': [
        {'role': 'user', 'content': 'First question'},
        {'role': 'assistant', 'content': 'First answer'},
        {'role': 'user', 'content': 'Second question'},
    ],
})
check(p_ts1['session_key'] == p_ts2['session_key'], 'm0 fallback session_key stays stable across dynamic system prompt changes')
chat_pk = openai_chat.parse({'model': 'gpt-6.2-astra', 'prompt_cache_key': 'chat-sess-1', 'messages': [{'role': 'user', 'content': 'Hi'}]})
check((chat_pk.get('session_key') or '').startswith('pk:'), 'openai_chat forwards prompt_cache_key to session_key')

# 11. Reserved/invalid dynamicTools namespaces & tool names normalization + lossless round-trip
long_ns = 'very_long_namespace_' + ('x' * 60)
ns_req = openai_responses.parse({
    'model': 'gpt-6.3-astra',
    'tools': [
        # Reserved `functions` namespace must flatten to top-level tools
        {
            'type': 'namespace',
            'name': 'functions',
            'description': 'Default functions',
            'tools': [
                {'type': 'function', 'name': 'exec_command', 'description': 'Run cmd', 'parameters': {'type': 'object'}},
                {'type': 'function', 'name': 'mcp__github__get_issue', 'description': 'GH issue', 'parameters': {'type': 'object'}},
            ],
        },
        # Reserved `web` namespace + description > 1024 chars must be aliased & truncated
        {
            'type': 'namespace',
            'name': 'web',
            'description': 'W' * 1500,
            'tools': [
                {'type': 'function', 'name': 'run', 'description': 'Search web', 'parameters': {'type': 'object'}},
            ],
        },
        # Reserved `mcp__` prefix namespace + reserved tool name inside namespace
        {
            'type': 'namespace',
            'name': 'mcp__jira',
            'description': 'Jira',
            'tools': [
                {'type': 'function', 'name': 'mcp__list_tickets', 'description': 'List', 'parameters': {'type': 'object'}},
            ],
        },
        # Invalid chars in namespace + >64-char namespace + literal collision with `ns_web` + empty namespace
        {
            'type': 'namespace',
            'name': 'ns_web',
            'description': 'Literal ns_web',
            'tools': [
                {'type': 'function', 'name': 'ping', 'description': 'Ping', 'parameters': {'type': 'object'}},
            ],
        },
        {
            'type': 'namespace',
            'name': 'mcp:colon',
            'description': 'Colon ns',
            'tools': [
                {'type': 'function', 'name': 'a.b', 'description': 'Dot fn', 'parameters': {'type': 'object'}},
            ],
        },
        {
            'type': 'namespace',
            'name': long_ns,
            'description': 'Long ns',
            'tools': [
                {'type': 'function', 'name': 'go', 'description': 'Go', 'parameters': {'type': 'object'}},
            ],
        },
        {'type': 'namespace', 'name': 'empty_ns', 'description': 'Empty', 'tools': []},
        # Normal valid namespace stays untouched
        {
            'type': 'namespace',
            'name': 'calendar',
            'description': 'Cal',
            'tools': [
                {'type': 'function', 'name': 'list_events', 'description': 'Events', 'parameters': {'type': 'object'}},
            ],
        },
    ],
    'input': [
        # Duplicate namespace (`web`) and duplicate top-level tool (`exec_command`) via additional_tools
        {
            'type': 'additional_tools',
            'tools': [
                {'type': 'function', 'name': 'exec_command', 'description': 'Run cmd v2', 'parameters': {'type': 'object'}},
                {
                    'type': 'namespace',
                    'name': 'web',
                    'description': 'Ignored second desc',
                    'tools': [
                        {'type': 'function', 'name': 'run', 'description': 'Search web v2', 'parameters': {'type': 'object'}},
                        {'type': 'function', 'name': 'open_page', 'description': 'Open', 'parameters': {'type': 'object'}},
                    ],
                },
            ],
        },
        {'type': 'message', 'role': 'user', 'content': 'Search and inspect'},
        {'type': 'function_call', 'call_id': 'c_fn', 'name': 'exec_command', 'namespace': 'functions', 'arguments': '{}'},
        {'type': 'function_call_output', 'call_id': 'c_fn', 'output': 'ok'},
        {'type': 'function_call', 'call_id': 'c_web', 'name': 'run', 'namespace': 'web', 'arguments': '{"q":"hi"}'},
        {'type': 'function_call_output', 'call_id': 'c_web', 'output': 'res'},
        {'type': 'function_call', 'call_id': 'c_mcp', 'name': 'mcp__github__get_issue', 'arguments': '{}'},
        {'type': 'function_call_output', 'call_id': 'c_mcp', 'output': 'issue'},
        {'type': 'message', 'role': 'user', 'content': 'Next step'},
    ],
})
dtools = ns_req['dynamic_tools']
top_fns = {t['name']: t for t in dtools if t.get('type') == 'function'}
ns_blocks = {t['name']: t for t in dtools if t.get('type') == 'namespace'}
check('exec_command' in top_fns and top_fns['exec_command']['description'] == 'Run cmd v2',
      'functions namespace flattens to top-level and deduplicates in-place')
check('fn_mcp__github__get_issue' in top_fns and 'mcp__github__get_issue' not in top_fns,
      'reserved mcp__ top-level function name is aliased')
check('functions' not in ns_blocks and 'web' not in ns_blocks and 'empty_ns' not in ns_blocks,
      'reserved functions/web and empty namespaces are not sent literally')
web_wire_ns = ns_req['tool_maps']['ns_to_wire']['web']
check(web_wire_ns != 'ns_web' and 'ns_web' in ns_blocks and web_wire_ns in ns_blocks,
      'aliased web namespace avoids colliding with literal client namespace ns_web')
check(len(ns_blocks[web_wire_ns]['description']) == 1024,
      'namespace description is truncated to 1024 characters')
check([t['name'] for t in ns_blocks[web_wire_ns]['tools']] == ['run', 'open_page']
      and ns_blocks[web_wire_ns]['tools'][0]['description'] == 'Search web v2',
      'duplicate namespace across tools + additional_tools merges and deduplicates sub-tools')
check('calendar' in ns_blocks, 'non-reserved valid namespace keeps exact name')
long_wire_ns = ns_req['tool_maps']['ns_to_wire'][long_ns]
check(len(long_wire_ns) <= 64 and long_wire_ns in ns_blocks, 'overlong namespace is aliased within 64 chars')
jira_wire_ns = ns_req['tool_maps']['ns_to_wire']['mcp__jira']
check(jira_wire_ns.startswith('ns_') and ns_blocks[jira_wire_ns]['tools'][0]['name'] == 'fn_mcp__list_tickets',
      'mcp__ namespace and nested mcp__ function name are both aliased')
colon_wire_ns = ns_req['tool_maps']['ns_to_wire']['mcp:colon']
check(openai_responses.VALID_TOOL_IDENT_RE.match(colon_wire_ns)
      and openai_responses.VALID_TOOL_IDENT_RE.match(ns_blocks[colon_wire_ns]['tools'][0]['name']),
      'invalid namespace and tool name characters are sanitized to valid identifiers')

# History replay translates original namespaces/names to wire names and drops `functions`
hist_calls = {h['call_id']: h for h in ns_req['history_items'] if h.get('type') == 'function_call'}
check(hist_calls['c_fn']['name'] == 'exec_command' and 'namespace' not in hist_calls['c_fn'],
      'history_items strips functions namespace on function_call')
check(hist_calls['c_web']['name'] == 'run' and hist_calls['c_web'].get('namespace') == web_wire_ns,
      'history_items rewrites reserved namespace to wire alias')
check(hist_calls['c_mcp']['name'] == 'fn_mcp__github__get_issue' and 'namespace' not in hist_calls['c_mcp'],
      'history_items rewrites reserved mcp__ tool name to wire alias')

# Outbound JSON & SSE restore exact original namespaces & names losslessly
json_resp = openai_responses.format_json(ns_req, {
    'stop_reason': 'tool_use',
    'tool_calls': [
        {'call_id': 'o1', 'name': 'exec_command', 'namespace': None, 'arguments': '{"cmd":"ls"}'},
        {'call_id': 'o2', 'name': 'run', 'namespace': web_wire_ns, 'arguments': '{"q":"news"}'},
        {'call_id': 'o3', 'name': 'fn_mcp__github__get_issue', 'namespace': None, 'arguments': '{}'},
        {'call_id': 'o4', 'name': 'fn_mcp__list_tickets', 'namespace': jira_wire_ns, 'arguments': '{}'},
        {'call_id': 'o5', 'name': 'go', 'namespace': long_wire_ns, 'arguments': '{}'},
    ],
})
outs = {o['call_id']: o for o in json_resp['output']}
check(outs['o1']['name'] == 'exec_command' and 'namespace' not in outs['o1'], 'format_json keeps flattened function top-level')
check(outs['o2']['name'] == 'run' and outs['o2'].get('namespace') == 'web', 'format_json restores aliased web namespace')
check(outs['o3']['name'] == 'mcp__github__get_issue' and 'namespace' not in outs['o3'], 'format_json restores aliased mcp__ top-level name')
check(outs['o4']['name'] == 'mcp__list_tickets' and outs['o4'].get('namespace') == 'mcp__jira', 'format_json restores aliased namespace + nested tool name')
check(outs['o5']['name'] == 'go' and outs['o5'].get('namespace') == long_ns, 'format_json restores >64-char namespace')

em_ns = openai_responses.StreamEmitter(ns_req, response_id='resp_ns_1')
sse_ns = b''.join(
    em_ns.on_event({'type': 'tool_call', 'call': {'call_id': 's1', 'name': 'run', 'namespace': web_wire_ns, 'arguments': '{"q":"a"}'}})
    + em_ns.on_event({'type': 'tool_call', 'call': {'call_id': 's2', 'name': 'fn_mcp__github__get_issue', 'namespace': None, 'arguments': '{}'}})
    + em_ns.finish({'stop_reason': 'tool_use'})
).decode('utf-8')
check('"namespace":"web"' in sse_ns and '"name":"run"' in sse_ns and '"name":"mcp__github__get_issue"' in sse_ns,
      'StreamEmitter restores aliased namespace and tool names in Responses SSE')

# Chat & Anthropic tool-name restoration for aliased mcp__ functions
chat_mcp = openai_chat.parse({
    'model': 'gpt-6.3-astra',
    'tools': [{'type': 'function', 'function': {'name': 'mcp__fs__read', 'description': 'Read', 'parameters': {'type': 'object'}}}],
    'messages': [{'role': 'user', 'content': 'Read file'}],
})
check(chat_mcp['dynamic_tools'][0]['name'] == 'fn_mcp__fs__read', 'openai_chat aliases reserved mcp__ tool name')
chat_mcp_out = openai_chat.format_json(chat_mcp, {
    'stop_reason': 'tool_use',
    'tool_calls': [{'call_id': 'cm1', 'name': 'fn_mcp__fs__read', 'arguments': '{"p":"a"}'}],
})
check(chat_mcp_out['choices'][0]['message']['tool_calls'][0]['function']['name'] == 'mcp__fs__read',
      'openai_chat format_json restores aliased mcp__ tool name')
chat_mcp_sse = b''.join(
    openai_chat.StreamEmitter(chat_mcp).on_event({'type': 'tool_call', 'call': {'call_id': 'cm2', 'name': 'fn_mcp__fs__read', 'arguments': '{}'}})
).decode('utf-8')
check('"name":"mcp__fs__read"' in chat_mcp_sse, 'openai_chat StreamEmitter restores aliased mcp__ tool name')

anth_mcp = anthropic.parse({
    'model': 'gpt-6.3-astra',
    'tools': [{'name': 'mcp__db__query', 'description': 'Query', 'input_schema': {'type': 'object'}}],
    'messages': [{'role': 'user', 'content': 'Query'}],
})
anth_mcp_out = anthropic.format_json(anth_mcp, {
    'stop_reason': 'tool_use',
    'tool_calls': [{'call_id': 'am1', 'name': 'fn_mcp__db__query', 'arguments': '{}'}],
})
check(anth_mcp_out['content'][0]['name'] == 'mcp__db__query', 'anthropic format_json restores aliased mcp__ tool name')
anth_mcp_sse = b''.join(
    anthropic.StreamEmitter(anth_mcp).on_event({'type': 'tool_call', 'call': {'call_id': 'am2', 'name': 'fn_mcp__db__query', 'arguments': '{}'}})
).decode('utf-8')
check('"name":"mcp__db__query"' in anth_mcp_sse, 'anthropic StreamEmitter restores aliased mcp__ tool name')

# 12. Managed requirements pin the official CLI's built-in exec off; every env unit binds them read-only
check('[features]' in envs.MANAGED_REQUIREMENTS and 'unified_exec = false' in envs.MANAGED_REQUIREMENTS
      and envd.managed_requirements_pinned(envs.MANAGED_REQUIREMENTS),
      'managed requirements content pins unified_exec=false under [features]')
check(not envd.managed_requirements_pinned('[features]\nunified_exec = true\n')
      and not envd.managed_requirements_pinned('unified_exec = false\n')
      and not envd.managed_requirements_pinned('[web_search]\nunified_exec = false\n')
      and not envd.managed_requirements_pinned('[features]\nshell_tool = false\n')
      and not envd.managed_requirements_pinned(''),
      'managed pin parser rejects true, a missing pin and a pin in the wrong table')
check(envd.DISABLED_BUILTIN_FEATURES.get('unified_exec') is False,
      'per-thread config keeps features.unified_exec=false consistent with the managed pin')
try:
    envd._require_managed_requirements('/nonexistent/cgw-requirements.toml')
    check(False, 'envd refuses to run without managed requirements')
except SystemExit as err:
    check('refusing to run' in str(err), 'envd refuses to run without managed requirements')
try:
    bad_pin = tempfile.NamedTemporaryFile('w', suffix='.toml', delete=False)
    bad_pin.write('[features]\nunified_exec = true\n')
    bad_pin.close()
    envd._require_managed_requirements(bad_pin.name)
    check(False, 'envd refuses to run when the managed pin is missing')
except SystemExit as err:
    check('refusing to run' in str(err), 'envd refuses to run when the managed pin is missing')
finally:
    os.unlink(bad_pin.name)

with tempfile.TemporaryDirectory() as tmp:
    tmp_path = Path(tmp)
    req = tmp_path / 'etc-gw' / 'requirements.toml'
    envs._ensure_managed_requirements(req)
    written = req.read_text(encoding='utf-8')
    envs._ensure_managed_requirements(req)
    check(written == envs.MANAGED_REQUIREMENTS and req.read_text(encoding='utf-8') == written
          and (req.stat().st_mode & 0o777) == 0o644,
          '_ensure_managed_requirements writes the pinned file once with mode 0644')

    systemd_dir = tmp_path / 'systemd'
    systemd_dir.mkdir()
    tmpfiles_dir = tmp_path / 'tmpfiles.d'
    tmpfiles_dir.mkdir()
    saved = (envs.SYSTEMD, envs.TMPFILES, envs.MANAGED_REQUIREMENTS_PATH, envs.load_registry)
    try:
        envs.SYSTEMD = systemd_dir
        envs.TMPFILES = tmpfiles_dir
        envs.MANAGED_REQUIREMENTS_PATH = req
        envs.load_registry = lambda: {'envs': {'demo': {'max_workers': 4, 'memory_max': '3G', 'cpu_quota': '150%',
                                                         'timezone': 'Asia/Tokyo', 'enabled': True}}}
        unit_text = envs._env_unit_text('demo', 4, '3G', '150%', 'Asia/Tokyo', managed=req)
        bind_line = next(line for line in unit_text.splitlines() if line.startswith('BindReadOnlyPaths='))
        check(('%s:%s' % (req, envs.MANAGED_REQUIREMENTS_TARGET)) in bind_line
              and bind_line.endswith(':%s' % envs.MANAGED_REQUIREMENTS_TARGET)
              and '/identity/hostname:/etc/hostname' in bind_line and '/identity/machine-id:/etc/machine-id' in bind_line,
              'env unit binds managed requirements read-only next to hostname and machine-id')
        check(all(k in unit_text for k in ('PrivateNetwork=yes', 'ProtectHome=tmpfs', 'ProtectSystem=strict',
                                            'Environment=TZ=Asia/Tokyo', 'Environment=CGW_MAX_WORKERS=4',
                                            'MemoryMax=3G', 'CPUQuota=150%', 'systemd-tmpfiles-setup.service')),
              'env unit keeps network, filesystem, timezone, tmpfiles ordering and resource limits')
        check(envs._units_stale('demo'), 'units count as stale while missing from disk')
        (systemd_dir / envs.env_unit('demo')).write_text('[Unit]\nold template\n', encoding='utf-8')
        (systemd_dir / envs.egress_unit('demo')).write_text(envs._egress_unit_text('demo'), encoding='utf-8')
        check(envs._units_stale('demo'), 'units count as stale when the on-disk env unit predates the managed bind')
        envs._write_env_units('demo', 4, '3G', '150%', 'Asia/Tokyo')
        check(not envs._units_stale('demo')
              and (systemd_dir / envs.env_unit('demo')).read_text(encoding='utf-8') == unit_text
              and (tmpfiles_dir / 'codex-gateway.conf').is_file()
              and '0771 cgw-demo cgw-demo' in (tmpfiles_dir / 'codex-gateway-env-demo.conf').read_text(encoding='utf-8'),
              'units and tmpfiles.d entries are current after writing them from the current template')
    finally:
        envs.SYSTEMD, envs.TMPFILES, envs.MANAGED_REQUIREMENTS_PATH, envs.load_registry = saved

# 13. Gateway model catalog: the official CLI's own tool surface is removed, client tools are called directly
backend_catalog = {'fetched_at': '2026-12-20T05:08:56.968610304Z', 'etag': 'x', 'models': [
    {'slug': 'gpt-x', 'tool_mode': 'code_mode_only', 'multi_agent_version': 'v2', 'apply_patch_tool_type': 'freeform',
     'experimental_supported_tools': ['clock', 'request_user_input_async'], 'shell_type': 'unified_exec',
     'context_window': 400000},
    {'slug': 'gpt-y', 'tool_mode': 'code_mode_only', 'context_window': 200000},
]}
derived = model_catalog.derive(backend_catalog)
check([m['slug'] for m in derived['models']] == ['gpt-x', 'gpt-y'] and model_catalog.tool_surface_left(derived) == []
      and derived['models'][0]['context_window'] == 400000 and derived['models'][0]['shell_type'] == 'unified_exec'
      and derived['models'][0]['experimental_supported_tools'] == [] and 'tool_mode' not in derived['models'][1],
      'derive removes the catalog fields that enable official CLI tools and keeps model capabilities')
check(backend_catalog['models'][0]['tool_mode'] == 'code_mode_only'
      and backend_catalog['models'][0]['experimental_supported_tools'] == ['clock', 'request_user_input_async'],
      'derive leaves the cached backend catalog untouched')
check(model_catalog.derive(None) is None and model_catalog.derive({'models': []}) is None
      and model_catalog.derive({'models': [{'display_name': 'no slug'}]}) is None
      and model_catalog.derive(['nope']) is None,
      'derive yields nothing without usable models')
check(sorted(model_catalog.tool_surface_left(backend_catalog)) == [
      ('gpt-x', 'apply_patch_tool_type'), ('gpt-x', 'experimental_supported_tools'), ('gpt-x', 'multi_agent_version'),
      ('gpt-x', 'tool_mode'), ('gpt-y', 'tool_mode')] and model_catalog.tool_surface_left('nope') == [],
      'tool_surface_left reports every field that still enables official tools')
stamp = calendar.timegm((2026, 12, 20, 5, 8, 56))
check(model_catalog.fetched_at(backend_catalog) == stamp and model_catalog.fetched_at({'fetched_at': '2026-12-20T05:08:56Z'}) == stamp
      and model_catalog.fetched_at({}) is None and model_catalog.fetched_at(None) is None
      and model_catalog.fetched_at({'fetched_at': '2026-12-20 05:08:56'}) is None,
      'fetched_at parses the cache stamp with and without fractional seconds')
check(model_catalog.override_args('/home/dev/.codex') == ['-c', 'model_catalog_json="/home/dev/.codex/gateway-model-catalog.json"'],
      'override_args selects the gateway catalog with a TOML string value')

with tempfile.TemporaryDirectory() as tmp:
    home = Path(tmp)
    path = model_catalog.catalog_path(home)
    check(model_catalog.sync(home) == {'models': 0, 'source': 'missing', 'fetched_at': None},
          'sync reports nothing to serve without a cache or a previous catalog')
    (home / 'models_cache.json').write_text(json.dumps(backend_catalog), encoding='utf-8')
    state = model_catalog.sync(home)
    written = path.read_text(encoding='utf-8')
    check(state == {'models': 2, 'source': 'refreshed', 'fetched_at': stamp} and json.loads(written) == derived
          and (path.stat().st_mode & 0o777) == 0o644,
          'sync derives the gateway catalog from a usable cache')
    check(model_catalog.sync(home)['source'] == 'current' and path.read_text(encoding='utf-8') == written,
          'sync leaves an unchanged catalog alone')
    (home / 'models_cache.json').unlink()
    check(model_catalog.sync(home) == {'models': 2, 'source': 'kept', 'fetched_at': None}
          and path.read_text(encoding='utf-8') == written,
          'sync keeps the previous catalog while the cache is unusable')
    path.write_text('not json', encoding='utf-8')
    check(model_catalog.sync(home)['source'] == 'missing', 'sync reports a corrupt leftover catalog as missing')

thread_cfg = envd._build_thread_config()
check(thread_cfg['tools'] == {'experimental_request_user_input': {'enabled': False}}
      and all(thread_cfg['features'][k] is False for k in ('unified_exec', 'shell_tool', 'multi_agent', 'multi_agent_v2',
                                                           'default_mode_request_user_input', 'send_message_to_user_async',
                                                           'current_time_reminder')),
      'thread config keeps every built-in tool off, including the request_user_input namesake of client tools')

# 14. Resource limit validation and idempotent envs.update() for max_workers / memory_max / cpu_quota
check(envs._validate_memory_max('6G') == '6G' and envs._validate_memory_max('512M') == '512M',
      '_validate_memory_max accepts valid systemd sizes')
check(envs._validate_cpu_quota('300%') == '300%', '_validate_cpu_quota accepts valid CPU percentages')
bad_mem = False
try:
    envs._validate_memory_max('6GB')
except ValueError:
    bad_mem = True
bad_cpu = False
try:
    envs._validate_cpu_quota('0%')
except ValueError:
    bad_cpu = True
check(bad_mem and bad_cpu, 'invalid memory_max and cpu_quota values are rejected')

with tempfile.TemporaryDirectory() as tmp:
    reg_state = {'envs': {'demo': {'name': 'demo', 'max_workers': 8, 'memory_max': '2G', 'cpu_quota': '200%',
                                   'timezone': 'Asia/Taipei', 'enabled': True}}}
    calls = []
    saved = (envs.need_root, envs.load_registry, envs.save_registry, envs._ensure_workspace_dir,
             envs._refresh_units, envs._run, envs._read_vm2api_slot_timezone)
    try:
        envs.need_root = lambda: None
        envs.load_registry = lambda: reg_state
        envs.save_registry = lambda r: calls.append(('save', dict(r['envs']['demo'])))
        envs._ensure_workspace_dir = lambda n: calls.append(('ws', n))
        envs._refresh_units = lambda n, e: calls.append(('refresh', n, e['max_workers'], e['memory_max'], e['cpu_quota']))
        envs._run = lambda *a, **kw: calls.append(('run', a))
        envs._read_vm2api_slot_timezone = lambda *a, **kw: ''
        updated = envs.update('demo', max_workers=20, memory_max='6G', cpu_quota='300%')
        check(updated['max_workers'] == 20 and updated['memory_max'] == '6G' and updated['cpu_quota'] == '300%'
              and ('refresh', 'demo', 20, '6G', '300%') in calls
              and any(c[0] == 'run' and c[1] == ('systemctl', 'restart', 'codex-env-demo.service') for c in calls),
              'envs.update refreshes units and restarts env when limits change')
        calls.clear()
        same = envs.update('demo', max_workers=20, memory_max='6G', cpu_quota='300%')
        check(same['max_workers'] == 20 and calls == [],
              'envs.update is a no-op without restart when limits already match')
        clamped = envs.update('demo', max_workers=999)
        check(clamped['max_workers'] == envs.MAX_WORKERS_LIMIT,
              'envs.update clamps max_workers to MAX_WORKERS_LIMIT (%d)' % envs.MAX_WORKERS_LIMIT)
    finally:
        (envs.need_root, envs.load_registry, envs.save_registry, envs._ensure_workspace_dir,
         envs._refresh_units, envs._run, envs._read_vm2api_slot_timezone) = saved

# 15. Codex Multi-Agent v2 agent_message, plaintext encrypted_content, sealed guards, and unsealed namespaced calls
v2_task = openai_responses.parse({
    'model': 'gpt-6.3-astra',
    'tools': [
        {
            'type': 'namespace',
            'name': 'collaboration',
            'description': 'Multi-agent collaboration tools',
            'tools': [
                {
                    'type': 'function',
                    'name': 'spawn_agent',
                    'description': 'Spawn subagent',
                    'parameters': {
                        'type': 'object',
                        'properties': {
                            'message': {'type': 'string', 'encrypted': True},
                            'encrypted': {'type': 'boolean'},
                        },
                    },
                },
                {
                    'type': 'function',
                    'name': 'followup_task',
                    'description': 'Send followup task to subagent',
                    'parameters': {
                        'type': 'object',
                        'properties': {
                            'target': {'type': 'string'},
                            'message': {'type': 'string', 'encrypted': True},
                        },
                    },
                },
            ],
        },
        {'type': 'function', 'name': 'exec_command', 'description': 'Exec', 'parameters': {'type': 'object'}},
    ],
    'input': [
        {
            'type': 'agent_message',
            'author': '/root',
            'recipient': '/root/worker',
            'content': [
                {'type': 'input_text', 'text': 'Message Type: NEW_TASK\nTask name: /root/worker\nSender: /root\nPayload:\n'},
                {'type': 'encrypted_content', 'encrypted_content': 'Compute 8 + 5 and reply with松塔=13'},
            ],
        },
    ],
})
check([p['text'] for p in v2_task['user_inputs']] == [
    'Message Type: NEW_TASK\nTask name: /root/worker\nSender: /root\nPayload:\n',
    'Compute 8 + 5 and reply with松塔=13',
] and v2_task['history_items'] == [],
      'trailing agent_message with plaintext encrypted_content maps to user_inputs instead of Continue.')
collab_wire_ns = v2_task['tool_maps']['ns_to_wire']['collaboration']
check(collab_wire_ns == 'ns_collaboration'
      and all(t.get('name') != 'collaboration' for t in v2_task['dynamic_tools'] if t.get('type') == 'namespace'),
      'reserved collaboration namespace is aliased to ns_collaboration on the wire')
collab_ns = [t for t in v2_task['dynamic_tools'] if t.get('type') == 'namespace' and t.get('name') == collab_wire_ns][0]
spawn_props = collab_ns['tools'][0]['inputSchema']['properties']
check('encrypted' not in spawn_props['message'] and spawn_props['encrypted'] == {'type': 'boolean'},
      'schema boolean encrypted flag is stripped while property named encrypted is preserved')

v2_resp = openai_responses.format_json(v2_task, {
    'stop_reason': 'tool_use',
    'tool_calls': [
        {'call_id': 'c_spawn', 'name': 'spawn_agent', 'namespace': collab_wire_ns, 'arguments': '{"message":"hi"}'},
        {'call_id': 'c_follow', 'name': 'followup_task', 'namespace': collab_wire_ns, 'arguments': '{"target":"/root/w","message":"next"}'},
        {'call_id': 'c_exec', 'name': 'exec_command', 'namespace': None, 'arguments': '{}'},
    ],
})
v2_outs = {o['call_id']: o for o in v2_resp['output']}
check(v2_outs['c_spawn'].get('namespace') == 'collaboration' and v2_outs['c_spawn'].get('encrypted_function_args') == []
      and v2_outs['c_follow'].get('namespace') == 'collaboration' and v2_outs['c_follow'].get('encrypted_function_args') == []
      and 'encrypted_function_args' not in v2_outs['c_exec'],
      'aliased collaboration calls restore namespace=collaboration with empty encrypted_function_args while top-level omits it')
v2_sse = b''.join(
    openai_responses.StreamEmitter(v2_task, response_id='resp_v2_1').on_event(
        {'type': 'tool_call', 'call': {'call_id': 'c_spawn', 'name': 'spawn_agent', 'namespace': collab_wire_ns, 'arguments': '{"message":"hi"}'}}
    )
).decode('utf-8')
check('"namespace":"collaboration"' in v2_sse and '"encrypted_function_args":[]' in v2_sse,
      'StreamEmitter restores namespace=collaboration and preserves empty encrypted_function_args')

v2_hist = openai_responses.parse({
    'model': 'gpt-6.3-astra',
    'tools': [
        {
            'type': 'namespace',
            'name': 'collaboration',
            'description': 'Multi-agent collaboration tools',
            'tools': [
                {'type': 'function', 'name': 'followup_task', 'description': 'Follow up', 'parameters': {'type': 'object'}},
            ],
        },
        {'type': 'function', 'name': 'exec_command', 'description': 'Exec', 'parameters': {'type': 'object'}},
    ],
    'input': [
        {
            'type': 'agent_message',
            'author': '/root',
            'recipient': '/root/w',
            'content': [{'type': 'input_text', 'text': 'Check status'}],
        },
        {'type': 'function_call', 'call_id': 'fc_col', 'name': 'followup_task', 'namespace': 'collaboration', 'arguments': '{}'},
        {'type': 'function_call_output', 'call_id': 'fc_col', 'output': 'sent'},
        {'type': 'function_call', 'call_id': 'fc1', 'name': 'exec_command', 'arguments': '{}'},
        {'type': 'function_call_output', 'call_id': 'fc1', 'output': 'done'},
    ],
})
check(len(v2_hist['history_items']) == 5
      and v2_hist['history_items'][0]['type'] == 'message'
      and v2_hist['history_items'][0]['role'] == 'user'
      and v2_hist['history_items'][0]['content'][0]['text'] == 'From /root to /root/w'
      and v2_hist['history_items'][0]['content'][1]['text'] == 'Check status'
      and v2_hist['history_items'][1].get('namespace') == 'ns_collaboration',
      'historical agent_message keeps From/To prefix and collaboration function_call rewrites to wire alias')

v2_sealed_msg = openai_responses.parse({
    'model': 'gpt-6.3-astra',
    'input': [
        {
            'type': 'agent_message',
            'author': '/root/peer',
            'recipient': '/root',
            'content': [
                {'type': 'input_text', 'text': 'Message Type: MESSAGE\nTask name: /root\nSender: /root/peer\nPayload:\n'},
                {'type': 'encrypted_content', 'encrypted_content': 'gAAAAABoSealedPeerMessage_abc123=='},
            ],
        },
    ],
})
check(len(v2_sealed_msg['user_inputs']) == 2
      and 'was sealed by the server' in v2_sealed_msg['user_inputs'][1]['text']
      and 'gAAAAABoSealed' not in v2_sealed_msg['user_inputs'][1]['text'],
      'sealed inter-agent MESSAGE replaces ciphertext with explanatory note')

sealed_task_err = None
try:
    openai_responses.parse({
        'model': 'gpt-6.3-astra',
        'input': [
            {
                'type': 'agent_message',
                'author': '/root',
                'recipient': '/root/worker',
                'content': [
                    {'type': 'input_text', 'text': 'Message Type: NEW_TASK\nTask name: /root/worker\nSender: /root\nPayload:\n'},
                    {'type': 'encrypted_content', 'encrypted_content': 'gAAAAABoSealedTaskPayload_xyz=='},
                ],
            },
        ],
    })
except openai_responses.ApiError as err:
    sealed_task_err = err
check(sealed_task_err is not None and sealed_task_err.status == 400,
      'sealed NEW_TASK agent_message fails fast with 400 ApiError')

# 16. Compaction / compaction_summary history replay in codex-gateway
cmp_req = openai_responses.parse({
    'model': 'gpt-6.3-astra',
    'input': [
        {'type': 'compaction', 'encrypted_content': '<summary>\n1. Primary Request: fix bug\n</summary>'},
        {'type': 'compaction', 'encrypted_content': 'gAAAAABoOpaqueSealedCompaction_abc=='},
        {'type': 'message', 'role': 'user', 'content': 'Continue'},
    ],
})
check(len(cmp_req['history_items']) == 1
      and cmp_req['history_items'][0]['role'] == 'user'
      and '<conversation_summary>' in cmp_req['history_items'][0]['content'][0]['text']
      and 'fix bug' in cmp_req['history_items'][0]['content'][0]['text'],
      'plaintext compaction encrypted_content replays as conversation_summary while opaque sealed blob is skipped')

from cgw import vmcheck as cgw_vmcheck
check(envd._capset_syscall('x86_64') == 126 and envd._capset_syscall('aarch64') == 91
      and cgw_vmcheck._is_nodeless_container_error('vm2api: 这个镜像不含 Node.js，不支持这个 node 调用。')
      and not cgw_vmcheck._is_nodeless_container_error('connection refused'),
      'capset syscall resolves to 126/91 and vmcheck detects pure-Rust nodeless container')

print('\n%d passed, %d failed' % (passed, failed))
sys.exit(0 if failed == 0 else 1)
