#!/usr/bin/env python3
"""Pure unit tests for codex-gateway (proxy rules, protocols, rate-limit & catalog translation)."""
import io
import json
import os
import shutil
import sys
import tarfile
import tempfile
from pathlib import Path

sys.path.insert(0, os.environ.get('CGW_SRC') or str(Path(__file__).resolve().parents[1] / 'src'))

from cgw import codex_rpc, egress, envd, envs, runtime, vmhost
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

print('\n%d passed, %d failed' % (passed, failed))
sys.exit(0 if failed == 0 else 1)
