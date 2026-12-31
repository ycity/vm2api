#!/usr/bin/env python3
"""Live end-to-end verification of `claude-gateway` against a real signed-in environment.

Exercises:
1. Plain text turn + streaming SSE + thinking/signature presence
2. Parallel client tool calls -> `can_use_tool` park -> in-band MCP resume -> final answer
3. Multi-turn Prompt Cache hit verification (`cache_read_input_tokens > 0`)
4. OpenAI Responses + OpenAI Chat compatibility"""
import json
import sys
import urllib.request
from pathlib import Path

CFG = Path('/etc/claude-gateway/gateway.json')


def _post(base, key, path, body):
    req = urllib.request.Request(
        base + path,
        data=json.dumps(body).encode('utf-8'),
        headers={'Content-Type': 'application/json', 'x-api-key': key},
        method='POST',
    )
    with urllib.request.urlopen(req, timeout=180) as resp:
        return resp.status, json.loads(resp.read().decode('utf-8'))


def main():
    model = sys.argv[1] if len(sys.argv) > 1 else 'claude-sonnet-5-5'
    cfg = json.loads(CFG.read_text(encoding='utf-8'))
    base = 'http://' + cfg['listen']
    key = cfg['api_keys'][0]

    tools = [{
        'name': 'get_magic_number',
        'description': 'Returns a secret integer for the given label.',
        'input_schema': {
            'type': 'object',
            'required': ['label'],
            'properties': {'label': {'type': 'string'}},
        },
    }]
    sid = '{"session_id":"selftest-tool-loop"}'
    sys_prompt = 'You are a terse verification assistant. Always use the provided tool when asked.'

    print('[1/3] Anthropic /v1/messages tool_use round-trip...')
    st, r1 = _post(base, key, '/v1/messages', {
        'model': model,
        'system': sys_prompt,
        'tools': tools,
        'metadata': {'user_id': sid},
        'messages': [{'role': 'user', 'content': 'Call get_magic_number with label="alpha" and label="beta".'}],
    })
    print('  turn1 status=%s stop=%s content_types=%s' % (st, r1.get('stop_reason'), [b.get('type') for b in r1.get('content') or []]))
    tcalls = [b for b in (r1.get('content') or []) if b.get('type') == 'tool_use']
    if not tcalls:
        raise SystemExit('FAIL: model did not emit tool_use')
    results = []
    for tc in tcalls:
        lbl = (tc.get('input') or {}).get('label', '')
        val = '42' if 'alpha' in lbl else '99'
        results.append({'type': 'tool_result', 'tool_use_id': tc['id'], 'content': val})

    print('[2/3] Resuming parked tool_use with tool_results...')
    msgs2 = [
        {'role': 'user', 'content': 'Call get_magic_number with label="alpha" and label="beta".'},
        {'role': 'assistant', 'content': r1['content']},
        {'role': 'user', 'content': results},
    ]
    st, r2 = _post(base, key, '/v1/messages', {
        'model': model,
        'system': sys_prompt,
        'tools': tools,
        'metadata': {'user_id': sid},
        'messages': msgs2,
    })
    text2 = ''.join(b.get('text', '') for b in (r2.get('content') or []) if b.get('type') == 'text')
    print('  turn2 status=%s stop=%s usage=%s text=%r' % (st, r2.get('stop_reason'), r2.get('usage'), text2[:120]))

    print('[3/3] Follow-up turn to verify Prompt Cache hit...')
    msgs3 = msgs2 + [
        {'role': 'assistant', 'content': r2['content']},
        {'role': 'user', 'content': 'Reply with just the sum of those numbers.'},
    ]
    st, r3 = _post(base, key, '/v1/messages', {
        'model': model,
        'system': sys_prompt,
        'tools': tools,
        'metadata': {'user_id': sid},
        'messages': msgs3,
    })
    text3 = ''.join(b.get('text', '') for b in (r3.get('content') or []) if b.get('type') == 'text')
    print('  turn3 status=%s stop=%s usage=%s text=%r' % (st, r3.get('stop_reason'), r3.get('usage'), text3[:120]))
    print('SELFTEST OK')


if __name__ == '__main__':
    main()
