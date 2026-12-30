#!/usr/bin/env python3
"""Faithful fake `codex app-server --listen stdio://` for offline integration & contract tests.

Speaks the official JSON-RPC 2.0 protocol (v2 methods + experimentalApi) and supports directive
triggers in prompt text so tests can deterministically exercise:
- streaming text + reasoning summary deltas + tokenUsage updates
- warm stateful follow-up turns on the same threadId
- single and parallel dynamic tool calls (`item/tool/call` ServerRequest -> parked continuation)
- `thread/inject_items` success and fallback
- auto-denial of built-in `item/commandExecution/requestApproval`
- `turn/interrupt` cancellation
- error mapping (`__ERR_429__`, `__ERR_401__`, `__ERR_CONTEXT__`)
- `account/read`, `account/rateLimits/read`, `account/rateLimitResetCredit/consume`, `model/list`"""
import json
import os
import sys
import threading
import time

LOCK = threading.Lock()
STATE = {
    'initialized': False,
    'thread_seq': 0,
    'turn_seq': 0,
    'threads': {},          # thread_id -> {'turns': int, 'injected': list, 'tools': list, 'config': dict, 'dev': str}
    'pending_reqs': {},     # req_id -> {'event': Event, 'response': None}
    'req_seq': 1000,
    'interrupted': set(),
}


def send(obj):
    with LOCK:
        sys.stdout.write(json.dumps(obj, ensure_ascii=False, separators=(',', ':')) + '\n')
        sys.stdout.flush()


def notify(method, params):
    send({'method': method, 'params': params})


def server_request(method, params, timeout=30):
    with LOCK:
        STATE['req_seq'] += 1
        rid = STATE['req_seq']
        ev = threading.Event()
        STATE['pending_reqs'][rid] = {'event': ev, 'response': None}
    send({'id': rid, 'method': method, 'params': params})
    if not ev.wait(timeout):
        return None
    with LOCK:
        entry = STATE['pending_reqs'].pop(rid, {})
    return entry.get('response')


def _extract_prompt_text(inp):
    parts = []
    for item in inp or []:
        if isinstance(item, dict) and item.get('type') == 'text':
            parts.append(str(item.get('text') or ''))
    return '\n'.join(parts)


def run_turn(thread_id, turn_id, params):
    thread = STATE['threads'].get(thread_id, {})
    thread['turns'] = thread.get('turns', 0) + 1
    prompt = _extract_prompt_text(params.get('input'))

    notify('turn/started', {'threadId': thread_id, 'turn': {'id': turn_id, 'status': 'inProgress', 'items': []}})

    if '__ERR_401__' in prompt:
        notify('turn/completed', {
            'threadId': thread_id,
            'turn': {
                'id': turn_id, 'status': 'failed', 'items': [],
                'error': {'message': 'Unauthorized token_revoked', 'codexErrorInfo': 'unauthorized'},
            },
        })
        return

    if '__ERR_429__' in prompt:
        notify('turn/completed', {
            'threadId': thread_id,
            'turn': {
                'id': turn_id, 'status': 'failed', 'items': [],
                'error': {'message': 'Usage limit exceeded', 'codexErrorInfo': 'usageLimitExceeded'},
            },
        })
        return

    if '__ERR_CONTEXT__' in prompt:
        notify('turn/completed', {
            'threadId': thread_id,
            'turn': {
                'id': turn_id, 'status': 'failed', 'items': [],
                'error': {'message': 'Context window exceeded', 'codexErrorInfo': 'contextWindowExceeded'},
            },
        })
        return

    if '__SLOW__' in prompt:
        notify('item/agentMessage/delta', {'threadId': thread_id, 'turnId': turn_id, 'itemId': 'msg_slow', 'delta': 'Working...'})
        for _ in range(100):
            if turn_id in STATE['interrupted']:
                notify('turn/completed', {'threadId': thread_id, 'turn': {'id': turn_id, 'status': 'interrupted', 'items': []}})
                return
            time.sleep(0.05)

    if '__DELAY_300MS__' in prompt:
        time.sleep(0.30)
        reply = 'Delayed ok (thread=%s, turn=%d)' % (thread_id, thread['turns'])
        notify('item/agentMessage/delta', {'threadId': thread_id, 'turnId': turn_id, 'itemId': 'msg_d', 'delta': reply})
        notify('thread/tokenUsage/updated', {
            'threadId': thread_id, 'turnId': turn_id,
            'tokenUsage': {
                'last': {'inputTokens': 100, 'cachedInputTokens': 80 if thread['turns'] > 1 else 0,
                         'outputTokens': 10, 'reasoningOutputTokens': 0, 'totalTokens': 110},
                'total': {'inputTokens': 100, 'cachedInputTokens': 80 if thread['turns'] > 1 else 0,
                          'outputTokens': 10, 'reasoningOutputTokens': 0, 'totalTokens': 110},
            },
        })
        notify('turn/completed', {'threadId': thread_id, 'turn': {'id': turn_id, 'status': 'completed', 'items': []}})
        return

    if '__TOOL_CHAIN_STALE_USAGE__' in prompt:
        stale_u = {'inputTokens': 110, 'cachedInputTokens': 80, 'outputTokens': 15, 'reasoningOutputTokens': 0, 'totalTokens': 125}
        fresh_u = {'inputTokens': 150, 'cachedInputTokens': 120, 'outputTokens': 22, 'reasoningOutputTokens': 0, 'totalTokens': 172}
        # Step 1: emit tool call + step 1 usage shortly after
        def _emit_step1_usage():
            time.sleep(0.02)
            notify('thread/tokenUsage/updated', {
                'threadId': thread_id, 'turnId': turn_id,
                'tokenUsage': {'last': stale_u, 'total': stale_u},
            })
        threading.Thread(target=_emit_step1_usage, daemon=True).start()
        resp1 = server_request('item/tool/call', {
            'threadId': thread_id, 'turnId': turn_id, 'callId': 'call_chain_1',
            'tool': 'get_weather', 'namespace': None, 'arguments': {'city': 'Step1'},
        })
        # Step 2: immediately replay stale step-1 usage BEFORE step-2 tool call, then replay once more,
        # then emit real step-2 usage 110ms after tool call (within TOOL_USAGE_GRACE_MS=250ms).
        notify('thread/tokenUsage/updated', {
            'threadId': thread_id, 'turnId': turn_id,
            'tokenUsage': {'last': stale_u, 'total': stale_u},
        })
        def _emit_step2_usage():
            time.sleep(0.02)
            notify('thread/tokenUsage/updated', {
                'threadId': thread_id, 'turnId': turn_id,
                'tokenUsage': {'last': stale_u, 'total': stale_u},
            })
            time.sleep(0.09)
            notify('thread/tokenUsage/updated', {
                'threadId': thread_id, 'turnId': turn_id,
                'tokenUsage': {'last': fresh_u, 'total': fresh_u},
            })
        threading.Thread(target=_emit_step2_usage, daemon=True).start()
        resp2 = server_request('item/tool/call', {
            'threadId': thread_id, 'turnId': turn_id, 'callId': 'call_chain_2',
            'tool': 'get_weather', 'namespace': None, 'arguments': {'city': 'Step2'},
        })
        items1 = ((resp1 or {}).get('result') or {}).get('contentItems') or []
        items2 = ((resp2 or {}).get('result') or {}).get('contentItems') or []
        t1 = ' '.join(str(i.get('text') or '') for i in items1 if isinstance(i, dict))
        t2 = ' '.join(str(i.get('text') or '') for i in items2 if isinstance(i, dict))
        notify('item/agentMessage/delta', {'threadId': thread_id, 'turnId': turn_id, 'itemId': 'msg_chain', 'delta': 'Chain=%s|%s' % (t1, t2)})
        notify('thread/tokenUsage/updated', {
            'threadId': thread_id, 'turnId': turn_id,
            'tokenUsage': {
                'last': {'inputTokens': 180, 'cachedInputTokens': 150, 'outputTokens': 10, 'reasoningOutputTokens': 0, 'totalTokens': 190},
                'total': {'inputTokens': 180, 'cachedInputTokens': 150, 'outputTokens': 10, 'reasoningOutputTokens': 0, 'totalTokens': 190},
            },
        })
        notify('turn/completed', {'threadId': thread_id, 'turn': {'id': turn_id, 'status': 'completed', 'items': []}})
        return

    if '__APPROVAL__' in prompt:
        resp = server_request('item/commandExecution/requestApproval', {
            'threadId': thread_id, 'turnId': turn_id, 'itemId': 'cmd_1', 'command': 'id',
        })
        decision = ((resp or {}).get('result') or {}).get('decision')
        reply = 'approval_decision=%s' % decision
        notify('item/agentMessage/delta', {'threadId': thread_id, 'turnId': turn_id, 'itemId': 'msg_app', 'delta': reply})
        notify('thread/tokenUsage/updated', {
            'threadId': thread_id, 'turnId': turn_id,
            'tokenUsage': {
                'last': {'inputTokens': 20, 'cachedInputTokens': 0, 'outputTokens': 5, 'reasoningOutputTokens': 0, 'totalTokens': 25},
                'total': {'inputTokens': 20, 'cachedInputTokens': 0, 'outputTokens': 5, 'reasoningOutputTokens': 0, 'totalTokens': 25},
            },
        })
        notify('turn/completed', {'threadId': thread_id, 'turn': {'id': turn_id, 'status': 'completed', 'items': []}})
        return

    if '__TOOL_SINGLE__' in prompt:
        resp = server_request('item/tool/call', {
            'threadId': thread_id, 'turnId': turn_id, 'callId': 'call_weather_1',
            'tool': 'get_weather', 'namespace': None, 'arguments': {'city': 'Tokyo'},
        })
        items = ((resp or {}).get('result') or {}).get('contentItems') or []
        tool_text = ' '.join(str(i.get('text') or '') for i in items if isinstance(i, dict))
        reply = 'Tool result received: %s' % tool_text
        notify('item/agentMessage/delta', {'threadId': thread_id, 'turnId': turn_id, 'itemId': 'msg_t1', 'delta': reply})
        notify('thread/tokenUsage/updated', {
            'threadId': thread_id, 'turnId': turn_id,
            'tokenUsage': {
                'last': {'inputTokens': 120, 'cachedInputTokens': 90, 'outputTokens': 15, 'reasoningOutputTokens': 0, 'totalTokens': 135},
                'total': {'inputTokens': 120, 'cachedInputTokens': 90, 'outputTokens': 15, 'reasoningOutputTokens': 0, 'totalTokens': 135},
            },
        })
        notify('turn/completed', {'threadId': thread_id, 'turn': {'id': turn_id, 'status': 'completed', 'items': []}})
        return

    if '__TOOL_PARALLEL__' in prompt:
        results = {}
        def ask_one(cid, city):
            r = server_request('item/tool/call', {
                'threadId': thread_id, 'turnId': turn_id, 'callId': cid,
                'tool': 'get_weather', 'namespace': None, 'arguments': {'city': city},
            })
            items = ((r or {}).get('result') or {}).get('contentItems') or []
            results[cid] = ' '.join(str(i.get('text') or '') for i in items if isinstance(i, dict))
        t1 = threading.Thread(target=ask_one, args=('call_p1', 'Paris'))
        t2 = threading.Thread(target=ask_one, args=('call_p2', 'London'))
        t1.start(); t2.start()
        t1.join(); t2.join()
        reply = 'Parallel=%s|%s' % (results.get('call_p1', ''), results.get('call_p2', ''))
        notify('item/agentMessage/delta', {'threadId': thread_id, 'turnId': turn_id, 'itemId': 'msg_p', 'delta': reply})
        notify('thread/tokenUsage/updated', {
            'threadId': thread_id, 'turnId': turn_id,
            'tokenUsage': {
                'last': {'inputTokens': 140, 'cachedInputTokens': 100, 'outputTokens': 18, 'reasoningOutputTokens': 0, 'totalTokens': 158},
                'total': {'inputTokens': 140, 'cachedInputTokens': 100, 'outputTokens': 18, 'reasoningOutputTokens': 0, 'totalTokens': 158},
            },
        })
        notify('turn/completed', {'threadId': thread_id, 'turn': {'id': turn_id, 'status': 'completed', 'items': []}})
        return

    # Standard reasoning + text response
    notify('item/reasoning/summaryTextDelta', {
        'threadId': thread_id, 'turnId': turn_id, 'itemId': 'rs_1', 'summaryIndex': 0, 'delta': 'Thinking briefly.',
    })
    thread_config = thread.get('config') or {}
    shell_off = thread_config.get('features', {}).get('shell_tool') is False
    rui_off = (thread_config.get('tools') or {}).get('experimental_request_user_input', {}).get('enabled') is False
    # The gateway catalog reaches a worker as `-c model_catalog_json="<path>"` on the command line.
    catalog = 'none'
    for index, arg in enumerate(sys.argv):
        if arg == '-c' and index + 1 < len(sys.argv) and sys.argv[index + 1].startswith('model_catalog_json='):
            catalog = sys.argv[index + 1].split('=', 1)[1].strip('"')
    reply = ('Hello from fake-codex (thread=%s, turn=%d, injected=%d, shell_off=%s, dev_len=%d, rui_off=%s, catalog=%s): %s'
             % (thread_id, thread['turns'], len(thread.get('injected') or []), shell_off, len(thread.get('dev') or ''),
                rui_off, catalog, prompt[:60]))
    notify('item/agentMessage/delta', {'threadId': thread_id, 'turnId': turn_id, 'itemId': 'msg_1', 'delta': reply[:24]})
    notify('item/agentMessage/delta', {'threadId': thread_id, 'turnId': turn_id, 'itemId': 'msg_1', 'delta': reply[24:]})
    notify('account/rateLimits/updated', {
        'rateLimits': {
            'limitId': 'codex',
            'planType': 'pro',
            'primary': {'usedPercent': 12, 'windowDurationMins': 300, 'resetsAt': int(time.time()) + 3600},
            'secondary': {'usedPercent': 25, 'windowDurationMins': 10080, 'resetsAt': int(time.time()) + 86400},
            'credits': {'hasCredits': True, 'unlimited': False, 'balance': '50.00'},
        },
    })
    notify('thread/tokenUsage/updated', {
        'threadId': thread_id, 'turnId': turn_id,
        'tokenUsage': {
            'last': {'inputTokens': 100, 'cachedInputTokens': 80 if thread['turns'] > 1 else 0,
                     'outputTokens': 24, 'reasoningOutputTokens': 6, 'totalTokens': 124},
            'total': {'inputTokens': 100, 'cachedInputTokens': 80 if thread['turns'] > 1 else 0,
                      'outputTokens': 24, 'reasoningOutputTokens': 6, 'totalTokens': 124},
        },
    })
    notify('turn/completed', {'threadId': thread_id, 'turn': {'id': turn_id, 'status': 'completed', 'items': []}})


def handle_rpc(msg):
    rid = msg.get('id')
    method = msg.get('method')
    params = msg.get('params') or {}

    if method == 'initialize':
        caps = params.get('capabilities') or {}
        if not caps.get('experimentalApi'):
            send({'id': rid, 'error': {'code': -32602, 'message': 'experimentalApi capability is required'}})
            return
        STATE['initialized'] = True
        send({'id': rid, 'result': {'userAgent': 'codex-cli/0.177.3-fake', 'platformFamily': 'unix', 'platformOs': 'linux'}})
        return
    if method == 'initialized':
        return
    if method == 'account/read':
        if os.environ.get('FAKE_CODEX_REVOKED') == '1':
            send({'id': rid, 'error': {'code': -32001, 'message': '401 Unauthorized token_revoked'}})
            return
        send({'id': rid, 'result': {
            'requiresOpenaiAuth': True,
            'account': {'type': 'chatgpt', 'email': 'tester@example.com', 'planType': 'pro'},
        }})
        return
    if method == 'account/rateLimits/read':
        send({'id': rid, 'result': {
            'accountId': 'acct_fake_123',
            'ordinaryUsageAllowed': True,
            'rateLimits': {
                'limitId': 'codex',
                'planType': 'pro',
                'primary': {'usedPercent': 18, 'windowDurationMins': 300, 'resetsAt': int(time.time()) + 7200},
                'secondary': {'usedPercent': 32, 'windowDurationMins': 10080, 'resetsAt': int(time.time()) + 200000},
                'credits': {'hasCredits': True, 'unlimited': False, 'balance': '42.50'},
            },
            'rateLimitResetCredits': {
                'availableCount': 1,
                'credits': [{'expiresAt': int(time.time()) + 86400 * 7, 'status': 'available'}],
            },
        }})
        return
    if method == 'account/rateLimitResetCredit/consume':
        if not params.get('idempotencyKey'):
            send({'id': rid, 'error': {'code': -32602, 'message': 'idempotencyKey required'}})
            return
        send({'id': rid, 'result': {'outcome': 'reset'}})
        return
    if method == 'model/list':
        send({'id': rid, 'result': {
            'data': [
                {
                    'id': 'gpt-5.4', 'model': 'gpt-5.4', 'displayName': 'GPT-5.4',
                    'description': 'Flagship Codex model', 'hidden': False, 'isDefault': True,
                    'defaultReasoningEffort': 'medium',
                    'supportedReasoningEfforts': [
                        {'reasoningEffort': 'low', 'description': 'Fast'},
                        {'reasoningEffort': 'medium', 'description': 'Balanced'},
                        {'reasoningEffort': 'high', 'description': 'Deep'},
                    ],
                    'serviceTiers': [{'id': 'fast', 'name': 'Fast'}],
                    'inputModalities': ['text', 'image'],
                },
                {
                    'id': 'gpt-5.3-codex', 'model': 'gpt-5.3-codex', 'displayName': 'GPT-5.3 Codex',
                    'description': 'Coding model', 'hidden': False, 'isDefault': False,
                    'defaultReasoningEffort': 'medium',
                    'supportedReasoningEfforts': [{'reasoningEffort': 'medium', 'description': 'Balanced'}],
                    'serviceTiers': [],
                    'inputModalities': ['text', 'image'],
                },
            ],
            'nextCursor': None,
        }})
        return
    if method == 'thread/start':
        STATE['thread_seq'] += 1
        tid = 'thr_%d' % STATE['thread_seq']
        STATE['threads'][tid] = {
            'turns': 0,
            'injected': [],
            'tools': params.get('dynamicTools') or [],
            'config': params.get('config') or {},
            'dev': params.get('developerInstructions') or '',
        }
        send({'id': rid, 'result': {
            'thread': {'id': tid},
            'model': params.get('model') or 'gpt-5.4',
            'modelProvider': 'openai',
            'cwd': params.get('cwd') or '/tmp',
            'approvalPolicy': params.get('approvalPolicy') or 'never',
            'approvalsReviewer': 'user',
            'sandbox': {'type': 'readOnly'},
        }})
        return
    if method == 'thread/inject_items':
        tid = params.get('threadId')
        items = params.get('items') or []
        if any('__FAIL_INJECT__' in json.dumps(i) for i in items):
            send({'id': rid, 'error': {'code': -32000, 'message': 'simulated inject failure'}})
            return
        if tid in STATE['threads']:
            STATE['threads'][tid]['injected'].extend(items)
        send({'id': rid, 'result': {}})
        return
    if method == 'turn/start':
        STATE['turn_seq'] += 1
        turn_id = 'turn_%d' % STATE['turn_seq']
        tid = params.get('threadId')
        send({'id': rid, 'result': {'turn': {'id': turn_id, 'status': 'inProgress', 'items': []}}})
        threading.Thread(target=run_turn, args=(tid, turn_id, params), daemon=True).start()
        return
    if method == 'turn/interrupt':
        STATE['interrupted'].add(params.get('turnId'))
        send({'id': rid, 'result': {}})
        return
    if rid is not None:
        send({'id': rid, 'error': {'code': -32601, 'message': 'unknown method: %s' % method}})


def main():
    for raw in sys.stdin:
        raw = raw.strip()
        if not raw:
            continue
        try:
            msg = json.loads(raw)
        except ValueError:
            continue
        if 'method' in msg:
            handle_rpc(msg)
        elif 'id' in msg:
            with LOCK:
                entry = STATE['pending_reqs'].get(msg['id'])
            if entry:
                entry['response'] = msg
                entry['event'].set()


if __name__ == '__main__':
    main()
