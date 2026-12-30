#!/usr/bin/env python3
"""Integration tests for envd + relay + egress + official JSON-RPC protocol (using fake_codex.py)."""
import asyncio
import json
import os
import shutil
import socket
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, os.environ.get('CGW_SRC') or str(HERE.parent / 'src'))

os.environ['CGW_TEST_MODE'] = '1'
os.environ['CGW_CODEX_BIN'] = str(HERE / 'fake_codex.py')
os.environ['CGW_CODEX_CMD'] = '%s -I -B %s' % (sys.executable, HERE / 'fake_codex.py')

from cgw import egress, envd, model_catalog, rpc

passed = 0
failed = 0


def check(cond, name, detail=''):
    global passed, failed
    if cond:
        print('PASS  %s' % name)
        passed += 1
    else:
        print('FAIL  %s%s' % (name, (': ' + str(detail)) if detail else ''))
        failed += 1


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]


async def run_tests():
    tmp = Path(tempfile.mkdtemp(prefix='cgw-envd-test-'))
    try:
        egress_sock = tmp / 'egress.sock'
        env_sock = tmp / 'env.sock'
        proxy_file = tmp / 'proxy.url'
        proxy_file.write_text('direct://\n', encoding='utf-8')

        eg = egress.EgressServer(egress_sock, proxy_file, allowed_uid=os.getuid())
        await eg.start()

        hp, sp = free_port(), free_port()
        daemon = envd.Daemon(
            'testenv',
            sock_path=env_sock,
            egress_path=egress_sock,
            home_dir=tmp / 'home',
            tmp_dir=tmp / 'tmp',
            work_dir=tmp / 'work',
            http_port=hp,
            socks_port=sp,
            test_mode=True,
        )
        task = asyncio.create_task(daemon.serve())
        for _ in range(50):
            if env_sock.exists():
                break
            await asyncio.sleep(0.05)

        client = await rpc.Client.connect(env_sock)
        try:
            # 1. Ping & status --auth & account/models/rate_limits/consume_credit
            pong = await client.call('ping')
            check(pong.get('ok') is True and pong.get('name') == 'testenv', 'envd ping')

            st = await client.call('status', {'auth': True})
            check((st.get('account') or {}).get('account', {}).get('email') == 'tester@example.com', 'status --auth reads ChatGPT account')

            models = await client.call('models', {'include_hidden': True})
            check(len(models.get('data') or []) >= 2, 'models lists catalog via codex app-server')

            rl = await client.call('rate_limits')
            check((rl.get('rateLimits') or {}).get('primary', {}).get('usedPercent') == 18, 'rate_limits reads 5h/7d windows')

            cons = await client.call('consume_credit', {'idempotency_key': 'idem-1'})
            check(cons.get('outcome') == 'reset', 'consume_credit invokes account/rateLimitResetCredit/consume')

            # 2. Cold turn with streaming deltas + reasoning summary + built-in tools disabled
            events = []
            res1 = await client.call('run', {
                'session_key': 'sess_warm_1',
                'model': 'gpt-5.4',
                'user_inputs': [{'type': 'text', 'text': 'Hello turn 1'}],
                'item_hashes': ['h1'],
            }, on_event=events.append)
            check(res1.get('stop_reason') == 'end_turn' and res1.get('mode') == 'cold', 'cold turn completes')
            check('shell_off=True' in (res1.get('text') or ''), 'built-in shell_tool disabled in thread config')
            check(any(e.get('type') == 'reasoning_summary_delta' for e in events), 'streamed reasoning_summary_delta')
            check((res1.get('usage') or {}).get('input_tokens') == 100, 'reported token usage')

            # 3. Warm follow-up turn reuses exact same thread_id!
            res2 = await client.call('run', {
                'session_key': 'sess_warm_1',
                'model': 'gpt-5.4',
                'user_inputs': [{'type': 'text', 'text': 'Hello turn 2'}],
                'item_hashes': ['h1', 'h2'],
            })
            check(res2.get('mode') == 'warm_followup' and res2.get('thread_id') == res1.get('thread_id'),
                  'warm follow-up reuses live threadId', res2)
            check('turn=2' in (res2.get('text') or '') and (res2.get('usage') or {}).get('cached_tokens') == 80,
                  'warm follow-up hits native prompt cache')

            # 3b. Warm follow-up survives dynamic developer_instructions update & mid-turn developer item!
            res_dev1 = await client.call('run', {
                'session_key': 'sess_warm_dev',
                'model': 'gpt-5.4',
                'base_instructions': 'You are a helpful assistant. Time: 17:05.',
                'user_inputs': [{'type': 'text', 'text': 'Turn 1'}],
                'item_hashes': ['d1'],
            })
            res_dev2 = await client.call('run', {
                'session_key': 'sess_warm_dev',
                'model': 'gpt-5.4',
                'base_instructions': 'You are a helpful assistant. Time: 17:06.',
                'history_items': [
                    {'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'Turn 1'}]},
                    {'type': 'message', 'role': 'assistant', 'content': [{'type': 'output_text', 'text': 'Reply 1'}]},
                    {'type': 'message', 'role': 'developer', 'content': [{'type': 'input_text', 'text': '<system-reminder>Keep brief</system-reminder>'}]},
                ],
                'user_inputs': [{'type': 'text', 'text': 'Turn 2'}],
                'item_hashes': ['d1', 'd2', 'd3', 'd4'],
            })
            check(res_dev2.get('mode') == 'warm_followup' and res_dev2.get('thread_id') == res_dev1.get('thread_id')
                  and 'injected=2' in (res_dev2.get('text') or ''),
                  'warm follow-up injects dynamic developer update + mid-turn reminder without losing thread', res_dev2)

            # 4. Single dynamic tool call -> parked -> resumed natively!
            t_ev = []
            res_t1 = await client.call('run', {
                'session_key': 'sess_tool_1',
                'model': 'gpt-5.4',
                'dynamic_tools': [{'type': 'function', 'name': 'get_weather', 'description': 'W', 'inputSchema': {'type': 'object'}}],
                'user_inputs': [{'type': 'text', 'text': 'Check __TOOL_SINGLE__'}],
                'item_hashes': ['t1'],
            }, on_event=t_ev.append)
            check(res_t1.get('stop_reason') == 'tool_use' and len(res_t1.get('tool_calls') or []) == 1,
                  'single dynamic tool call parks turn cleanly', res_t1)
            cid = res_t1['tool_calls'][0]['call_id']
            res_t2 = await client.call('run', {
                'session_key': 'sess_tool_1',
                'model': 'gpt-5.4',
                'dynamic_tools': [{'type': 'function', 'name': 'get_weather', 'description': 'W', 'inputSchema': {'type': 'object'}}],
                'tool_outputs': [{'call_id': cid, 'content_items': [{'type': 'inputText', 'text': '23C sunny'}], 'success': True}],
                'item_hashes': ['t1', 't2'],
            })
            check(res_t2.get('mode') == 'tool_resume' and '23C sunny' in (res_t2.get('text') or ''),
                  'tool_resume replies to parked item/tool/call and continues natively', res_t2)

            # 5. Parallel dynamic tool calls -> batched -> resumed together!
            res_p1 = await client.call('run', {
                'session_key': 'sess_tool_par',
                'model': 'gpt-5.4',
                'dynamic_tools': [{'type': 'function', 'name': 'get_weather', 'description': 'W', 'inputSchema': {'type': 'object'}}],
                'user_inputs': [{'type': 'text', 'text': 'Check __TOOL_PARALLEL__'}],
                'item_hashes': ['p1'],
            })
            cids = {c['call_id'] for c in (res_p1.get('tool_calls') or [])}
            check(res_p1.get('stop_reason') == 'tool_use' and cids == {'call_p1', 'call_p2'},
                  'parallel dynamic tool calls batched in one turn', res_p1)
            res_p2 = await client.call('run', {
                'session_key': 'sess_tool_par',
                'model': 'gpt-5.4',
                'dynamic_tools': [{'type': 'function', 'name': 'get_weather', 'description': 'W', 'inputSchema': {'type': 'object'}}],
                'tool_outputs': [
                    {'call_id': 'call_p1', 'content_items': [{'type': 'inputText', 'text': '18C'}], 'success': True},
                    {'call_id': 'call_p2', 'content_items': [{'type': 'inputText', 'text': '15C'}], 'success': True},
                ],
                'item_hashes': ['p1', 'p2'],
            })
            check(res_p2.get('mode') == 'tool_resume' and '18C|15C' in (res_p2.get('text') or ''),
                  'parallel tool_resume delivers both outputs cleanly', res_p2)

            # 6. thread/inject_items + fallback when inject_items fails
            res_inj = await client.call('run', {
                'session_key': 'sess_inj',
                'model': 'gpt-5.4',
                'history_items': [{'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'old'}]}],
                'user_inputs': [{'type': 'text', 'text': 'new'}],
                'item_hashes': ['i1', 'i2'],
            })
            check('injected=1' in (res_inj.get('text') or ''), 'cold start injects history via thread/inject_items', res_inj)

            res_fb = await client.call('run', {
                'session_key': 'sess_inj_fb',
                'model': 'gpt-5.4',
                'history_items': [{'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': '__FAIL_INJECT__'}]}],
                'user_inputs': [{'type': 'text', 'text': 'after fallback'}],
                'item_hashes': ['f1', 'f2'],
            })
            check(res_fb.get('stop_reason') == 'end_turn' and 'dev_len=' in (res_fb.get('text') or '') and 'dev_len=0' not in (res_fb.get('text') or ''),
                  'thread/inject_items failure gracefully falls back to developerInstructions', res_fb)

            # 7. Auto-decline built-in command execution approval ServerRequest
            res_app = await client.call('run', {
                'session_key': 'sess_app',
                'model': 'gpt-5.4',
                'user_inputs': [{'type': 'text', 'text': '__APPROVAL__'}],
                'item_hashes': ['a1'],
            })
            check('approval_decision=decline' in (res_app.get('text') or ''), 'built-in approval requests auto-declined', res_app)

            # 8. Error classification (401, 429, context)
            res_401 = await client.call('run', {'model': 'gpt-5.4', 'user_inputs': [{'type': 'text', 'text': '__ERR_401__'}]})
            check(res_401.get('stop_reason') == 'error' and (res_401.get('error') or {}).get('status') == 401
                  and (res_401.get('error') or {}).get('code') == 'reauth_required', '401 maps to reauth_required', res_401)
            res_429 = await client.call('run', {'model': 'gpt-5.4', 'user_inputs': [{'type': 'text', 'text': '__ERR_429__'}]})
            check((res_429.get('error') or {}).get('status') == 429, 'usageLimitExceeded maps to 429', res_429)

            # 9. Cancel / turn/interrupt
            slow_task = asyncio.create_task(client.call('run', {
                'run_id': 'run_slow_1', 'model': 'gpt-5.4', 'user_inputs': [{'type': 'text', 'text': '__SLOW__'}],
            }))
            await asyncio.sleep(0.15)
            cancel_res = await client.call('cancel', {'run_id': 'run_slow_1'})
            slow_out = await slow_task
            check(cancel_res.get('cancelled') is True and slow_out.get('stop_reason') == 'cancelled', 'cancel interrupts active turn')

            # 10. reload_auth closes idle workers cleanly
            rel = await client.call('reload_auth')
            check(rel.get('reloaded') is True, 'reload_auth succeeds')
            check(all(w.get('model_catalog') is False for w in (await client.call('status')).get('workers', [])),
                  'workers start without a catalog while the environment has no credentials')

            # 11. Gateway model catalog: workers use it (and only client tools remain) once credentials exist
            codex_dir = tmp / 'home' / '.codex'
            (codex_dir / 'auth.json').write_text('{}', encoding='utf-8')
            cache = {'fetched_at': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()), 'models': [
                {'slug': 'gpt-5.4', 'tool_mode': 'code_mode_only', 'multi_agent_version': 'v2',
                 'apply_patch_tool_type': 'freeform', 'experimental_supported_tools': ['clock'], 'context_window': 400000},
                {'slug': 'gpt-5.3-codex', 'tool_mode': 'code_mode_only', 'context_window': 200000},
            ]}
            (codex_dir / 'models_cache.json').write_text(json.dumps(cache), encoding='utf-8')
            await client.call('reload_auth')
            res_cat = await client.call('run', {
                'session_key': 'sess_catalog', 'model': 'gpt-5.4',
                'user_inputs': [{'type': 'text', 'text': 'Hello catalog'}], 'item_hashes': ['c1'],
            })
            catalog_path = codex_dir / 'gateway-model-catalog.json'
            cat_text = res_cat.get('text') or ''
            check('catalog=%s' % catalog_path in cat_text and 'rui_off=True' in cat_text,
                  'worker starts with the gateway model catalog once the environment has credentials', res_cat)
            st = await client.call('status')
            check(st.get('model_catalog', {}).get('models') == 2
                  and any(w.get('pid') for w in st.get('workers', []))
                  and all(w.get('model_catalog') for w in st.get('workers', []) if w.get('pid')),
                  'status reports the catalog and marks the workers that run with it', st.get('model_catalog'))
            on_disk = json.loads(catalog_path.read_text(encoding='utf-8'))
            check(model_catalog.tool_surface_left(on_disk) == []
                  and [m['slug'] for m in on_disk['models']] == ['gpt-5.4', 'gpt-5.3-codex'],
                  'catalog on disk carries no official tool surface')

            # 11b. Stale cache + unreachable backend: previous catalog kept, failure reported, no retry storm
            (codex_dir / 'models_cache.json').write_text('{"fetched_at": "2020-01-01T00:00:00Z", "models": []}', encoding='utf-8')
            attempts = []

            async def unreachable(_self):
                attempts.append(1)
                raise OSError('backend unreachable')

            saved_refresh = envd.Daemon._refresh_model_catalog
            envd.Daemon._refresh_model_catalog = unreachable
            try:
                first = await daemon.ensure_model_catalog(force=True)
                second = await daemon.ensure_model_catalog(force=True)
            finally:
                envd.Daemon._refresh_model_catalog = saved_refresh
            check(first is True and second is True and len(attempts) == 1
                  and daemon.model_catalog.get('source') == 'kept'
                  and 'OSError' in (daemon.model_catalog.get('error') or ''),
                  'a failed refresh keeps the previous catalog, is reported and is not retried at once', daemon.model_catalog)

            # 11c. Without any catalog the official one stays in use and the worker runs without the override
            catalog_path.unlink()
            check(await daemon.ensure_model_catalog(force=True) is False, 'no catalog is served when none can be derived')
            await client.call('reload_auth')
            res_nocat = await client.call('run', {
                'session_key': 'sess_nocatalog', 'model': 'gpt-5.4',
                'user_inputs': [{'type': 'text', 'text': 'Hello no catalog'}], 'item_hashes': ['n1'],
            })
            check('catalog=none' in (res_nocat.get('text') or ''),
                  'worker runs without the override while no catalog exists', res_nocat)

            # 12. Dedicated worker scale-out: concurrent sessions do not steal each other's warm worker!
            daemon.max_workers = 4
            daemon.session_wait_seconds = 5.0
            await client.call('reload_auth')
            ev_a1, ev_b1 = [], []
            res_a1 = await client.call('run', {
                'session_key': 'sess_iso_A', 'model': 'gpt-5.4',
                'user_inputs': [{'type': 'text', 'text': 'Session A turn 1'}], 'item_hashes': ['a1'],
            }, on_event=ev_a1.append)
            res_b1 = await client.call('run', {
                'session_key': 'sess_iso_B', 'model': 'gpt-5.4',
                'user_inputs': [{'type': 'text', 'text': 'Session B turn 1'}], 'item_hashes': ['b1'],
            }, on_event=ev_b1.append)
            w_a1 = next((e.get('worker') for e in ev_a1 if e.get('type') == 'started'), None)
            w_b1 = next((e.get('worker') for e in ev_b1 if e.get('type') == 'started'), None)
            check(w_a1 is not None and w_b1 is not None and w_a1 != w_b1,
                  'new session scales out to dedicated worker instead of stealing active warm worker',
                  {'w_a1': w_a1, 'w_b1': w_b1})

            # Interleaved concurrent follow-ups both stay 100% warm on their own workers!
            res_a2, res_b2 = await asyncio.gather(
                client.call('run', {
                    'session_key': 'sess_iso_A', 'model': 'gpt-5.4',
                    'user_inputs': [{'type': 'text', 'text': '__DELAY_300MS__ A2'}], 'item_hashes': ['a1', 'a2'],
                }),
                client.call('run', {
                    'session_key': 'sess_iso_B', 'model': 'gpt-5.4',
                    'user_inputs': [{'type': 'text', 'text': '__DELAY_300MS__ B2'}], 'item_hashes': ['b1', 'b2'],
                }),
            )
            check(res_a2.get('mode') == 'warm_followup' and res_a2.get('thread_id') == res_a1.get('thread_id')
                  and res_b2.get('mode') == 'warm_followup' and res_b2.get('thread_id') == res_b1.get('thread_id'),
                  'concurrent interleaved sessions both stay warm without cache thrashing',
                  {'a2': (res_a2.get('mode'), res_a2.get('thread_id')), 'b2': (res_b2.get('mode'), res_b2.get('thread_id'))})

            # 13. Wait for busy warm-session owner instead of immediately cold-forking onto another free worker!
            task_busy = asyncio.create_task(client.call('run', {
                'session_key': 'sess_iso_A', 'model': 'gpt-5.4',
                'user_inputs': [{'type': 'text', 'text': '__DELAY_300MS__ A3'}], 'item_hashes': ['a1', 'a2', 'a3'],
            }))
            await asyncio.sleep(0.05)
            res_a4 = await client.call('run', {
                'session_key': 'sess_iso_A', 'model': 'gpt-5.4',
                'user_inputs': [{'type': 'text', 'text': 'A4 after wait'}], 'item_hashes': ['a1', 'a2', 'a3', 'a4'],
            })
            res_a3 = await task_busy
            check(res_a3.get('mode') == 'warm_followup' and res_a4.get('mode') == 'warm_followup'
                  and res_a4.get('thread_id') == res_a1.get('thread_id')
                  and all(w.waiters == 0 for w in daemon.workers),
                  'same-session overlapping turn waits for busy owner and reuses warm thread with 0 waiter leak',
                  {'a3': res_a3.get('mode'), 'a4': (res_a4.get('mode'), res_a4.get('thread_id'))})

            # 14. Wait-timeout fallback + single-owner invariant clears stale thread from old worker!
            daemon.session_wait_seconds = 0.08
            task_hold = asyncio.create_task(client.call('run', {
                'session_key': 'sess_iso_A', 'model': 'gpt-5.4',
                'user_inputs': [{'type': 'text', 'text': '__DELAY_300MS__ A_hold'}], 'item_hashes': ['a1', 'a2', 'a3', 'a4', 'a5'],
            }))
            await asyncio.sleep(0.03)
            ev_fb = []
            res_fb_cold = await client.call('run', {
                'session_key': 'sess_iso_A', 'model': 'gpt-5.4',
                'user_inputs': [{'type': 'text', 'text': 'A_fallback'}], 'item_hashes': ['a1', 'a2', 'a3', 'a4', 'a5', 'a6'],
            }, on_event=ev_fb.append)
            await task_hold
            w_fb = next((e.get('worker') for e in ev_fb if e.get('type') == 'started'), None)
            owners_now = [w.number for w in daemon.workers if 'sess_iso_A' in w.threads]
            check(w_fb is not None and w_fb != w_a1 and res_fb_cold.get('mode') == 'cold'
                  and len(owners_now) == 1 and all(w.waiters == 0 for w in daemon.workers),
                  'owner busy past session_wait_seconds falls back cleanly and maintains single-owner invariant',
                  {'w_a1': w_a1, 'w_fb': w_fb, 'owners_now': owners_now, 'mode': res_fb_cold.get('mode')})

            # 15. Freshest owner selection when stale duplicate exists + stale tool_resume usage filtering!
            daemon.session_wait_seconds = 5.0
            res_c1 = await client.call('run', {
                'session_key': 'sess_stale_usage', 'model': 'gpt-5.4',
                'dynamic_tools': [{'type': 'function', 'name': 'get_weather', 'description': 'W', 'inputSchema': {'type': 'object'}}],
                'user_inputs': [{'type': 'text', 'text': 'Run __TOOL_CHAIN_STALE_USAGE__'}], 'item_hashes': ['u1'],
            })
            check(res_c1.get('stop_reason') == 'tool_use' and (res_c1.get('usage') or {}).get('input_tokens') == 110,
                  'tool chain step 1 records step-1 usage cleanly', res_c1.get('usage'))
            res_c2 = await client.call('run', {
                'session_key': 'sess_stale_usage', 'model': 'gpt-5.4',
                'dynamic_tools': [{'type': 'function', 'name': 'get_weather', 'description': 'W', 'inputSchema': {'type': 'object'}}],
                'tool_outputs': [{'call_id': 'call_chain_1', 'content_items': [{'type': 'inputText', 'text': 'R1'}], 'success': True}],
                'item_hashes': ['u1', 'u2'],
            })
            check(res_c2.get('mode') == 'tool_resume' and res_c2.get('stop_reason') == 'tool_use'
                  and (res_c2.get('usage') or {}).get('input_tokens') == 150
                  and (res_c2.get('usage') or {}).get('cached_tokens') == 120,
                  'tool_resume ignores stale pre-response & duplicate step-1 tokenUsage and waits for real step-2 usage',
                  res_c2.get('usage'))
            res_c3 = await client.call('run', {
                'session_key': 'sess_stale_usage', 'model': 'gpt-5.4',
                'dynamic_tools': [{'type': 'function', 'name': 'get_weather', 'description': 'W', 'inputSchema': {'type': 'object'}}],
                'tool_outputs': [{'call_id': 'call_chain_2', 'content_items': [{'type': 'inputText', 'text': 'R2'}], 'success': True}],
                'item_hashes': ['u1', 'u2', 'u3'],
            })
            check(res_c3.get('mode') == 'tool_resume' and res_c3.get('stop_reason') == 'end_turn'
                  and 'Chain=R1|R2' in (res_c3.get('text') or '')
                  and (res_c3.get('usage') or {}).get('input_tokens') == 180,
                  'tool_resume chain finishes cleanly with final step usage', res_c3)
        finally:
            client.close()
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            if eg.server:
                eg.server.close()
                await eg.server.wait_closed()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


asyncio.run(run_tests())
print('\n%d passed, %d failed' % (passed, failed))
sys.exit(0 if failed == 0 else 1)
