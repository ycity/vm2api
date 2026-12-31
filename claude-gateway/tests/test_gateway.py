"""End-to-end tests for claude_rpc, envd (3-tier cache + parked MCP tools), and HTTP gateway."""
import asyncio
import json
import os
import socket
import sys
import tempfile
import unittest
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / 'src'))

from clgw import claude_rpc, envd, gateway, protocols

FAKE_CLAUDE = str(ROOT / 'tests' / 'fake_claude.py')


def _free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]


def _make_fake_wrapper(tmpdir):
    """Create an executable wrapper around fake_claude.py so `claude_bin` runs with current Python."""
    wrapper = Path(tmpdir) / 'fake-claude'
    wrapper.write_text('#!/usr/bin/env bash\nexec "%s" -u "%s" "$@"\n' % (sys.executable, FAKE_CLAUDE), encoding='utf-8')
    os.chmod(wrapper, 0o755)
    return str(wrapper)


class TestProtocols(unittest.TestCase):
    def test_anthropic_parse_and_tool_mapping(self):
        body = {
            'model': 'claude-opus-5-5-high',
            'system': [{'type': 'text', 'text': 'You are helpful.'}],
            'messages': [{'role': 'user', 'content': 'Hi'}],
            'tools': [
                {'name': 'exec_command', 'description': 'run shell', 'input_schema': {'type': 'object'}},
                {'name': 'a' * 80, 'description': 'very long tool name', 'input_schema': {'type': 'object'}},
            ],
            'stream': True,
        }
        parsed = protocols.anthropic.parse(body, headers={'x-session-id': 's1'})
        self.assertEqual(parsed['model'], 'claude-opus-5-5')
        self.assertEqual(parsed['effort'], 'high')
        self.assertEqual(parsed['session_key'], 'hdr:s1')
        self.assertEqual(len(parsed['tools']), 2)
        for t in parsed['tools']:
            self.assertLessEqual(len(claude_rpc.MCP_TOOL_PREFIX + t['wire_name']), 64)
        self.assertEqual(parsed['tool_maps']['wire_to_orig'][parsed['tools'][1]['wire_name']], 'a' * 80)

    def test_responses_and_chat_parse(self):
        r_body = {
            'model': 'claude-sonnet-5-5',
            'instructions': 'Sys',
            'reasoning': {'effort': 'medium'},
            'input': [{'type': 'message', 'role': 'user', 'content': 'hello'}],
            'tools': [{'type': 'namespace', 'name': 'web', 'tools': [
                {'type': 'function', 'name': 'run', 'parameters': {'type': 'object'}},
            ]}],
        }
        rp = protocols.openai_responses.parse(r_body)
        self.assertEqual(rp['effort'], 'medium')
        self.assertEqual(rp['tools'][0]['orig_name'], 'web.run')

        c_body = {
            'model': 'claude-sonnet-5-5',
            'messages': [{'role': 'system', 'content': 'Sys'}, {'role': 'user', 'content': 'hello'}],
            'tools': [{'type': 'function', 'function': {'name': 'lookup', 'parameters': {'type': 'object'}}}],
        }
        cp = protocols.openai_chat.parse(c_body)
        self.assertEqual(cp['protocol'], 'openai_chat')
        self.assertEqual(cp['tools'][0]['orig_name'], 'lookup')


class TestClaudeGatewayEndToEnd(unittest.TestCase):
    def setUp(self):
        if os.name == 'nt':
            self.skipTest('Unix sockets & bash wrapper require Linux/POSIX')
        self.tmp = tempfile.TemporaryDirectory(prefix='clgw-test-')
        self.base = Path(self.tmp.name)
        self.fake_bin = _make_fake_wrapper(self.base)
        self._old_bin = os.environ.get('CLGW_CLAUDE_BIN')
        os.environ['CLGW_CLAUDE_BIN'] = self.fake_bin

    def tearDown(self):
        if self._old_bin is None:
            os.environ.pop('CLGW_CLAUDE_BIN', None)
        else:
            os.environ['CLGW_CLAUDE_BIN'] = self._old_bin
        self.tmp.cleanup()

    def test_full_lifecycle_parked_parallel_tools_and_3tier_cache(self):
        async def _run():
            env_sock_path = self.base / 'env.sock'
            egress_sock_path = self.base / 'egress.sock'
            daemon = envd.EnvDaemon(
                'test-01',
                home_dir=self.base / 'home',
                work_dir=self.base / 'work',
                tmp_dir=self.base / 'tmp',
                sock_path=env_sock_path,
                egress_path=egress_sock_path,
                max_workers=2,
                relay_http=_free_port(),
                relay_socks=_free_port(),
                skip_isolation=True,
            )
            await daemon.start()
            gw_port = _free_port()
            cfg = {
                'listen': '127.0.0.1:%d' % gw_port,
                'api_keys': ['sk-test-key'],
                'strategy': 'sticky',
                'queue_seconds': 30,
                'request_seconds': 60,
                'cooldown_seconds': 60,
                'environments': {'test-01': {'socket': str(env_sock_path), 'max_workers': 2, 'enabled': True}},
            }
            loop = asyncio.get_running_loop()
            gw = gateway.Gateway(cfg, loop, registry_loader=lambda: {'envs': {}})
            gw.start_http()

            def http_post(path, payload, stream=False):
                req = urllib.request.Request(
                    'http://127.0.0.1:%d%s' % (gw_port, path),
                    data=json.dumps(payload).encode('utf-8'),
                    headers={'Content-Type': 'application/json', 'x-api-key': 'sk-test-key'},
                    method='POST',
                )
                with urllib.request.urlopen(req, timeout=30) as resp:
                    raw = resp.read().decode('utf-8')
                    return resp.status, raw if stream else json.loads(raw)

            def http_get(path, auth=True):
                hdrs = {'Authorization': 'Bearer sk-test-key'} if auth else {}
                req = urllib.request.Request('http://127.0.0.1:%d%s' % (gw_port, path), headers=hdrs)
                with urllib.request.urlopen(req, timeout=15) as resp:
                    return resp.status, json.loads(resp.read().decode('utf-8'))

            try:
                # 1. Health & auth checks
                st, health = await asyncio.to_thread(http_get, '/health', False)
                self.assertEqual(st, 200)
                self.assertTrue(health['ok'])
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    await asyncio.to_thread(http_get, '/admin/status', False)
                self.assertEqual(ctx.exception.code, 401)

                # 2. Anthropic Messages: Parallel identical-arg tool calls -> can_use_tool park -> MCP resume!
                tools = [{'name': 'exec_command', 'description': 'run cmd', 'input_schema': {'type': 'object'}}]
                t1_body = {
                    'model': 'claude-sonnet-5-5',
                    'system': 'Be concise.',
                    'messages': [{'role': 'user', 'content': 'TRIGGER_PARALLEL_TOOLS'}],
                    'tools': tools,
                    'metadata': {'user_id': '{"session_id":"par-1"}'},
                }
                st, r1 = await asyncio.to_thread(http_post, '/v1/messages', t1_body)
                self.assertEqual(st, 200)
                self.assertEqual(r1['stop_reason'], 'tool_use')
                tblocks = [b for b in r1['content'] if b['type'] == 'tool_use']
                self.assertEqual(len(tblocks), 2)
                self.assertEqual(tblocks[0]['name'], 'exec_command')
                self.assertEqual(tblocks[1]['name'], 'exec_command')
                self.assertEqual(tblocks[0]['id'], 'toolu_p1')
                self.assertEqual(tblocks[1]['id'], 'toolu_p2')

                # Turn 2: deliver distinct tool_results for both identical-arg calls in the same warm process!
                t2_body = {
                    'model': 'claude-sonnet-5-5',
                    'system': 'Be concise.',
                    'tools': tools,
                    'metadata': {'user_id': '{"session_id":"par-1"}'},
                    'messages': [
                        {'role': 'user', 'content': 'TRIGGER_PARALLEL_TOOLS'},
                        {'role': 'assistant', 'content': r1['content']},
                        {'role': 'user', 'content': [
                            {'type': 'tool_result', 'tool_use_id': 'toolu_p1', 'content': 'RES_ONE'},
                            {'type': 'tool_result', 'tool_use_id': 'toolu_p2', 'content': 'RES_TWO'},
                        ]},
                    ],
                }
                st, r2 = await asyncio.to_thread(http_post, '/v1/messages', t2_body)
                self.assertEqual(st, 200)
                self.assertEqual(r2['stop_reason'], 'end_turn')
                texts = [b['text'] for b in r2['content'] if b['type'] == 'text']
                self.assertEqual(texts[0], 'parallel:toolu_p1=RES_ONE;toolu_p2=RES_TWO')
                thinks = [b for b in r2['content'] if b['type'] == 'thinking']
                self.assertTrue(thinks and thinks[0].get('signature', '').startswith('sig_real_'))
                self.assertEqual(r2['usage']['cache_read_input_tokens'], 500)

                # 3. Tier 1b warm continuation + live model switch + live effort switch + live tool update!
                tools_v2 = tools + [{'name': 'read_file', 'description': 'read', 'input_schema': {'type': 'object'}}]
                t3_body = {
                    'model': 'claude-opus-5-5-high',
                    'system': 'Be concise.',
                    'tools': tools_v2,
                    'metadata': {'user_id': '{"session_id":"par-1"}'},
                    'messages': t2_body['messages'] + [
                        {'role': 'assistant', 'content': r2['content']},
                        {'role': 'user', 'content': 'ECHO_STATE'},
                    ],
                }
                st, r3 = await asyncio.to_thread(http_post, '/v1/messages', t3_body)
                self.assertEqual(st, 200)
                txt3 = [b['text'] for b in r3['content'] if b['type'] == 'text'][0]
                self.assertIn('model=claude-opus-5-5', txt3)
                self.assertIn('effort=high', txt3)
                self.assertIn('read_file', txt3)
                self.assertIn('fork=0', txt3)

                # 4. Tier 2b: Fork from turn 2 (rollback/retry branch) -> uses `--resume --fork-session --resume-session-at`!
                t_fork_body = {
                    'model': 'claude-sonnet-5-5',
                    'system': 'Be concise.',
                    'tools': tools,
                    'metadata': {'user_id': '{"session_id":"par-1"}'},
                    'messages': t2_body['messages'] + [
                        {'role': 'assistant', 'content': r2['content']},
                        {'role': 'user', 'content': 'ECHO_STATE branch_b'},
                    ],
                }
                st, r_fork = await asyncio.to_thread(http_post, '/v1/messages', t_fork_body)
                self.assertEqual(st, 200)
                txt_fork = [b['text'] for b in r_fork['content'] if b['type'] == 'text'][0]
                self.assertIn('fork=1', txt_fork)
                self.assertIn('at=au_', txt_fork)
                self.assertGreaterEqual(r_fork['usage']['cache_read_input_tokens'], 400)

                # 5. Built-in tool fail-closed denial test
                st, r_deny = await asyncio.to_thread(http_post, '/v1/messages', {
                    'model': 'claude-sonnet-5-5',
                    'messages': [{'role': 'user', 'content': 'TRIGGER_BUILTIN_BASH'}],
                })
                self.assertEqual(st, 200)
                txt_deny = [b['text'] for b in r_deny['content'] if b['type'] == 'text'][0]
                self.assertEqual(txt_deny, 'builtin_behavior=deny')

                # 6. Native Anthropic SSE streaming + OpenAI Responses SSE + OpenAI Chat SSE + count_tokens
                st, sse_anth = await asyncio.to_thread(http_post, '/v1/messages', {
                    'model': 'claude-sonnet-5-5',
                    'stream': True,
                    'messages': [{'role': 'user', 'content': 'hello sse'}],
                }, True)
                self.assertEqual(st, 200)
                self.assertIn('event: message_start', sse_anth)
                self.assertIn('signature_delta', sse_anth)
                self.assertIn('event: message_stop', sse_anth)

                st, ct = await asyncio.to_thread(http_post, '/v1/messages/count_tokens', {
                    'model': 'claude-sonnet-5-5',
                    'messages': [{'role': 'user', 'content': 'hello world'}],
                })
                self.assertEqual(st, 200)
                self.assertGreater(ct['input_tokens'], 0)

                st, sse_resp = await asyncio.to_thread(http_post, '/v1/responses', {
                    'model': 'claude-sonnet-5-5',
                    'stream': True,
                    'input': [{'type': 'message', 'role': 'user', 'content': 'hello responses'}],
                }, True)
                self.assertEqual(st, 200)
                self.assertIn('event: response.created', sse_resp)
                self.assertIn('event: response.output_text.delta', sse_resp)
                self.assertIn('event: response.completed', sse_resp)

                st, sse_chat = await asyncio.to_thread(http_post, '/v1/chat/completions', {
                    'model': 'claude-sonnet-5-5',
                    'stream': True,
                    'messages': [{'role': 'user', 'content': 'hello chat'}],
                }, True)
                self.assertEqual(st, 200)
                self.assertIn('chat.completion.chunk', sse_chat)
                self.assertIn('data: [DONE]', sse_chat)

                # 7. Rate-limit snapshot surfaced on /admin/status and /v1/models
                st, status_doc = await asyncio.to_thread(http_get, '/admin/status', True)
                self.assertEqual(st, 200)
                rl = status_doc['environments'][0]['rate_limits']
                self.assertIn('five_hour', rl)
                self.assertAlmostEqual(rl['five_hour']['utilization'], 0.12)

                st, models_doc = await asyncio.to_thread(http_get, '/v1/models', True)
                self.assertEqual(st, 200)
                ids = [m['id'] for m in models_doc['data']]
                self.assertIn('claude-opus-5-5', ids)
            finally:
                gw.stop()
                await daemon.stop()

        asyncio.run(_run())


if __name__ == '__main__':
    unittest.main()
