#!/usr/bin/env python3
"""Direct HTTP API tests for codex-gateway (Responses, Chat Completions, Anthropic, Models, Auth)."""
import asyncio
import json
import os
import shutil
import socket
import sys
import tempfile
import threading
import urllib.error
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, os.environ.get('CGW_SRC') or str(HERE.parent / 'src'))

os.environ['CGW_TEST_MODE'] = '1'
os.environ['CGW_CODEX_BIN'] = str(HERE / 'fake_codex.py')
os.environ['CGW_CODEX_CMD'] = '%s -I -B %s' % (sys.executable, HERE / 'fake_codex.py')

from cgw import egress, envd, gateway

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


def http_req(url, method='GET', body=None, key='test-key-123'):
    headers = {'Content-Type': 'application/json'}
    if key:
        headers['Authorization'] = 'Bearer ' + key
    data = json.dumps(body).encode('utf-8') if body is not None else None
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.status, resp.read().decode('utf-8')
    except urllib.error.HTTPError as err:
        return err.code, err.read().decode('utf-8', 'replace')


async def main():
    tmp = Path(tempfile.mkdtemp(prefix='cgw-gw-test-'))
    try:
        eg_sock = tmp / 'egress.sock'
        env_sock = tmp / 'env.sock'
        px_file = tmp / 'proxy.url'
        px_file.write_text('direct://\n', encoding='utf-8')
        eg = egress.EgressServer(eg_sock, px_file, allowed_uid=os.getuid())
        await eg.start()

        daemon = envd.Daemon('e1', sock_path=env_sock, egress_path=eg_sock, home_dir=tmp / 'h',
                             tmp_dir=tmp / 't', work_dir=tmp / 'w', http_port=free_port(),
                             socks_port=free_port(), test_mode=True)
        dtask = asyncio.create_task(daemon.serve())
        for _ in range(50):
            if env_sock.exists():
                break
            await asyncio.sleep(0.05)

        gw_port = free_port()
        cfg = {
            'listen': '127.0.0.1:%d' % gw_port,
            'api_keys': ['test-key-123'],
            'environments': {'e1': {'socket': str(env_sock), 'max_workers': 2, 'enabled': True}},
            'vm2api': {'enabled': False},
        }
        gw = gateway.Gateway(cfg, asyncio.get_running_loop(), registry_loader=lambda: {'envs': {}})
        gw.start_http()
        base = 'http://127.0.0.1:%d' % gw_port
        loop = asyncio.get_running_loop()

        try:
            st, raw = await loop.run_in_executor(None, http_req, base + '/health', 'GET', None, None)
            check(st == 200 and json.loads(raw).get('ok') is True, 'GET /health without key')

            st, _ = await loop.run_in_executor(None, http_req, base + '/v1/models', 'GET', None, 'wrong')
            check(st == 401, 'GET /v1/models rejects wrong API key')

            st, raw = await loop.run_in_executor(None, http_req, base + '/v1/models')
            models = json.loads(raw).get('data') or []
            check(st == 200 and any(m.get('id') == 'gpt-5.4' for m in models), 'GET /v1/models returns catalog')

            # Responses JSON
            st, raw = await loop.run_in_executor(None, http_req, base + '/v1/responses', 'POST', {
                'model': 'gpt-5.4', 'input': 'Hello responses', 'stream': False,
            })
            doc = json.loads(raw)
            check(st == 200 and doc.get('status') == 'completed' and any(o.get('type') == 'message' for o in doc.get('output', [])),
                  'POST /v1/responses non-streaming', raw[:200])

            # Responses SSE + tool loop
            st, raw = await loop.run_in_executor(None, http_req, base + '/v1/responses', 'POST', {
                'model': 'gpt-5.4', 'stream': True, 'prompt_cache_key': 'gw_t1',
                'tools': [{'type': 'function', 'name': 'get_weather', 'parameters': {'type': 'object'}}],
                'input': [{'type': 'message', 'role': 'user', 'content': 'Run __TOOL_SINGLE__'}],
            })
            check(st == 200 and 'event: response.completed' in raw and 'call_weather_1' in raw,
                  'POST /v1/responses SSE tool_call', raw[:250])

            st, raw = await loop.run_in_executor(None, http_req, base + '/v1/responses', 'POST', {
                'model': 'gpt-5.4', 'stream': False, 'prompt_cache_key': 'gw_t1',
                'tools': [{'type': 'function', 'name': 'get_weather', 'parameters': {'type': 'object'}}],
                'input': [
                    {'type': 'message', 'role': 'user', 'content': 'Run __TOOL_SINGLE__'},
                    {'type': 'function_call', 'call_id': 'call_weather_1', 'name': 'get_weather', 'arguments': '{"city":"Tokyo"}'},
                    {'type': 'function_call_output', 'call_id': 'call_weather_1', 'output': 'Sunny 24C'},
                ],
            })
            doc2 = json.loads(raw)
            txt2 = ''.join(p.get('text', '') for o in doc2.get('output', []) if o.get('type') == 'message' for p in o.get('content', []))
            check(st == 200 and 'Sunny 24C' in txt2, 'POST /v1/responses resumes parked tool call', txt2)

            # OpenAI Chat Completions JSON + SSE
            st, raw = await loop.run_in_executor(None, http_req, base + '/v1/chat/completions', 'POST', {
                'model': 'gpt-5.4', 'messages': [{'role': 'user', 'content': 'Hi chat'}], 'stream': False,
            })
            check(st == 200 and 'fake-codex' in (json.loads(raw)['choices'][0]['message']['content'] or ''),
                  'POST /v1/chat/completions JSON')

            st, raw = await loop.run_in_executor(None, http_req, base + '/v1/chat/completions', 'POST', {
                'model': 'gpt-5.4', 'messages': [{'role': 'user', 'content': 'Hi stream chat'}], 'stream': True,
            })
            check(st == 200 and 'data: [DONE]' in raw and 'fake-codex' in raw, 'POST /v1/chat/completions SSE')

            # Anthropic Messages JSON + SSE
            st, raw = await loop.run_in_executor(None, http_req, base + '/v1/messages', 'POST', {
                'model': 'gpt-5.4', 'max_tokens': 100, 'messages': [{'role': 'user', 'content': 'Hi anthropic'}], 'stream': False,
            })
            check(st == 200 and json.loads(raw).get('type') == 'message', 'POST /v1/messages JSON')

            st, raw = await loop.run_in_executor(None, http_req, base + '/v1/messages', 'POST', {
                'model': 'gpt-5.4', 'max_tokens': 100, 'messages': [{'role': 'user', 'content': 'Hi anthropic sse'}], 'stream': True,
            })
            check(st == 200 and 'event: message_start' in raw and 'event: message_stop' in raw, 'POST /v1/messages SSE')
        finally:
            gw.stop()
            dtask.cancel()
            try:
                await dtask
            except asyncio.CancelledError:
                pass
            if eg.server:
                eg.server.close()
                await eg.server.wait_closed()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


asyncio.run(main())
print('\n%d passed, %d failed' % (passed, failed))
sys.exit(0 if failed == 0 else 1)
