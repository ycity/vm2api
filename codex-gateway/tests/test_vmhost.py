#!/usr/bin/env python3
"""vm2api Codex ABI 2 shared-kernel integration & live JS client contract tests."""
import asyncio
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, os.environ.get('CGW_SRC') or str(HERE.parent / 'src'))

os.environ['CGW_TEST_MODE'] = '1'
os.environ['CGW_CODEX_BIN'] = str(HERE / 'fake_codex.py')
os.environ['CGW_CODEX_CMD'] = '%s -I -B %s' % (sys.executable, HERE / 'fake_codex.py')

from cgw import egress, envd, gateway, vmcheck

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


class _Unix(http.client.HTTPConnection):
    def __init__(self, path, timeout=30):
        super().__init__('localhost', timeout=timeout)
        self.target = str(path)

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self.target)


def uds_call(sock_path, method, path, body=None, token=None):
    c = _Unix(sock_path, 30)
    hdrs = {'Content-Type': 'application/json'}
    if token is not None:
        hdrs['x-kin-internal-token'] = token
    try:
        c.request(method, path, body=json.dumps(body).encode('utf-8') if body is not None else None, headers=hdrs)
        r = c.getresponse()
        raw = r.read()
        rh = {k.lower(): v for k, v in r.getheaders()}
        try:
            parsed = json.loads(raw.decode('utf-8')) if raw else None
        except ValueError:
            parsed = raw.decode('utf-8', 'replace')
        return r.status, parsed, rh
    finally:
        c.close()


async def main():
    tmp = Path(tempfile.mkdtemp(prefix='cgw-vmhost-test-'))
    try:
        eg_sock = tmp / 'egress.sock'
        env_sock = tmp / 'env.sock'
        px_file = tmp / 'proxy.url'
        px_file.write_text('direct://\n', encoding='utf-8')
        eg = egress.EgressServer(eg_sock, px_file, allowed_uid=os.getuid())
        await eg.start()

        daemon = envd.Daemon('slot-a', sock_path=env_sock, egress_path=eg_sock, home_dir=tmp / 'h',
                             tmp_dir=tmp / 't', work_dir=tmp / 'w', http_port=free_port(),
                             socks_port=free_port(), test_mode=True)
        dtask = asyncio.create_task(daemon.serve())
        for _ in range(50):
            if env_sock.exists():
                break
            await asyncio.sleep(0.05)

        # Fake hostadmin mapping every created env name to our running test envd socket
        fake_auth = {}
        fake_envs = {}

        def fake_admin(op, fields):
            name = fields.get('name', '')
            if op == 'create':
                fake_envs[name] = {
                    'socket': str(env_sock),
                    'max_workers': fields.get('max_workers', 2),
                    'memory_max': fields.get('memory_max'),
                    'cpu_quota': fields.get('cpu_quota'),
                    'enabled': fields.get('enabled', True),
                }
                return fake_envs[name]
            if op == 'update':
                cur = fake_envs.setdefault(name, {'socket': str(env_sock), 'max_workers': 2, 'enabled': True})
                if fields.get('max_workers') is not None:
                    cur['max_workers'] = fields['max_workers']
                if fields.get('memory_max') is not None:
                    cur['memory_max'] = fields['memory_max']
                if fields.get('cpu_quota') is not None:
                    cur['cpu_quota'] = fields['cpu_quota']
                if fields.get('enabled') is not None:
                    cur['enabled'] = fields['enabled']
                return cur
            if op == 'remove':
                fake_envs.pop(name, None)
                fake_auth.pop(name, None)
                return {'removed': True}
            if op == 'write_auth':
                cred = fields.get('credential') or {}
                fake_auth[name] = {'present': True, 'email': cred.get('email') or 'tester@example.com', 'plan_type': 'pro'}
                daemon.codex_dir.mkdir(parents=True, exist_ok=True)
                (daemon.codex_dir / 'auth.json').write_text(json.dumps({
                    'auth_mode': 'chatgpt',
                    'OPENAI_API_KEY': None,
                    'tokens': {
                        'access_token': cred.get('access_token') or '',
                        'refresh_token': cred.get('refresh_token') or '',
                        'id_token': cred.get('id_token') or '',
                        'account_id': cred.get('chatgpt_account_id') or cred.get('account_id') or 'acct-test-1',
                    },
                }), encoding='utf-8')
                return fake_auth[name]
            if op == 'read_auth_meta':
                return fake_auth.get(name, {'present': False, 'email': None, 'plan_type': None})
            return {'ok': True}

        vm_dir = tmp / 'vm2api'
        vm_dir.mkdir()
        vm_sock = vm_dir / 'codex-shared-kernel.sock'
        vm_tok = vm_dir / 'codex-shared-kernel.token'
        vm_state = vm_dir / 'state.json'
        # Pre-seed a stale .bin stamp to confirm VmHost removes it on start
        vm_bin = vm_dir / 'codex-shared-kernel.bin'
        vm_bin.write_text('stale-digest\n', encoding='utf-8')

        cfg = {
            'listen': '127.0.0.1:%d' % free_port(),
            'api_keys': ['k1'],
            'environments': {},
        }
        gw = gateway.Gateway(cfg, asyncio.get_running_loop(),
                             registry_loader=lambda: {'envs': {}})
        # Also inject dynamic socket lookup from fake_envs
        orig_sync = gw.sync_pool
        def sync_with_fake():
            cfg['environments'] = dict(fake_envs)
            orig_sync()
        gw.sync_pool = sync_with_fake
        gw.start_vmhost(socket_path=vm_sock, token_path=vm_tok, state_path=vm_state,
                        bin_stamp_path=vm_bin, admin_fn=fake_admin)

        loop = asyncio.get_running_loop()
        tok = vm_tok.read_text(encoding='utf-8').strip()

        try:
            check(not vm_bin.exists(), 'stale codex-shared-kernel.bin removed on startup')

            # 1. Auth rejected without valid token
            st, _, _ = await loop.run_in_executor(None, uds_call, vm_sock, 'GET', '/internal/health', None, 'bad')
            check(st == 401, 'ABI 2 rejects invalid x-kin-internal-token')

            # 2. Health & Describe
            st, h, _ = await loop.run_in_executor(None, uds_call, vm_sock, 'GET', '/internal/health', None, tok)
            check(st == 200 and h['abi'] == 2 and h['registry_state'] == 'empty', 'GET /internal/health reports ABI 2 empty')
            st, d, _ = await loop.run_in_executor(None, uds_call, vm_sock, 'GET', '/internal/v1/describe', None, tok)
            check(st == 200 and 'multi_account' in d['capabilities'] and 'uds_packed_v1' not in d['capabilities'],
                  'GET /internal/v1/describe advertises multi_account (no packed)')

            # 3. PUT before reconcile -> 503 registry_not_ready
            st, err, _ = await loop.run_in_executor(None, uds_call, vm_sock, 'PUT', '/internal/v1/accounts/gpt-01',
                                                    {'env_generation': 1, 'enabled': True}, tok)
            check(st == 503 and err['error']['code'] == 'registry_not_ready', 'PUT before reconcile returns 503 registry_not_ready')

            # 4. Reconcile & list
            st, rec, _ = await loop.run_in_executor(None, uds_call, vm_sock, 'POST', '/internal/v1/accounts/reconcile',
                                                    {'accounts': [{'ref': 'gpt-01', 'env_generation': 1, 'enabled': True, 'proxy_url': '', 'proxy_required': False}]}, tok)
            check(st == 200 and rec['registry_state'] == 'ready' and rec['accounts'] == 1, 'POST /reconcile transitions to ready')

            # Reconcile CAS conflict
            st, err, _ = await loop.run_in_executor(None, uds_call, vm_sock, 'POST', '/internal/v1/accounts/reconcile',
                                                    {'accounts': [], 'expected_registry_revision': '999'}, tok)
            check(st == 409 and err['error']['code'] == 'generation_conflict', 'reconcile enforces expected_registry_revision CAS')

            # 5. Account health (missing cred -> credential_generation is null) + import credential + CAS conflict
            st, ah, _ = await loop.run_in_executor(None, uds_call, vm_sock, 'GET', '/internal/v1/accounts/gpt-01/health', None, tok)
            check(st == 200 and ah['credential_generation'] is None and ah['credential'] == 'missing',
                  'GET /accounts/:ref/health returns HTTP 200 with credential_generation: null before import', ah)

            st, imp, _ = await loop.run_in_executor(None, uds_call, vm_sock, 'PUT', '/internal/v1/accounts/gpt-01/credential',
                                                    {'env_generation': 1, 'expected_credential_generation': 0,
                                                     'credential': {'access_token': 'at1', 'refresh_token': 'rt1'}}, tok)
            check(st == 200 and imp['credential_generation'] == 1, 'PUT /credential imports into isolated env')

            st, err, _ = await loop.run_in_executor(None, uds_call, vm_sock, 'PUT', '/internal/v1/accounts/gpt-01/credential',
                                                    {'env_generation': 1, 'expected_credential_generation': 0,
                                                     'credential': {'access_token': 'at2', 'refresh_token': 'rt2'}}, tok)
            check(st == 409 and err['error']['code'] == 'generation_conflict', 'PUT /credential enforces CAS')

            # 6. Ops: refresh, usage, reset_credits, consume_credit, models, search, unsupported images -> 501
            st, ref_res, _ = await loop.run_in_executor(None, uds_call, vm_sock, 'POST', '/internal/v1/accounts/gpt-01/ops/refresh',
                                                        {'env_generation': 1}, tok)
            check(st == 200 and ref_res['email'] == 'tester@example.com', 'POST /ops/refresh queries codex CLI')

            st, us, uh = await loop.run_in_executor(None, uds_call, vm_sock, 'POST', '/internal/v1/accounts/gpt-01/ops/usage',
                                                    {'env_generation': 1}, tok)
            check(st == 200 and us['rate_limit']['primary_window']['used_percent'] == 18 and uh.get('x-codex-primary-used-percent') == '18',
                  'POST /ops/usage returns /wham/usage + x-codex headers')

            st, rc, _ = await loop.run_in_executor(None, uds_call, vm_sock, 'POST', '/internal/v1/accounts/gpt-01/ops/reset_credits',
                                                   {'env_generation': 1}, tok)
            check(st == 200 and rc['available_count'] == 1, 'POST /ops/reset_credits returns available credits')

            st, cc, _ = await loop.run_in_executor(None, uds_call, vm_sock, 'POST', '/internal/v1/accounts/gpt-01/ops/consume_credit',
                                                   {'env_generation': 1, 'body': {'redeem_request_id': 'req-uuid-1'}}, tok)
            check(st == 200 and cc['code'] == 'reset' and cc['windows_reset'] == 1, 'POST /ops/consume_credit succeeds')

            st, md, _ = await loop.run_in_executor(None, uds_call, vm_sock, 'POST', '/internal/v1/accounts/gpt-01/ops/models',
                                                   {'env_generation': 1}, tok)
            check(st == 200 and any(m['slug'] == 'gpt-5.4' for m in md['models']), 'POST /ops/models returns catalog')

            # Mock upstream for /ops/search (isolated inside envd using test_mode CGW_SEARCH_UPSTREAM_URL)
            search_seen = []

            class _MockSearch(BaseHTTPRequestHandler):
                def log_message(self, _fmt, *_args):
                    pass

                def do_POST(self):
                    raw = self.rfile.read(int(self.headers.get('Content-Length') or 0))
                    body_obj = json.loads(raw.decode('utf-8'))
                    hdrs = {k.lower(): v for k, v in self.headers.items()}
                    search_seen.append((self.path, body_obj, hdrs))
                    mode = body_obj.get('_mock_mode')
                    if mode == '429':
                        out = json.dumps({'error': {'code': 'rate_limit_exceeded', 'message': 'slow down'}}).encode()
                        self.send_response(429)
                        self.send_header('Content-Type', 'application/json')
                        self.send_header('Retry-After', '9')
                        self.send_header('Content-Length', str(len(out)))
                        self.end_headers()
                        self.wfile.write(out)
                        return
                    if mode == '401_revoked':
                        out = json.dumps({'error': {'code': 'token_revoked', 'message': 'Encountered invalidated oauth token'}}).encode()
                        self.send_response(401)
                        self.send_header('Content-Type', 'application/json')
                        self.send_header('Content-Length', str(len(out)))
                        self.end_headers()
                        self.wfile.write(out)
                        return
                    out = json.dumps({
                        'output': 'Result for test query',
                        'encrypted_output': 'gAAAAAB_mock_enc',
                        'results': [{'type': 'text_result', 'url': 'https://example.com', 'title': 'Example'}],
                    }).encode()
                    self.send_response(200)
                    self.send_header('Content-Type', 'application/json')
                    self.send_header('x-request-id', 'req_mock_search_1')
                    self.send_header('Content-Length', str(len(out)))
                    self.end_headers()
                    self.wfile.write(out)

            mock_srv = ThreadingHTTPServer(('127.0.0.1', 0), _MockSearch)
            threading.Thread(target=mock_srv.serve_forever, daemon=True).start()
            os.environ['CGW_SEARCH_UPSTREAM_URL'] = 'http://127.0.0.1:%d/backend-api/codex/alpha/search' % mock_srv.server_port
            try:
                st, srch, sh = await loop.run_in_executor(
                    None, uds_call, vm_sock, 'POST', '/internal/v1/accounts/gpt-01/ops/search',
                    {'env_generation': 1,
                     'headers': {'x-codex-turn-metadata': '{"turn":1}', 'authorization': 'Bearer SPOOFED'},
                     'body': {'id': 's1', 'model': 'gpt-5.6-luna', 'commands': {'search_query': [{'q': 'hello'}]}}}, tok)
                check(st == 200 and srch.get('encrypted_output') == 'gAAAAAB_mock_enc'
                      and sh.get('x-kin-upstream-sent') == '1'
                      and sh.get('x-codex-upstream-transport') == 'ws'
                      and sh.get('x-request-id') == 'req_mock_search_1'
                      and search_seen[-1][0] == '/backend-api/codex/alpha/search'
                      and search_seen[-1][2].get('authorization') == 'Bearer at1'
                      and search_seen[-1][2].get('chatgpt-account-id') == 'acct-test-1'
                      and search_seen[-1][2].get('originator') == 'codex_cli_rs'
                      and search_seen[-1][2].get('x-codex-turn-metadata') == '{"turn":1}',
                      'POST /ops/search forwards via isolated env with official headers and returns JSON', (st, srch, sh))

                st, srch429, sh429 = await loop.run_in_executor(
                    None, uds_call, vm_sock, 'POST', '/internal/v1/accounts/gpt-01/ops/search',
                    {'env_generation': 1, 'body': {'id': 's2', 'model': 'gpt-5.6-luna', '_mock_mode': '429'}}, tok)
                check(st == 429 and sh429.get('retry-after') == '9' and sh429.get('x-kin-upstream-sent') == '1',
                      'POST /ops/search preserves 429 and Retry-After header', (st, srch429, sh429))

                st, srch401, sh401 = await loop.run_in_executor(
                    None, uds_call, vm_sock, 'POST', '/internal/v1/accounts/gpt-01/ops/search',
                    {'env_generation': 1, 'body': {'id': 's3', 'model': 'gpt-5.6-luna', '_mock_mode': '401_revoked'}}, tok)
                check(st == 401 and sh401.get('x-kin-upstream-sent') == '1',
                      'POST /ops/search surfaces 401 revoked', (st, srch401, sh401))
                # Clear reauth_required via refresh so subsequent tests keep slot ready
                await loop.run_in_executor(None, uds_call, vm_sock, 'POST', '/internal/v1/accounts/gpt-01/ops/refresh',
                                           {'env_generation': 1}, tok)
            finally:
                os.environ.pop('CGW_SEARCH_UPSTREAM_URL', None)
                mock_srv.shutdown()
                mock_srv.server_close()

            st, img, ih = await loop.run_in_executor(None, uds_call, vm_sock, 'POST', '/internal/v1/accounts/gpt-01/ops/images_generate',
                                                     {'env_generation': 1, 'body': {'prompt': 'x'}}, tok)
            check(st == 501 and ih.get('x-kin-upstream-sent') == '0', 'POST /ops/images_generate still returns clean 501')

            # 7. Responses streaming + generation mismatch safety + pre-stream 401/429 error status
            st, bad_gen, bh = await loop.run_in_executor(None, uds_call, vm_sock, 'POST', '/internal/v1/codex/responses', {
                'request_id': 'r_gen', 'account': {'ref': 'gpt-01', 'env_generation': 99},
                'body': {'model': 'gpt-5.4', 'input': 'hi', 'stream': True}, 'stream': True,
            }, tok)
            check(st == 409 and bad_gen['error']['code'] == 'account_generation_mismatch' and bh.get('x-kin-upstream-sent') == '0',
                  'POST /codex/responses 409 generation mismatch guarantees x-kin-upstream-sent: 0')

            st, sse_body, rh = await loop.run_in_executor(None, uds_call, vm_sock, 'POST', '/internal/v1/codex/responses', {
                'request_id': 'r_ok', 'account': {'ref': 'gpt-01', 'env_generation': 1},
                'body': {'model': 'gpt-5.4', 'input': 'Hello vm2api', 'stream': True}, 'stream': True,
            }, tok)
            check(st == 200 and rh.get('x-kin-upstream-sent') == '1'
                  and rh.get('x-codex-upstream-transport') == 'ws'
                  and 'x-codex-transport' not in rh
                  and 'event: response.completed' in str(sse_body),
                  'POST /codex/responses streams OpenAI Responses SSE with x-codex-upstream-transport: ws', rh)

            st, json_body, jh = await loop.run_in_executor(None, uds_call, vm_sock, 'POST', '/internal/v1/codex/responses', {
                'request_id': 'r_ok_json', 'account': {'ref': 'gpt-01', 'env_generation': 1},
                'body': {'model': 'gpt-5.4', 'input': 'Hello non-stream', 'stream': False}, 'stream': False,
            }, tok)
            check(st == 200 and jh.get('x-kin-upstream-sent') == '1'
                  and jh.get('x-codex-upstream-transport') == 'ws'
                  and 'x-codex-transport' not in jh
                  and isinstance(json_body, dict) and json_body.get('status') == 'completed',
                  'POST /codex/responses non-stream returns JSON with x-codex-upstream-transport: ws', (st, jh))

            st, err_401, _ = await loop.run_in_executor(None, uds_call, vm_sock, 'POST', '/internal/v1/codex/responses', {
                'request_id': 'r_401', 'account': {'ref': 'gpt-01', 'env_generation': 1},
                'body': {'model': 'gpt-5.4', 'input': '__ERR_401__', 'stream': True}, 'stream': True,
            }, tok)
            check(st == 401 and err_401['error']['code'] == 'reauth_required', 'pre-stream 401 surfaces reauth_required JSON')

            # 8. Interrupt (204) & Cancel (200) & Delete (200)
            st, _, _ = await loop.run_in_executor(None, uds_call, vm_sock, 'POST', '/internal/v1/interrupt',
                                                  {'request_id': 'none', 'response_id': 'none'}, tok)
            check(st == 204, 'POST /internal/v1/interrupt returns 204')

            st, _, _ = await loop.run_in_executor(None, uds_call, vm_sock, 'DELETE', '/internal/v1/accounts/gpt-01?force=1',
                                                  {'env_generation': 1}, tok)
            check(st == 200, 'DELETE /internal/v1/accounts/:ref tears down env')

            # Re-registering the same ref after DELETE (panel STOP -> START) must succeed cleanly!
            st, rereg, _ = await loop.run_in_executor(None, uds_call, vm_sock, 'PUT', '/internal/v1/accounts/gpt-01',
                                                      {'env_generation': 1, 'expected_env_generation': 0, 'enabled': True,
                                                       'proxy_url': '', 'proxy_required': False}, tok)
            check(st == 201 and rereg.get('env_generation') == 1, 'PUT after DELETE (STOP -> START) re-creates env cleanly', rereg)

            # vm2api.min_workers / memory_max / cpu_quota floor & forward on upsert and reconcile
            cfg['vm2api'] = {'enabled': True, 'min_workers': 20, 'memory_max': '6G', 'cpu_quota': '300%'}
            try:
                st, up, _ = await loop.run_in_executor(None, uds_call, vm_sock, 'PUT', '/internal/v1/accounts/gpt-01',
                                                       {'env_generation': 2, 'expected_env_generation': 1, 'enabled': True,
                                                        'proxy_url': '', 'proxy_required': False, 'max_concurrency': 8}, tok)
                check(st == 200 and fake_envs['gpt-01']['max_workers'] == 20
                      and fake_envs['gpt-01']['memory_max'] == '6G' and fake_envs['gpt-01']['cpu_quota'] == '300%',
                      'vm2api.min_workers floors ABI 2 max_concurrency (8 -> 20) and forwards memory_max/cpu_quota',
                      fake_envs.get('gpt-01'))
                st, up2, _ = await loop.run_in_executor(None, uds_call, vm_sock, 'PUT', '/internal/v1/accounts/gpt-01',
                                                        {'env_generation': 3, 'expected_env_generation': 2, 'enabled': True,
                                                         'proxy_url': '', 'proxy_required': False, 'max_concurrency': 24}, tok)
                check(st == 200 and fake_envs['gpt-01']['max_workers'] == 24,
                      'ABI 2 max_concurrency above min_workers (24 > 20) is honoured', fake_envs.get('gpt-01'))
            finally:
                cfg.pop('vm2api', None)

            st, _, _ = await loop.run_in_executor(None, uds_call, vm_sock, 'DELETE', '/internal/v1/accounts/gpt-01?force=1',
                                                  {'env_generation': 3}, tok)
            check(st == 200, 'second DELETE cleans up re-created env')

            # 9. REAL vm2api JS client contract probe (if CGW_VM2API_SRC is supplied)
            vm2api_src = os.environ.get('CGW_VM2API_SRC')
            if vm2api_src and Path(vm2api_src).is_dir():
                facts, err = await loop.run_in_executor(
                    None, lambda: vmcheck.measure(source=vm2api_src, live=vm_sock, token=vm_tok))
                check(err is None and facts is not None, 'real vm2api codex-kernel-client.mjs contract probe ran', err)
                if facts:
                    for key, expected in vmcheck.EXPECTED_PROBE.items():
                        got, ok = vmcheck._at(facts, key)
                        check(ok and got == expected, 'vm2api probe fact %s' % key, got)
                    live = facts.get('live') or {}
                    for k, v in sorted(live.items()):
                        check(v is True, 'real vm2api live ABI 2 check: %s' % k, v)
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
