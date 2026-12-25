"""vm2api Codex ABI 2 shared-kernel adapter (`codex-shared-kernel.sock`).

Implements the exact Unix-socket HTTP/1.1 ABI 2 protocol expected by unmodified `vm2api`
(`src/lib/transport/codex-kernel-client.mjs` and `codex-kernel-supervisor.mjs`), translating
every slot lifecycle, credential, quota, model-catalog, and `/internal/v1/codex/responses` call
into operations on isolated Linux environments driven by the official `codex app-server` CLI."""
import asyncio
import datetime
import functools
import hashlib
import hmac
import json
import os
import queue
import re
import secrets
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlsplit

from . import VERSION, rpc
from .api import ApiError, new_id
from .common import (ADMIN_SOCK, ENV_NAME_RE, GW_GROUP, MAX_WORKERS_LIMIT, VM2API_BIN_STAMP, VM2API_DIR,
                     VM2API_SOCK, VM2API_STATE, VM2API_TOKEN, atomic_write, check_ref, gid_of, load_json, log)
from .protocols import openai_responses

CAPABILITIES = ['multi_account', 'responses']
SUPPORTED_OPS = {'usage', 'accounts_check', 'profile_statistics', 'models', 'reset_credits',
                 'consume_credit', 'search', 'images_generate', 'images_edit'}


def _env_name_for_ref(ref, existing_names):
    """Map a vm2api slot ref to a valid isolated env name (`^[a-z][a-z0-9-]{0,23}$`)."""
    lower = ref.lower()
    if ENV_NAME_RE.match(lower) and lower not in existing_names:
        return lower
    digest = hashlib.sha256(ref.encode('utf-8')).hexdigest()[:12]
    return 's-' + digest


def _iso_from_epoch(val):
    if val is None:
        return None
    try:
        n = float(val)
    except (TypeError, ValueError):
        return str(val) if isinstance(val, str) and val.strip() else None
    if n <= 0:
        return None
    sec = n / 1000.0 if n > 1e11 else n
    return datetime.datetime.fromtimestamp(sec, tz=datetime.timezone.utc).replace(microsecond=0).isoformat().replace('+00:00', 'Z')


def _rate_window_to_wham(win, now_sec):
    if not isinstance(win, dict):
        return None
    used = win.get('usedPercent')
    if used is None:
        used = win.get('used_percent')
    mins = win.get('windowDurationMins')
    if mins is None:
        mins = win.get('window_duration_mins')
    resets_at = win.get('resetsAt')
    if resets_at is None:
        resets_at = win.get('reset_at')
    limit_sec = int(mins) * 60 if isinstance(mins, (int, float)) and mins > 0 else None
    reset_after = None
    if isinstance(resets_at, (int, float)) and resets_at > 0:
        r_sec = resets_at / 1000.0 if resets_at > 1e11 else resets_at
        reset_after = max(0, int(round(r_sec - now_sec)))
    return {
        'used_percent': int(used) if isinstance(used, (int, float)) else 0,
        'limit_window_seconds': limit_sec,
        'reset_after_seconds': reset_after,
        'reset_at': int(resets_at) if isinstance(resets_at, (int, float)) else None,
    }


def translate_rate_limits_to_wham(rl_resp, acct_resp=None):
    """Translate `account/rateLimits/read` + `account/read` into `/wham/usage` shape + headers."""
    rl_resp = rl_resp if isinstance(rl_resp, dict) else {}
    snap = rl_resp.get('rateLimits') if isinstance(rl_resp.get('rateLimits'), dict) else rl_resp
    acct = (acct_resp.get('account') if isinstance(acct_resp, dict) else None) or {}
    now_sec = time.time()

    primary = _rate_window_to_wham(snap.get('primary'), now_sec)
    secondary = _rate_window_to_wham(snap.get('secondary'), now_sec)
    limit_reached = bool(
        snap.get('rateLimitReachedType')
        or (primary and primary['used_percent'] >= 100)
        or (secondary and secondary['used_percent'] >= 100)
    )
    allowed = rl_resp.get('ordinaryUsageAllowed')
    if allowed is None:
        allowed = not limit_reached

    credits_in = snap.get('credits') if isinstance(snap.get('credits'), dict) else None
    credits_out = None
    if credits_in is not None:
        credits_out = {
            'has_credits': bool(credits_in.get('hasCredits')),
            'unlimited': bool(credits_in.get('unlimited')),
            'balance': credits_in.get('balance'),
        }

    rc_in = rl_resp.get('rateLimitResetCredits') if isinstance(rl_resp.get('rateLimitResetCredits'), dict) else None
    rc_out = {'available_count': 0, 'credits': []}
    if rc_in is not None:
        rows = []
        for row in (rc_in.get('credits') or []):
            if isinstance(row, dict):
                exp = row.get('expiresAt') or row.get('expires_at')
                if exp:
                    rows.append({
                        'expires_at': _iso_from_epoch(exp) if isinstance(exp, (int, float)) else str(exp),
                        'reset_type': 'codex_rate_limits',
                        'status': str(row.get('status') or 'available').lower(),
                    })
        rc_out = {
            'available_count': int(rc_in.get('availableCount') or 0),
            'credits': rows,
        }

    plan_type = snap.get('planType') or acct.get('planType') or None
    email = acct.get('email') or None
    payload = {
        'plan_type': plan_type,
        'email': email,
        'account_id': rl_resp.get('accountId'),
        'rate_limit': {
            'allowed': bool(allowed),
            'limit_reached': bool(limit_reached),
            'primary_window': primary,
            'secondary_window': secondary,
        },
        'credits': credits_out,
        'rate_limit_reset_credits': rc_out,
    }
    headers = rate_limit_headers(snap)
    return payload, headers, rc_out


def rate_limit_headers(snap):
    """Build `x-codex-*` rate-limit headers understood by `vm2api/src/lib/protocol/codex-usage.mjs`."""
    if not isinstance(snap, dict):
        return {}
    out = {}
    now_sec = time.time()
    for prefix, key in (('x-codex-primary', 'primary'), ('x-codex-secondary', 'secondary')):
        win = snap.get(key)
        if not isinstance(win, dict):
            continue
        used = win.get('usedPercent')
        if used is not None:
            out[prefix + '-used-percent'] = str(used)
        mins = win.get('windowDurationMins')
        if mins is not None:
            out[prefix + '-window-minutes'] = str(int(mins))
        resets_at = win.get('resetsAt')
        if isinstance(resets_at, (int, float)) and resets_at > 0:
            r_sec = resets_at / 1000.0 if resets_at > 1e11 else resets_at
            out[prefix + '-reset-after-seconds'] = str(max(0, int(round(r_sec - now_sec))))
            out[prefix + '-reset-at'] = str(int(r_sec))
    credits = snap.get('credits')
    if isinstance(credits, dict):
        out['x-codex-credits-has-credits'] = 'true' if credits.get('hasCredits') else 'false'
        out['x-codex-credits-unlimited'] = 'true' if credits.get('unlimited') else 'false'
        if credits.get('balance') is not None:
            out['x-codex-credits-balance'] = str(credits['balance'])
    if snap.get('planType'):
        out['x-codex-plan-type'] = str(snap['planType'])
    return out


def translate_models_to_catalog(models_resp):
    """Translate `model/list` response `{ data: [Model...] }` to vm2api `/codex/models` catalog shape."""
    rows = []
    data = models_resp.get('data') if isinstance(models_resp, dict) else []
    for item in data if isinstance(data, list) else []:
        if not isinstance(item, dict):
            continue
        slug = str(item.get('model') or item.get('id') or '').strip()
        if not slug:
            continue
        efforts = []
        for opt in (item.get('supportedReasoningEfforts') or []):
            if isinstance(opt, dict) and opt.get('reasoningEffort'):
                efforts.append({'effort': str(opt['reasoningEffort']),
                                'description': str(opt.get('description') or '')})
            elif isinstance(opt, str):
                efforts.append({'effort': opt})
        tiers = []
        for t in (item.get('serviceTiers') or []):
            if isinstance(t, dict) and t.get('id') and t.get('name'):
                tiers.append({
                    'id': str(t['id']),
                    'name': str(t['name']),
                    **({'description': str(t['description'])} if t.get('description') else {}),
                })
        rows.append({
            'slug': slug,
            'display_name': str(item.get('displayName') or slug),
            'description': str(item.get('description') or ''),
            'visibility': 'hide' if item.get('hidden') else 'list',
            'default_reasoning_level': item.get('defaultReasoningEffort') or 'medium',
            'supported_reasoning_levels': efforts,
            'service_tiers': tiers,
            'input_modalities': [str(m).lower() for m in (item.get('inputModalities') or ['text', 'image'])],
            'supported_in_api': True,
        })
    return {'models': rows}


class _UnixHTTPServer(ThreadingHTTPServer):
    address_family = socket.AF_UNIX
    daemon_threads = True
    allow_reuse_address = True

    def server_bind(self):
        if os.path.exists(self.server_address):
            os.unlink(self.server_address)
        self.socket.bind(self.server_address)
        self.server_name = 'localhost'
        self.server_port = 0


class VmHost:
    """Serves vm2api's Codex ABI 2 shared-kernel Unix socket."""

    def __init__(self, gateway, loop, socket_path=None, token_path=None, state_path=None,
                 admin_sock=None, bin_stamp_path=None, admin_fn=None):
        self.gateway = gateway
        self.loop = loop
        self.socket_path = str(socket_path or VM2API_SOCK)
        self.token_path = str(token_path or VM2API_TOKEN)
        self.state_path = str(state_path or VM2API_STATE)
        self.bin_stamp_path = str(bin_stamp_path or VM2API_BIN_STAMP)
        self.admin_sock = str(admin_sock or ADMIN_SOCK)
        self.admin_fn = admin_fn   # optional injectable callable for tests
        self.lock = threading.RLock()
        self.mutation_lock = threading.Lock()
        self.server = None
        self.thread = None
        self.token = ''
        self.registry_state = 'empty'
        self.registry_revision = 0
        self.accounts = {}         # ref -> dict
        self.tombstones = {}       # ref -> int
        self.inflight_by_ref = {}  # ref -> int
        self.active_runs = {}      # request_id -> (env_name, run_id)
        self.response_runs = {}    # response_id -> request_id
        self.last_rl_headers = {}  # ref -> dict
        self._load_state()
        self._ensure_token()

    def _ensure_token(self):
        path = self.token_path
        os.makedirs(os.path.dirname(path), exist_ok=True)
        if os.path.isfile(path):
            try:
                tok = open(path, 'r', encoding='utf-8').read().strip()
                if tok:
                    self.token = tok
                    return
            except OSError:
                pass
        self.token = secrets.token_hex(24)
        atomic_write(path, self.token + '\n', mode=0o600)

    def _check_token(self, headers):
        supplied = str(headers.get('x-kin-internal-token') or headers.get('x-internal-token') or '').strip()
        if not supplied:
            return False
        if hmac.compare_digest(supplied, self.token):
            return True
        # Re-read token file once in case it was rotated cleanly before comparison.
        try:
            current = open(self.token_path, 'r', encoding='utf-8').read().strip()
            if current and hmac.compare_digest(supplied, current):
                self.token = current
                return True
        except OSError:
            pass
        return False

    def _load_state(self):
        data = load_json(self.state_path, {})
        if not isinstance(data, dict):
            return
        self.registry_state = data.get('registry_state') if data.get('registry_state') in ('empty', 'ready') else 'empty'
        self.registry_revision = int(data.get('registry_revision') or 0)
        self.accounts = data.get('accounts') if isinstance(data.get('accounts'), dict) else {}
        self.tombstones = data.get('tombstones') if isinstance(data.get('tombstones'), dict) else {}

    def _save_state(self):
        payload = {
            'registry_state': self.registry_state,
            'registry_revision': self.registry_revision,
            'accounts': self.accounts,
            'tombstones': self.tombstones,
        }
        atomic_write(self.state_path, json.dumps(payload, indent=2, sort_keys=True) + '\n', mode=0o600)

    def _call_admin(self, op, **fields):
        if self.admin_fn is not None:
            return self.admin_fn(op, fields)
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
            client.settimeout(120)
            client.connect(self.admin_sock)
            client.sendall((json.dumps(dict(fields, op=op), ensure_ascii=False) + '\n').encode('utf-8'))
            client.shutdown(socket.SHUT_WR)
            chunks = b''
            while not chunks.endswith(b'\n'):
                part = client.recv(65536)
                if not part:
                    break
                chunks += part
        ans = json.loads(chunks.decode('utf-8') or '{}')
        if not ans.get('ok'):
            raise ApiError(500, str(ans.get('error') or 'hostadmin request failed'), 'hostadmin_failed')
        return ans.get('result')

    def _provision_account_env(self, ref, body):
        """Ensure isolated Linux env exists and matches `AccountEnv` proxy/concurrency/enabled."""
        proxy_url = str(body.get('proxy_url') or '').strip()
        proxy_required = bool(body.get('proxy_required', True))
        if proxy_url:
            eff_proxy, allow_direct = proxy_url, False
        elif not proxy_required:
            eff_proxy, allow_direct = 'direct://', True
        else:
            eff_proxy, allow_direct = '', False
        enabled = bool(body.get('enabled', True))
        vm_cfg = (getattr(self.gateway, 'config', None) or {}).get('vm2api') or {}
        min_workers = max(0, int(vm_cfg.get('min_workers') or 0))
        max_conc = max(1, min(MAX_WORKERS_LIMIT, max(int(body.get('max_concurrency') or 2), min_workers)))
        extra_limits = {}
        mem_max = str(vm_cfg.get('memory_max') or '').strip()
        cpu_q = str(vm_cfg.get('cpu_quota') or '').strip()
        if mem_max:
            extra_limits['memory_max'] = mem_max
        if cpu_q:
            extra_limits['cpu_quota'] = cpu_q
        cred_path = str(body.get('credential_path') or '').strip()
        tz = str(body.get('timezone') or '').strip() or None

        existing = self.accounts.get(ref)
        if existing and existing.get('env_name'):
            env_name = existing['env_name']
            managed = bool(existing.get('managed', True))
            if managed:
                self._call_admin('update', name=env_name, proxy_url=eff_proxy, allow_direct=allow_direct,
                                 max_workers=max_conc, enabled=enabled, timezone=tz, credential_path=cred_path,
                                 **extra_limits)
        else:
            used_names = {a.get('env_name') for a in self.accounts.values() if a.get('env_name')}
            # If gateway already has a pre-configured env matching ref (e.g. unit tests or standalone), reuse it.
            if ref in self.gateway.pool.envs and ref not in used_names and self.admin_fn is None and not os.path.exists(self.admin_sock):
                env_name = ref
                managed = False
            else:
                env_name = _env_name_for_ref(ref, used_names)
                managed = True
                try:
                    self._call_admin('create', name=env_name, proxy_url=eff_proxy, allow_direct=allow_direct,
                                     max_workers=max_conc, enabled=enabled, timezone=tz, credential_path=cred_path,
                                     **extra_limits)
                except ApiError as err:
                    if 'already exists' in err.message:
                        self._call_admin('update', name=env_name, proxy_url=eff_proxy, allow_direct=allow_direct,
                                         max_workers=max_conc, enabled=enabled, timezone=tz, credential_path=cred_path,
                                         **extra_limits)
                    else:
                        raise
        self.gateway.sync_pool()
        seeded_meta = {}
        if managed and cred_path:
            try:
                seeded_meta = self._call_admin('seed_auth_from_file', name=env_name, credential_path=cred_path) or {}
            except Exception:
                seeded_meta = {}
        cred_gen = existing.get('credential_generation') if existing else None
        if cred_gen is None and seeded_meta.get('present'):
            cred_gen = 1
        return {
            'ref': ref,
            'env_name': env_name,
            'managed': managed,
            'env_generation': int(body.get('env_generation') or 1),
            'credential_generation': cred_gen,
            'credential_path': cred_path,
            'enabled': enabled,
            'proxy_required': proxy_required,
            'proxy_ok': bool(eff_proxy),
            'max_concurrency': max_conc,
            'max_request_bytes': int(body.get('max_request_bytes') or 0),
            'device_id': str(body.get('device_id') or ''),
            'reauth_required': existing.get('reauth_required', False) if existing else False,
            'email': (existing.get('email') if existing else None) or seeded_meta.get('email'),
            'plan_type': (existing.get('plan_type') if existing else None) or seeded_meta.get('plan_type'),
        }

    def _run_coro(self, coro, timeout=60):
        fut = asyncio.run_coroutine_threadsafe(coro, self.loop)
        return fut.result(timeout=timeout)

    def _wait_env_socket(self, env_name, deadline_sec=5.0):
        end = time.monotonic() + deadline_sec
        while time.monotonic() < end:
            env = self.gateway.pool.envs.get(env_name)
            if env and env.path and os.path.exists(env.path):
                return True
            self.gateway.sync_pool()
            time.sleep(0.1)
        return False

    def _require_account(self, ref, env_generation=None):
        with self.lock:
            entry = self.accounts.get(ref)
            if entry is None:
                raise ApiError(404, 'account %s is not registered' % ref, 'account_unknown',
                               headers={'x-kin-upstream-sent': '0'})
            if env_generation is not None and int(env_generation) != int(entry['env_generation']):
                raise ApiError(
                    409,
                    'account %s env_generation mismatch (got %s, current %s)' % (ref, env_generation, entry['env_generation']),
                    'account_generation_mismatch',
                    headers={'x-kin-upstream-sent': '0'},
                )
            return dict(entry)

    # ---- Endpoint implementations ----

    def handle_health(self):
        with self.lock:
            return 200, {
                'ok': True,
                'engine': 'codex',
                'version': VERSION,
                'worker_version': 'codex-gateway/' + VERSION,
                'abi': 2,
                'registry_state': self.registry_state,
                'reachable': True,
                'accounts': len(self.accounts),
                'capabilities': list(CAPABILITIES),
            }, {}

    def handle_describe(self):
        return 200, {
            'ok': True,
            'abi': 2,
            'version': 'codex-gateway/' + VERSION,
            'capabilities': list(CAPABILITIES),
        }, {}

    def handle_list_accounts(self):
        with self.lock:
            rows = []
            for ref in sorted(self.accounts):
                a = self.accounts[ref]
                rows.append({
                    'ref': ref,
                    'env_name': a['env_name'],
                    'env_generation': a['env_generation'],
                    'credential_generation': a.get('credential_generation'),
                    'enabled': a.get('enabled', True),
                    'state': 'ready' if a.get('enabled', True) else 'disabled',
                    'proxy_ok': a.get('proxy_ok', False),
                })
            return 200, {
                'ok': True,
                'registry_state': self.registry_state,
                'registry_revision': str(self.registry_revision),
                'accounts': rows,
            }, {}

    def handle_reconcile(self, body):
        if not isinstance(body, dict) or not isinstance(body.get('accounts'), list):
            raise ApiError(400, 'accounts array is required', 'invalid_request', headers={'x-kin-upstream-sent': '0'})
        with self.mutation_lock:
            expected_rev = body.get('expected_registry_revision')
            with self.lock:
                if expected_rev is not None and str(expected_rev) != str(self.registry_revision):
                    raise ApiError(409, 'registry revision mismatch', 'generation_conflict',
                                   headers={'x-kin-upstream-sent': '0'})
                prev_accounts = dict(self.accounts)
            wanted_refs = set()
            new_accounts = {}
            for row in body['accounts']:
                if not isinstance(row, dict) or not row.get('ref'):
                    raise ApiError(400, 'each account needs a ref', 'invalid_request', headers={'x-kin-upstream-sent': '0'})
                ref = check_ref(str(row['ref']).strip())
                wanted_refs.add(ref)
                new_accounts[ref] = self._provision_account_env(ref, row)
            # Tear down removed vm2api-managed accounts
            removed_tombstones = {}
            for old_ref, old in prev_accounts.items():
                if old_ref not in wanted_refs:
                    if old.get('managed', True):
                        try:
                            self._call_admin('remove', name=old['env_name'])
                        except Exception as err:
                            log('vmhost', 'remove during reconcile failed for %s: %s' % (old_ref, err))
                    removed_tombstones[old_ref] = int(old.get('env_generation', 1))
            with self.lock:
                for old_ref, gen in removed_tombstones.items():
                    self.tombstones[old_ref] = max(int(self.tombstones.get(old_ref, 0)), gen)
                self.accounts = new_accounts
                self.registry_state = 'ready'
                self.registry_revision += 1
                self._save_state()
                rev = str(self.registry_revision)
                count = len(self.accounts)
            self.gateway.sync_pool()
            for a in new_accounts.values():
                if a.get('enabled', True):
                    self._wait_env_socket(a['env_name'], 3.0)
            return 200, {
                'ok': True,
                'registry_state': 'ready',
                'registry_revision': rev,
                'accounts': count,
            }, {}

    def handle_upsert_account(self, ref, body):
        ref = check_ref(ref)
        if not isinstance(body, dict):
            raise ApiError(400, 'body must be an object', 'invalid_request', headers={'x-kin-upstream-sent': '0'})
        with self.mutation_lock:
            with self.lock:
                if self.registry_state != 'ready':
                    raise ApiError(503, 'registry is empty; reconcile first', 'registry_not_ready',
                                   headers={'x-kin-upstream-sent': '0'})
                env_gen = int(body.get('env_generation') or 0)
                if env_gen < 1:
                    raise ApiError(400, 'env_generation >= 1 is required', 'invalid_request',
                                   headers={'x-kin-upstream-sent': '0'})
                existing = self.accounts.get(ref)
                exp_gen = body.get('expected_env_generation')
                if existing is not None:
                    cur_gen = int(existing['env_generation'])
                    if exp_gen is not None and int(exp_gen) != cur_gen:
                        raise ApiError(409, 'expected_env_generation mismatch', 'generation_conflict',
                                       headers={'x-kin-upstream-sent': '0'})
                    if env_gen <= cur_gen:
                        raise ApiError(409, 'env_generation must advance', 'stale_generation',
                                       headers={'x-kin-upstream-sent': '0'})
                    created = False
                else:
                    if exp_gen is not None and int(exp_gen) != 0:
                        raise ApiError(409, 'expected_env_generation must be 0 for new account', 'generation_conflict',
                                       headers={'x-kin-upstream-sent': '0'})
                    created = True
            entry = self._provision_account_env(ref, body)
            entry['env_generation'] = env_gen
            with self.lock:
                self.accounts[ref] = entry
                self.tombstones.pop(ref, None)
                self.registry_revision += 1
                self._save_state()
            self.gateway.sync_pool()
            if entry.get('enabled', True):
                self._wait_env_socket(entry['env_name'], 5.0)
            return (201 if created else 200), {
                'ok': True,
                'ref': ref,
                'env_generation': env_gen,
                'env_name': entry['env_name'],
            }, {}

    def handle_delete_account(self, ref, body, force=False):
        ref = check_ref(ref)
        req_gen = int((body or {}).get('env_generation') or 0)
        with self.mutation_lock:
            with self.lock:
                existing = self.accounts.get(ref)
                if existing is None:
                    tomb = max(int(self.tombstones.get(ref) or 0), req_gen)
                    self.tombstones[ref] = tomb
                    self._save_state()
                    return 200, {'ok': True, 'ref': ref, 'tombstone_generation': tomb, 'inflight': 0}, {}
                inflight = int(self.inflight_by_ref.get(ref, 0))
                if inflight > 0 and not force:
                    raise ApiError(409, 'account has %d in-flight requests' % inflight, 'account_busy',
                                   headers={'x-kin-upstream-sent': '0'})
            if existing.get('managed', True):
                self._call_admin('remove', name=existing['env_name'])
            with self.lock:
                tomb = max(int(existing['env_generation']), req_gen)
                self.accounts.pop(ref, None)
                self.tombstones[ref] = tomb
                self.registry_revision += 1
                self._save_state()
            self.gateway.sync_pool()
            return 200, {'ok': True, 'ref': ref, 'tombstone_generation': tomb, 'inflight': inflight}, {}

    def handle_account_health(self, ref):
        entry = self._require_account(ref)
        env_name = entry['env_name']
        meta = {'present': False, 'email': entry.get('email'), 'plan_type': entry.get('plan_type')}
        try:
            meta = self._call_admin('read_auth_meta', name=env_name)
        except Exception:
            pass
        reachable = False
        try:
            ping = self._run_coro(self.gateway.call_env(env_name, 'ping', {}, timeout=3), timeout=5)
            reachable = bool(isinstance(ping, dict) and ping.get('ok'))
        except Exception:
            reachable = False
        has_cred = bool(meta.get('present')) or bool(entry.get('credential_generation'))
        cred_gen = entry.get('credential_generation')
        if cred_gen is None and meta.get('present'):
            cred_gen = 1
            with self.lock:
                if ref in self.accounts:
                    self.accounts[ref]['credential_generation'] = 1
                    self._save_state()
        if entry.get('reauth_required'):
            cred_state = 'reauth_required'
        elif has_cred:
            cred_state = 'ok'
        else:
            cred_state = 'missing'
        return 200, {
            'ok': bool(reachable and cred_state == 'ok' and entry.get('enabled', True)),
            'ref': ref,
            'env_name': env_name,
            'env_generation': entry['env_generation'],
            'credential_generation': cred_gen,
            'credential': cred_state,
            'state': 'disabled' if not entry.get('enabled', True) else ('ready' if reachable else 'unreachable'),
            'proxy_ok': bool(entry.get('proxy_ok', False)),
            'email': meta.get('email') or entry.get('email'),
            'plan_type': meta.get('plan_type') or entry.get('plan_type'),
        }, {}

    def handle_import_credential(self, ref, body):
        if not isinstance(body, dict) or not isinstance(body.get('credential'), dict):
            raise ApiError(400, 'credential object is required', 'invalid_request', headers={'x-kin-upstream-sent': '0'})
        env_gen = int(body.get('env_generation') or 0)
        entry = self._require_account(ref, env_generation=env_gen)
        exp_cgen = body.get('expected_credential_generation')
        with self.lock:
            cur_cgen = int(self.accounts[ref].get('credential_generation') or 0)
            if exp_cgen is not None and int(exp_cgen) != cur_cgen:
                raise ApiError(409, 'expected_credential_generation mismatch', 'generation_conflict',
                               headers={'x-kin-upstream-sent': '0'})
            meta = self._call_admin(
                'write_auth',
                name=entry['env_name'],
                credential=body['credential'],
                credential_path=entry.get('credential_path') or None,
            )
            next_cgen = cur_cgen + 1
            self.accounts[ref]['credential_generation'] = next_cgen
            self.accounts[ref]['reauth_required'] = False
            if isinstance(meta, dict):
                if meta.get('email'):
                    self.accounts[ref]['email'] = meta['email']
                if meta.get('plan_type'):
                    self.accounts[ref]['plan_type'] = meta['plan_type']
            self._save_state()
        try:
            self._run_coro(self.gateway.call_env(entry['env_name'], 'reload_auth', {}, timeout=10), timeout=12)
        except Exception:
            pass
        return 200, {
            'ok': True,
            'ref': ref,
            'env_generation': env_gen,
            'credential_generation': next_cgen,
            'email': (meta or {}).get('email'),
            'plan_type': (meta or {}).get('plan_type'),
        }, {'x-kin-upstream-sent': '0'}

    def handle_refresh(self, ref, body):
        env_gen = int((body or {}).get('env_generation') or 0)
        entry = self._require_account(ref, env_generation=env_gen)
        try:
            res = self._run_coro(
                self.gateway.call_env(entry['env_name'], 'account_read', {'refresh_token': True}, timeout=45),
                timeout=50,
            )
        except Exception as err:
            msg = str(err)
            if 'unauthoriz' in msg.lower() or 'revoked' in msg.lower() or '401' in msg:
                with self.lock:
                    if ref in self.accounts:
                        self.accounts[ref]['reauth_required'] = True
                        self._save_state()
                raise ApiError(401, msg[:300], 'reauth_required', headers={'x-kin-upstream-sent': '1'}) from None
            raise ApiError(502, msg[:300], 'refresh_failed', headers={'x-kin-upstream-sent': '1'}) from None
        acct = res.get('account') if isinstance(res, dict) else None
        if not acct:
            with self.lock:
                if ref in self.accounts:
                    self.accounts[ref]['reauth_required'] = True
                    self._save_state()
            raise ApiError(401, 'account is not authenticated in codex CLI', 'reauth_required',
                           headers={'x-kin-upstream-sent': '1'})
        with self.lock:
            a = self.accounts[ref]
            a['reauth_required'] = False
            a['credential_generation'] = max(1, int(a.get('credential_generation') or 0))
            if acct.get('email'):
                a['email'] = acct['email']
            if acct.get('planType'):
                a['plan_type'] = acct['planType']
            self._save_state()
            cgen = a['credential_generation']
        if entry.get('credential_path'):
            try:
                self._call_admin('sync_auth_to_file', name=entry['env_name'], credential_path=entry['credential_path'])
            except Exception:
                pass
        return 200, {
            'ok': True,
            'ref': ref,
            'env_generation': env_gen,
            'credential_generation': cgen,
            'email': acct.get('email'),
            'plan_type': acct.get('planType'),
        }, {'x-kin-upstream-sent': '1'}

    def handle_account_op(self, ref, op, body):
        if op not in SUPPORTED_OPS:
            raise ApiError(400, 'unsupported account op: %s' % op, 'invalid_request', headers={'x-kin-upstream-sent': '0'})
        env_gen = int((body or {}).get('env_generation') or 0)
        entry = self._require_account(ref, env_generation=env_gen)
        env_name = entry['env_name']

        if op in ('images_generate', 'images_edit'):
            raise ApiError(501, 'CLI-driven codex-gateway does not support direct %s endpoint' % op,
                           'unsupported_operation', headers={'x-kin-upstream-sent': '0'})

        try:
            if op == 'search':
                inner = (body or {}).get('body')
                if not isinstance(inner, dict):
                    raise ApiError(400, 'search op requires a JSON object body', 'invalid_request',
                                   headers={'x-kin-upstream-sent': '0'})
                req_hdrs = (body or {}).get('headers') or {}
                res = self._run_coro(
                    self.gateway.call_env(env_name, 'search', {'body': inner, 'headers': req_hdrs, 'timeout': 45}, timeout=55),
                    timeout=60)
                status = int((res or {}).get('status') or 502)
                payload = (res or {}).get('body')
                hdrs = dict((res or {}).get('headers') or {})
                hdrs['x-kin-upstream-sent'] = '1' if (res or {}).get('upstream_sent', True) else '0'
                hdrs.setdefault('x-codex-upstream-transport', 'ws')
                if status == 401 and (res or {}).get('reauth_required'):
                    with self.lock:
                        if ref in self.accounts:
                            self.accounts[ref]['reauth_required'] = True
                            self._save_state()
                if (res or {}).get('refreshed') and entry.get('credential_path'):
                    try:
                        self._call_admin('sync_auth_to_file', name=env_name, credential_path=entry['credential_path'])
                    except Exception:
                        pass
                return status, payload, hdrs

            if op == 'usage':
                rl = self._run_coro(self.gateway.call_env(env_name, 'rate_limits', {}, timeout=35), timeout=40)
                acct = {}
                try:
                    acct = self._run_coro(self.gateway.call_env(env_name, 'account_read', {'refresh_token': False}, timeout=20), timeout=25)
                except Exception:
                    pass
                payload, hdrs, _ = translate_rate_limits_to_wham(rl, acct)
                self.last_rl_headers[ref] = hdrs
                hdrs['x-kin-upstream-sent'] = '1'
                return 200, payload, hdrs

            if op == 'reset_credits':
                rl = self._run_coro(self.gateway.call_env(env_name, 'rate_limits', {}, timeout=35), timeout=40)
                _, hdrs, rc_out = translate_rate_limits_to_wham(rl)
                hdrs['x-kin-upstream-sent'] = '1'
                return 200, rc_out, hdrs

            if op == 'consume_credit':
                inner = (body or {}).get('body') or {}
                key = str(inner.get('redeem_request_id') or inner.get('idempotency_key') or new_id('redeem'))
                res = self._run_coro(
                    self.gateway.call_env(env_name, 'consume_credit', {'idempotency_key': key}, timeout=35), timeout=40)
                outcome = str((res or {}).get('outcome') or 'unknown')
                return 200, {
                    'ok': outcome in ('reset', 'alreadyRedeemed'),
                    'code': outcome,
                    'windows_reset': 1 if outcome == 'reset' else 0,
                }, {'x-kin-upstream-sent': '1'}

            if op == 'models':
                res = self._run_coro(self.gateway.call_env(env_name, 'models', {'include_hidden': True}, timeout=35), timeout=40)
                return 200, translate_models_to_catalog(res), {'x-kin-upstream-sent': '1'}

            if op in ('accounts_check', 'profile_statistics'):
                acct = self._run_coro(self.gateway.call_env(env_name, 'account_read', {'refresh_token': False}, timeout=25), timeout=30)
                return 200, {'ok': True, 'account': (acct or {}).get('account')}, {'x-kin-upstream-sent': '1'}
        except ApiError:
            raise
        except Exception as err:
            msg = str(err)
            low = msg.lower()
            if 'unauthoriz' in low or '401' in low or 'reauth' in low or 'revoked' in low:
                with self.lock:
                    if ref in self.accounts:
                        self.accounts[ref]['reauth_required'] = True
                        self._save_state()
                raise ApiError(401, msg[:300], 'reauth_required', headers={'x-kin-upstream-sent': '1'}) from None
            if 'rate limit' in low or '429' in low or 'usage limit' in low:
                raise ApiError(429, msg[:300], 'usage_limit_reached', headers={'x-kin-upstream-sent': '1'}) from None
            raise ApiError(502, msg[:300], 'upstream_transport', headers={'x-kin-upstream-sent': '1'}) from None

    def handle_interrupt(self, body):
        req_id = str((body or {}).get('request_id') or '').strip()
        resp_id = str((body or {}).get('response_id') or '').strip()
        if not req_id and resp_id:
            req_id = self.response_runs.get(resp_id, '')
        target = self.active_runs.get(req_id)
        if target:
            env_name, run_id = target
            try:
                self._run_coro(self.gateway.call_env(env_name, 'cancel', {'run_id': run_id}, timeout=5), timeout=7)
            except Exception:
                pass
        return 204, None, {}

    def handle_cancel(self, body):
        req_id = str((body or {}).get('request_id') or '').strip()
        target = self.active_runs.get(req_id)
        cancelled = False
        if target:
            env_name, run_id = target
            try:
                res = self._run_coro(self.gateway.call_env(env_name, 'cancel', {'run_id': run_id}, timeout=5), timeout=7)
                cancelled = bool((res or {}).get('cancelled'))
            except Exception:
                pass
        return 200, {'ok': True, 'cancelled': cancelled}, {}

    def handle_responses(self, handler, envelope):
        """Execute `POST /internal/v1/codex/responses` over ABI 2."""
        if not isinstance(envelope, dict):
            raise ApiError(400, 'envelope must be a JSON object', 'invalid_request', headers={'x-kin-upstream-sent': '0'})
        acct_spec = envelope.get('account') if isinstance(envelope.get('account'), dict) else {}
        ref = str(acct_spec.get('ref') or '').strip()
        env_gen = acct_spec.get('env_generation')
        if not ref:
            raise ApiError(400, 'account.ref is required', 'invalid_request', headers={'x-kin-upstream-sent': '0'})
        entry = self._require_account(ref, env_generation=env_gen)
        if not entry.get('enabled', True):
            raise ApiError(503, 'account %s is disabled' % ref, 'account_disabled', headers={'x-kin-upstream-sent': '0'})

        body = envelope.get('body') if isinstance(envelope.get('body'), dict) else {}
        headers = envelope.get('headers') if isinstance(envelope.get('headers'), dict) else {}
        session = envelope.get('session') if isinstance(envelope.get('session'), dict) else {}
        want_stream = bool(envelope.get('stream', body.get('stream', True)))
        request_id = str(envelope.get('request_id') or new_id('req'))
        response_id = new_id('resp')
        run_id = new_id('run')

        parsed = openai_responses.parse(body, headers=headers, session=session)
        env_name = entry['env_name']
        run_params = {
            'run_id': run_id,
            'session_key': parsed['session_key'],
            'model': parsed['model'],
            'base_instructions': parsed['base_instructions'],
            'developer_instructions': parsed['developer_instructions'],
            'dynamic_tools': parsed['dynamic_tools'],
            'web_search': parsed['web_search'],
            'effort': parsed['effort'],
            'summary': parsed['summary'],
            'service_tier': parsed['service_tier'],
            'output_schema': parsed['output_schema'],
            'history_items': parsed['history_items'],
            'user_inputs': parsed['user_inputs'],
            'tool_outputs': parsed['tool_outputs'],
            'item_hashes': parsed['item_hashes'],
            'timeout': 600,
        }

        with self.lock:
            self.inflight_by_ref[ref] = self.inflight_by_ref.get(ref, 0) + 1
            self.active_runs[request_id] = (env_name, run_id)
            self.response_runs[response_id] = request_id

        started_ms = int(time.monotonic() * 1000)
        try:
            if not want_stream:
                result = self._run_coro(
                    self.gateway.call_env(env_name, 'run', run_params, timeout=660), timeout=670)
                if result.get('rate_limits'):
                    self.last_rl_headers[ref] = rate_limit_headers(result['rate_limits'])
                if result.get('stop_reason') == 'error':
                    err = result.get('error') or {'status': 502, 'code': 'codex_turn_failed', 'message': 'turn failed'}
                    status = int(err.get('status') or 502)
                    if status == 401 and err.get('code') == 'reauth_required':
                        with self.lock:
                            if ref in self.accounts:
                                self.accounts[ref]['reauth_required'] = True
                                self._save_state()
                    sent = '1' if result.get('upstream_sent', True) else '0'
                    raise ApiError(status, err.get('message', 'turn failed'), err.get('code', 'codex_turn_failed'),
                                   headers={'x-kin-upstream-sent': sent})
                out_obj = openai_responses.format_json(parsed, result, response_id=response_id)
                hdrs = dict(self.last_rl_headers.get(ref) or {})
                hdrs['x-kin-upstream-sent'] = '1'
                # Official `codex app-server` speaks WS to ChatGPT and does not expose raw upstream
                # HTTP headers such as `x-codex-safety-buffering-enabled`. Setting
                # `x-codex-upstream-transport: ws` (NOT `x-codex-transport: ws-*`) prevents vm2api's
                # `openai-degraded` passive HTTP-header check from falsely restricting CLI slots
                # while preserving KernelUds `/internal/v1/interrupt` dispatch.
                hdrs['x-codex-upstream-transport'] = 'ws'
                hdrs['x-tap-turn-timing'] = json.dumps({'total_ms': int(time.monotonic() * 1000) - started_ms})
                handler._send_json(200, out_obj, hdrs)
                return

            # Streaming path: buffer until first event or completion so pre-stream failures return HTTP error status!
            ev_q = queue.Queue()
            emitter = openai_responses.StreamEmitter(parsed, response_id=response_id)

            def on_event(ev):
                ev_q.put(('event', ev))

            async def _drive():
                try:
                    res = await self.gateway.call_env(env_name, 'run', run_params, on_event=on_event, timeout=660)
                    ev_q.put(('done', res))
                except Exception as exc:
                    ev_q.put(('exc', exc))

            fut = asyncio.run_coroutine_threadsafe(_drive(), self.loop)
            headers_sent = False

            def ensure_sse_headers():
                nonlocal headers_sent
                if headers_sent:
                    return
                headers_sent = True
                hdrs = dict(self.last_rl_headers.get(ref) or {})
                hdrs['x-kin-upstream-sent'] = '1'
                # Official `codex app-server` speaks WS and does not surface raw upstream HTTP
                # headers; see non-streaming branch above.
                hdrs['x-codex-upstream-transport'] = 'ws'
                handler.send_response(200)
                handler.send_header('Content-Type', 'text/event-stream; charset=utf-8')
                handler.send_header('Cache-Control', 'no-cache')
                handler.send_header('Connection', 'close')
                for k, v in hdrs.items():
                    handler.send_header(k, str(v))
                handler.end_headers()
                for frame in emitter.start_frames():
                    handler.wfile.write(frame)
                handler.wfile.flush()

            try:
                while True:
                    kind, payload = ev_q.get()
                    if kind == 'event':
                        etype = payload.get('type')
                        if etype in ('text_delta', 'reasoning_summary_delta', 'reasoning_delta', 'tool_call'):
                            ensure_sse_headers()
                            for frame in emitter.on_event(payload):
                                handler.wfile.write(frame)
                            handler.wfile.flush()
                    elif kind == 'done':
                        result = payload or {}
                        if result.get('rate_limits'):
                            self.last_rl_headers[ref] = rate_limit_headers(result['rate_limits'])
                        if result.get('stop_reason') == 'error' and not headers_sent:
                            err = result.get('error') or {'status': 502, 'code': 'codex_turn_failed', 'message': 'turn failed'}
                            status = int(err.get('status') or 502)
                            if status == 401 and err.get('code') == 'reauth_required':
                                with self.lock:
                                    if ref in self.accounts:
                                        self.accounts[ref]['reauth_required'] = True
                                        self._save_state()
                            sent = '1' if result.get('upstream_sent', True) else '0'
                            raise ApiError(status, err.get('message', 'turn failed'), err.get('code', 'codex_turn_failed'),
                                           headers={'x-kin-upstream-sent': sent})
                        ensure_sse_headers()
                        for frame in emitter.finish(result):
                            handler.wfile.write(frame)
                        handler.wfile.flush()
                        return
                    elif kind == 'exc':
                        exc = payload
                        if not headers_sent:
                            if isinstance(exc, ApiError):
                                raise exc
                            code = exc.code if isinstance(exc, rpc.RpcError) else 'upstream_transport'
                            status = 429 if code == 'busy' else (504 if code == 'timeout' else 502)
                            sent = '0' if code in ('busy', 'not-sent', 'closed') else 'unknown'
                            raise ApiError(status, str(exc)[:300], code, headers={'x-kin-upstream-sent': sent})
                        err_res = {'stop_reason': 'error', 'error': {'code': 'upstream_transport', 'message': str(exc)[:300]}}
                        for frame in emitter.finish(err_res):
                            handler.wfile.write(frame)
                        handler.wfile.flush()
                        return
            except (BrokenPipeError, ConnectionResetError, OSError):
                # Caller disconnected mid-stream: cancel the in-flight turn on the worker.
                fut.cancel()
                try:
                    self._run_coro(self.gateway.call_env(env_name, 'cancel', {'run_id': run_id}, timeout=5), timeout=7)
                except Exception:
                    pass
                return
        finally:
            with self.lock:
                cur = self.inflight_by_ref.get(ref, 1) - 1
                if cur > 0:
                    self.inflight_by_ref[ref] = cur
                else:
                    self.inflight_by_ref.pop(ref, None)
                self.active_runs.pop(request_id, None)
                self.response_runs.pop(response_id, None)

    def start(self):
        os.makedirs(os.path.dirname(self.socket_path), exist_ok=True)
        # Never keep a stale binary stamp from stock kin-codex-kernel so vm2api adopts us cleanly.
        if os.path.isfile(self.bin_stamp_path):
            try:
                os.unlink(self.bin_stamp_path)
            except OSError:
                pass
        vmhost = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'

            def log_message(self, _fmt, *_args):
                pass

            def _read_json(self):
                length = int(self.headers.get('Content-Length') or 0)
                if length <= 0:
                    return {}
                raw = self.rfile.read(length)
                if not raw:
                    return {}
                try:
                    return json.loads(raw.decode('utf-8'))
                except ValueError:
                    raise ApiError(400, 'invalid JSON body', 'invalid_request',
                                   headers={'x-kin-upstream-sent': '0'}) from None

            def _send_json(self, status, payload, extra_headers=None):
                body = b'' if payload is None else json.dumps(payload, ensure_ascii=False).encode('utf-8')
                try:
                    self.send_response(status)
                    if payload is not None:
                        self.send_header('Content-Type', 'application/json; charset=utf-8')
                    self.send_header('Content-Length', str(len(body)))
                    self.send_header('Connection', 'close')
                    for k, v in (extra_headers or {}).items():
                        self.send_header(k, str(v))
                    self.end_headers()
                    if body:
                        self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError, OSError):
                    pass

            def _dispatch(self, method):
                if not vmhost._check_token(self.headers):
                    self._send_json(401, {'error': {'code': 'unauthorized', 'message': 'invalid internal token'}},
                                    {'x-kin-upstream-sent': '0'})
                    return
                parsed_url = urlsplit(self.path)
                path = parsed_url.path
                query = parse_qs(parsed_url.query)
                try:
                    if method == 'GET' and path == '/internal/health':
                        st, data, hdrs = vmhost.handle_health()
                    elif method == 'GET' and path == '/internal/v1/describe':
                        st, data, hdrs = vmhost.handle_describe()
                    elif method == 'GET' and path == '/internal/v1/accounts':
                        st, data, hdrs = vmhost.handle_list_accounts()
                    elif method == 'POST' and path == '/internal/v1/accounts/reconcile':
                        st, data, hdrs = vmhost.handle_reconcile(self._read_json())
                    elif method == 'POST' and path == '/internal/v1/codex/responses':
                        vmhost.handle_responses(self, self._read_json())
                        return
                    elif method == 'POST' and path == '/internal/v1/interrupt':
                        st, data, hdrs = vmhost.handle_interrupt(self._read_json())
                    elif method == 'POST' and path == '/internal/v1/cancel':
                        st, data, hdrs = vmhost.handle_cancel(self._read_json())
                    else:
                        m = re.match(r'^/internal/v1/accounts/([^/]+)$', path)
                        if m:
                            ref = unquote(m.group(1))
                            if method == 'PUT':
                                st, data, hdrs = vmhost.handle_upsert_account(ref, self._read_json())
                            elif method == 'DELETE':
                                force = query.get('force', ['0'])[0] in ('1', 'true', 'yes')
                                st, data, hdrs = vmhost.handle_delete_account(ref, self._read_json(), force=force)
                            else:
                                raise ApiError(405, 'method not allowed', 'method_not_allowed', headers={'x-kin-upstream-sent': '0'})
                        else:
                            m_h = re.match(r'^/internal/v1/accounts/([^/]+)/health$', path)
                            m_c = re.match(r'^/internal/v1/accounts/([^/]+)/credential$', path)
                            m_r = re.match(r'^/internal/v1/accounts/([^/]+)/ops/refresh$', path)
                            m_o = re.match(r'^/internal/v1/accounts/([^/]+)/ops/([^/]+)$', path)
                            if m_h and method == 'GET':
                                st, data, hdrs = vmhost.handle_account_health(unquote(m_h.group(1)))
                            elif m_c and method == 'PUT':
                                st, data, hdrs = vmhost.handle_import_credential(unquote(m_c.group(1)), self._read_json())
                            elif m_r and method == 'POST':
                                st, data, hdrs = vmhost.handle_refresh(unquote(m_r.group(1)), self._read_json())
                            elif m_o and method == 'POST':
                                st, data, hdrs = vmhost.handle_account_op(unquote(m_o.group(1)), unquote(m_o.group(2)), self._read_json())
                            else:
                                raise ApiError(404, 'unknown endpoint: %s %s' % (method, path), 'not_found',
                                               headers={'x-kin-upstream-sent': '0'})
                    self._send_json(st, data, hdrs)
                except ApiError as err:
                    hdrs = dict(err.headers)
                    hdrs.setdefault('x-kin-upstream-sent', '0')
                    self._send_json(err.status, {'error': {'code': err.kind, 'message': err.message}}, hdrs)
                except Exception as err:
                    log('vmhost', 'unhandled error on %s %s: %s' % (method, path, err))
                    self._send_json(500, {'error': {'code': 'internal_error', 'message': str(err)[:300]}},
                                    {'x-kin-upstream-sent': 'unknown'})

            def do_GET(self):
                self._dispatch('GET')

            def do_POST(self):
                self._dispatch('POST')

            def do_PUT(self):
                self._dispatch('PUT')

            def do_DELETE(self):
                self._dispatch('DELETE')

        self.server = _UnixHTTPServer(self.socket_path, Handler)
        os.chmod(self.socket_path, 0o660)
        try:
            os.chown(self.socket_path, -1, gid_of(GW_GROUP))
        except (KeyError, PermissionError, OSError):
            pass
        self.thread = threading.Thread(target=self.server.serve_forever, name='cgw-vmhost', daemon=True)
        self.thread.start()
        log('vmhost', 'listening for vm2api Codex ABI 2 on %s' % self.socket_path)

    def stop(self):
        if self.server is not None:
            self.server.shutdown()
            self.server.server_close()
            self.server = None
        if os.path.exists(self.socket_path):
            try:
                os.unlink(self.socket_path)
            except OSError:
                pass
