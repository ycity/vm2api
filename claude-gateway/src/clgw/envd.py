"""Isolated environment daemon (`claude-env-<name>.service`).

Runs inside `PrivateNetwork=yes` under `clgw-<name>`:
1. Takes the environment's private UTS hostname and drops all Linux capabilities (arch-aware
   `capset` syscall 91 on aarch64, 126 on x86_64).
2. Verifies the official unpatched `claude` binary SHA-256 against the runtime manifest.
3. Starts the loopback HTTP CONNECT + SOCKS5 relay bridging to `egress.sock`.
4. Manages isolated `ClaudeProcess` sessions with a 3-tier cache reuse architecture:
   - Tier 1: Warm resident / `can_use_tool`-parked session (zero-deadline MCP tool resume + live
     model/effort/tool updates).
   - Tier 2: Persistent prefix-hash cache tree (`state/cache_tree.json`) backed by official
     `claude --resume <sid> [--fork-session --resume-session-at <uuid>]` so idle-evicted sessions,
     retries, edits, and multi-branch forks preserve full Prompt Cache prefixes and thinking
     signatures without hand-synthesizing private transcript files.
   - Tier 3: Cold start with clean history folding only when no prior prefix exists.
5. Handles interactive `claude auth login` (PTY), auth status, egress probes, model catalog, and
   5h/7d rate-limit snapshots."""
import asyncio
import contextlib
import ctypes
import hashlib
import http.client
import json
import os
import platform
import pty
import re
import signal
import socket
import ssl
import subprocess
import time
from collections import OrderedDict
from pathlib import Path

from . import claude_rpc, relay, rpc, runtime
from .protocols import common as proto_common
from .common import (GW_GROUP, GW_UID, GW_USER, MAX_WORKERS_LIMIT, RELAY_HTTP_PORT, RELAY_SOCKS_PORT,
                     WORKER_IDLE_SECONDS, WORKER_START_TIMEOUT, atomic_write, check_name,
                     egress_sock, env_home, env_sock, env_tmp, env_work, gid_of, load_json, log,
                     uid_of)


def _capset_syscall(machine=None):
    arch = (machine if machine is not None else platform.machine()).lower()
    if arch in ('aarch64', 'arm64'):
        return 91   # Linux aarch64 __NR_capset
    return 126      # Linux x86_64 __NR_capset


CAPSET = _capset_syscall()
CAPABILITY_VERSION = 0x20080522
PR_CAP_AMBIENT, PR_CAP_AMBIENT_CLEAR_ALL = 47, 4
ZERO_CAPS = '0000000000000000'
CAP_FIELDS = ('CapEff:', 'CapPrm:', 'CapAmb:', 'CapInh:')

REAP_INTERVAL = 30
PARK_IDLE_SECONDS = int(os.environ.get('CLGW_PARK_IDLE_SECONDS', '1800'))
MAX_CACHE_TREE_ENTRIES = 512
LOGIN_TIMEOUT = 15 * 60
URL_RE = re.compile(r'https://(?:claude\.ai|platform\.claude\.com|console\.anthropic\.com)/[^\s\x1b\'"<>]+')
ANSI_RE = re.compile(r'\x1b\[[0-9;?]*[ -/]*[@-~]')

DEFAULT_MODELS = [
    {'id': 'claude-opus-5-5', 'display_name': 'Claude Opus 5.5'},
    {'id': 'claude-sonnet-5-5', 'display_name': 'Claude Sonnet 5.5'},
    {'id': 'claude-haiku-5-5', 'display_name': 'Claude Haiku 5.5'},
    {'id': 'claude-opus-4-6', 'display_name': 'Claude Opus 4.6'},
    {'id': 'claude-sonnet-4-6', 'display_name': 'Claude Sonnet 4.6'},
    {'id': 'claude-haiku-4-5', 'display_name': 'Claude Haiku 4.5'},
]


def _proc_status_field(field):
    try:
        with open('/proc/self/status', 'r', encoding='utf-8') as fh:
            for line in fh:
                if line.startswith(field):
                    return line.split()[1]
    except OSError:
        pass
    return None


def _verify_zero_capabilities():
    left = {f[:-1]: _proc_status_field(f) for f in CAP_FIELDS}
    if any(val != ZERO_CAPS for val in left.values()):
        raise SystemExit('refusing to run: capabilities not fully cleared: %s' % left)


def _drop_capabilities():
    class Header(ctypes.Structure):
        _fields_ = [('version', ctypes.c_uint32), ('pid', ctypes.c_int)]

    class Data(ctypes.Structure):
        _fields_ = [(name, ctypes.c_uint32) for name in ('effective', 'permitted', 'inheritable') * 2]

    header = Header(CAPABILITY_VERSION, 0)
    data = Data()
    ctypes.memset(ctypes.byref(data), 0, ctypes.sizeof(data))
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.syscall(CAPSET, ctypes.byref(header), ctypes.byref(data)) != 0:
        raise SystemExit('refusing to run: cannot drop capabilities (%s)' % os.strerror(ctypes.get_errno()))
    if libc.prctl(PR_CAP_AMBIENT, PR_CAP_AMBIENT_CLEAR_ALL, 0, 0, 0) != 0:
        raise SystemExit('refusing to run: cannot clear ambient capabilities (%s)' % os.strerror(ctypes.get_errno()))
    _verify_zero_capabilities()


def _take_private_hostname():
    if os.environ.get('CLGW_CONTAINER') == '1':
        _verify_zero_capabilities()
        hostname = socket.gethostname().strip()
        if not 0 < len(hostname) <= 63:
            raise SystemExit('refusing to run: container has no valid hostname')
        return hostname
    hostname = open('/etc/hostname', 'r', encoding='utf-8').read().strip()
    if not 0 < len(hostname) <= 63:
        raise SystemExit('refusing to run: environment has no private hostname')
    try:
        os.unshare(os.CLONE_NEWUTS)
        socket.sethostname(hostname)
    except OSError as err:
        raise SystemExit('refusing to run: cannot set private hostname (%s)' % err)
    _drop_capabilities()
    if socket.gethostname() != hostname:
        raise SystemExit('refusing to run: private hostname did not take effect')
    return hostname


def _hash_obj(obj):
    raw = json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(',', ':')).encode('utf-8')
    return hashlib.sha256(raw).hexdigest()[:24]


def _fold_history_to_blocks(messages):
    """Fold prior multi-turn history into clean user content blocks on cold start (Tier 3)."""
    if not messages:
        return [{'type': 'text', 'text': 'Continue.'}]
    if len(messages) == 1 and messages[0].get('role') == 'user':
        blocks = messages[0].get('content')
        if isinstance(blocks, list) and blocks:
            return _sanitize_user_blocks(blocks)
        return [{'type': 'text', 'text': str(blocks or '')}]

    lines = []
    tail_images = []
    for idx, msg in enumerate(messages):
        role = str(msg.get('role') or 'user')
        is_last_user = (idx == len(messages) - 1 and role == 'user')
        content = msg.get('content')
        if isinstance(content, str):
            if is_last_user:
                lines.append('[Current User Request]\n' + content)
            else:
                lines.append('[%s]\n%s' % (role.capitalize(), content))
            continue
        parts = []
        for blk in (content if isinstance(content, list) else []):
            if not isinstance(blk, dict):
                continue
            btype = blk.get('type')
            if btype == 'text' and blk.get('text'):
                parts.append(str(blk['text']))
            elif btype == 'thinking' and blk.get('thinking'):
                continue
            elif btype == 'image':
                if is_last_user:
                    tail_images.append(blk)
                else:
                    parts.append('[Image attached earlier]')
            elif btype == 'tool_use':
                parts.append('[Tool Call %s (%s): %s]' % (
                    blk.get('name') or '', blk.get('id') or '',
                    json.dumps(blk.get('input') or {}, ensure_ascii=False)))
            elif btype == 'tool_result':
                c = blk.get('content')
                ctext = c if isinstance(c, str) else json.dumps(c or '', ensure_ascii=False)
                err_tag = ' ERROR' if blk.get('is_error') else ''
                parts.append('[Tool Result%s (%s): %s]' % (err_tag, blk.get('tool_use_id') or '', ctext))
        if parts:
            header = '[Current User Request]' if is_last_user else '[%s]' % role.capitalize()
            lines.append(header + '\n' + '\n'.join(parts))

    out = [{'type': 'text', 'text': '\n\n'.join(lines) if lines else 'Continue.'}]
    out.extend(tail_images)
    return out


def _sanitize_user_blocks(blocks):
    out = []
    for blk in blocks or []:
        if isinstance(blk, str):
            out.append({'type': 'text', 'text': blk})
        elif isinstance(blk, dict):
            btype = blk.get('type')
            if btype == 'text':
                out.append({'type': 'text', 'text': str(blk.get('text') or '')})
            elif btype == 'image' and isinstance(blk.get('source'), dict):
                out.append(blk)
            elif btype == 'tool_result':
                c = blk.get('content')
                ctext = c if isinstance(c, str) else json.dumps(c or '', ensure_ascii=False)
                out.append({'type': 'text', 'text': '[Tool Result (%s): %s]' % (blk.get('tool_use_id') or '', ctext)})
    return out or [{'type': 'text', 'text': ''}]


class SessionSlot:
    """Tracks one live warm `ClaudeProcess` inside `EnvDaemon`."""

    def __init__(self, slot_id, session_key, proc, system_hash, tools_hash, prefix_hashes):
        self.slot_id = slot_id
        self.session_key = session_key
        self.proc = proc
        self.system_hash = system_hash
        self.tools_hash = tools_hash
        self.prefix_hashes = list(prefix_hashes)
        self.busy = False
        self.last_used = time.monotonic()


class CacheTree:
    """Persistent LRU map from conversation `prefix_hash` -> `{session_id, chain_uuid, system_hash}`."""

    def __init__(self, path, max_entries=MAX_CACHE_TREE_ENTRIES):
        self.path = Path(path)
        self.max_entries = int(max_entries)
        self.entries = OrderedDict()
        self._load()

    def _load(self):
        raw = load_json(self.path, {})
        items = raw.get('entries') if isinstance(raw, dict) else None
        if isinstance(items, list):
            for item in items[-self.max_entries:]:
                if isinstance(item, dict) and item.get('prefix_hash') and item.get('session_id'):
                    self.entries[str(item['prefix_hash'])] = item

    def _save(self):
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            data = {'version': 1, 'entries': list(self.entries.values())}
            atomic_write(self.path, json.dumps(data, ensure_ascii=False, separators=(',', ':')) + '\n', mode=0o600)
        except OSError:
            pass

    def record(self, prefix_hash, session_id, chain_uuid, system_hash, model=''):
        if not prefix_hash or not session_id:
            return
        self.entries.pop(prefix_hash, None)
        self.entries[prefix_hash] = {
            'prefix_hash': str(prefix_hash),
            'session_id': str(session_id),
            'chain_uuid': str(chain_uuid or ''),
            'system_hash': str(system_hash or ''),
            'model': str(model or ''),
            'updated_at': int(time.time()),
        }
        while len(self.entries) > self.max_entries:
            self.entries.popitem(last=False)
        self._save()

    def lookup_deepest(self, prefix_hashes, system_hash):
        """Return `(match_index, entry)` for the longest matching prefix with same `system_hash`."""
        for idx in range(len(prefix_hashes) - 1, -1, -1):
            ph = prefix_hashes[idx]
            entry = self.entries.get(ph)
            if entry is not None and entry.get('system_hash', '') == system_hash:
                self.entries.move_to_end(ph)
                return idx, entry
        return -1, None


class EnvDaemon:
    def __init__(self, name, home_dir=None, work_dir=None, tmp_dir=None, sock_path=None,
                 egress_path=None, max_workers=None, relay_http=RELAY_HTTP_PORT,
                 relay_socks=RELAY_SOCKS_PORT, skip_isolation=False):
        self.name = check_name(name)
        self.home_dir = Path(home_dir or os.environ.get('CLGW_HOME_DIR') or env_home(name))
        self.work_dir = Path(work_dir or os.environ.get('CLGW_WORKSPACE_DIR') or env_work(name))
        self.tmp_dir = Path(tmp_dir or os.environ.get('CLGW_TMP_DIR') or env_tmp(name))
        self.sock_path = Path(sock_path or os.environ.get('CLGW_ENV_SOCK') or env_sock(name))
        self.egress_path = Path(egress_path or os.environ.get('CLGW_EGRESS_SOCK') or egress_sock(name))
        self.max_workers = max(1, min(MAX_WORKERS_LIMIT, int(max_workers or os.environ.get('CLGW_MAX_WORKERS') or 3)))
        self.relay_http = int(relay_http)
        self.relay_socks = int(relay_socks)
        self.skip_isolation = bool(skip_isolation)

        self.hostname = socket.gethostname()
        self.runtime_info = {}
        self.claude_bin = ''
        self.relay_servers = []
        self.rpc_server = None
        self.reap_task = None

        self.slots = OrderedDict()     # slot_id -> SessionSlot
        self._slot_seq = 0
        self._slot_lock = asyncio.Lock()
        state_dir = Path(os.environ.get('CLGW_STATE_DIR') or (self.home_dir / '.cache' / 'session-state'))
        self.cache_tree = CacheTree(state_dir / 'cache_tree.json')
        self.last_rate_limits = {}
        self.cached_models = []
        self.started_at = time.time()

    def _child_env(self):
        http_p = 'http://127.0.0.1:%d' % self.relay_http
        socks_p = 'socks5h://127.0.0.1:%d' % self.relay_socks
        no_p = 'localhost,127.0.0.1'
        env = {
            'PATH': '/usr/local/bin:/usr/bin:/bin',
            'HOME': str(self.home_dir),
            'USER': 'dev',
            'LOGNAME': 'dev',
            'TMPDIR': str(self.tmp_dir),
            'CLAUDE_CONFIG_DIR': str(self.home_dir / '.claude'),
            'HTTP_PROXY': http_p,
            'HTTPS_PROXY': http_p,
            'ALL_PROXY': socks_p,
            'NO_PROXY': no_p,
            'http_proxy': http_p,
            'https_proxy': http_p,
            'all_proxy': socks_p,
            'no_proxy': no_p,
            'DISABLE_AUTOUPDATER': '1',
            'DISABLE_ERROR_REPORTING': '1',
            'NO_COLOR': '1',
            'LANG': os.environ.get('CLGW_LOCALE') or os.environ.get('LANG') or 'en_US.UTF-8',
            'LC_ALL': os.environ.get('CLGW_LOCALE') or os.environ.get('LC_ALL') or 'en_US.UTF-8',
        }
        if os.environ.get('TZ'):
            env['TZ'] = os.environ['TZ']
        return env

    async def start(self):
        if not self.skip_isolation:
            self.hostname = _take_private_hostname()
        self.runtime_info = runtime.verify(full=False)
        self.claude_bin = runtime.binary()
        self.home_dir.mkdir(parents=True, exist_ok=True)
        (self.home_dir / '.claude').mkdir(parents=True, exist_ok=True)
        self.work_dir.mkdir(parents=True, exist_ok=True)
        self.tmp_dir.mkdir(parents=True, exist_ok=True)

        self.relay_servers = await relay.serve(
            self.name, egress_path=self.egress_path,
            http_port=self.relay_http, socks_port=self.relay_socks,
        )
        allowed = {os.geteuid(), 0}
        gid = None
        if not self.skip_isolation:
            gw_uid_env = os.environ.get('CLGW_GATEWAY_UID')
            gw_gid_env = os.environ.get('CLGW_GATEWAY_GID')
            if gw_uid_env and gw_uid_env.isdigit():
                allowed.add(int(gw_uid_env))
            else:
                try:
                    allowed.add(uid_of(GW_USER))
                except KeyError:
                    allowed.add(GW_UID)
            if gw_gid_env and gw_gid_env.isdigit():
                gid = int(gw_gid_env)
            else:
                try:
                    gid = gid_of(GW_GROUP)
                except KeyError:
                    gid = GW_UID
        self.sock_path.parent.mkdir(parents=True, exist_ok=True)
        self.rpc_server = rpc.Server(self.sock_path, self.dispatch, allowed_uids=allowed, gid=gid, mode=0o660)
        await self.rpc_server.start()
        self.reap_task = asyncio.create_task(self._reaper_loop())
        log('envd', 'environment %s ready on %s (hostname=%s, max_workers=%d)' % (
            self.name, self.sock_path, self.hostname, self.max_workers))

    async def stop(self):
        if self.reap_task is not None:
            self.reap_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self.reap_task
        for slot in list(self.slots.values()):
            await slot.proc.close()
        self.slots.clear()
        if self.rpc_server is not None:
            self.rpc_server.close()
            if self.rpc_server.server is not None:
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(self.rpc_server.server.wait_closed(), timeout=3.0)
        for srv in self.relay_servers:
            srv.close()
            await srv.wait_closed()

    async def _reaper_loop(self):
        while True:
            await asyncio.sleep(REAP_INTERVAL)
            now_mono = time.monotonic()
            to_close = []
            async with self._slot_lock:
                for sid, slot in list(self.slots.items()):
                    if slot.busy:
                        continue
                    if not slot.proc.is_alive():
                        to_close.append(self.slots.pop(sid))
                        continue
                    idle = now_mono - slot.last_used
                    limit = PARK_IDLE_SECONDS if slot.proc.has_parked_tools() else WORKER_IDLE_SECONDS
                    if idle >= limit:
                        to_close.append(self.slots.pop(sid))
            for slot in to_close:
                await slot.proc.close()

    async def _evict_if_full(self):
        """Must be called with `self._slot_lock` held."""
        to_close = []
        # First drop any dead slots
        for sid, slot in list(self.slots.items()):
            if not slot.busy and not slot.proc.is_alive():
                to_close.append(self.slots.pop(sid))
        while len(self.slots) >= self.max_workers:
            victim_id = None
            # Prefer evicting idle non-parked slots first, then oldest idle parked slot
            for sid, slot in self.slots.items():
                if not slot.busy and not slot.proc.has_parked_tools():
                    victim_id = sid
                    break
            if victim_id is None:
                for sid, slot in self.slots.items():
                    if not slot.busy:
                        victim_id = sid
                        break
            if victim_id is None:
                break
            to_close.append(self.slots.pop(victim_id))
        return to_close

    def _next_slot_id(self):
        self._slot_seq += 1
        return 'slot-%d' % self._slot_seq

    def _find_warm_parked_slot(self, session_key, tool_output_ids):
        """Tier 1a: match an idle warm slot parked on the exact incoming tool_use_id set."""
        if not tool_output_ids:
            return None
        wanted = set(tool_output_ids)
        candidates = []
        for slot in self.slots.values():
            if slot.busy or not slot.proc.is_alive():
                continue
            expected = set(slot.proc.expected_tool_ids())
            if expected and expected.issubset(wanted):
                candidates.append((0 if slot.session_key == session_key else 1, -slot.last_used, slot))
        if not candidates:
            return None
        candidates.sort(key=lambda item: (item[0], item[1]))
        return candidates[0][2]

    def _find_warm_continuation_slot(self, session_key, system_hash, prefix_hashes):
        """Tier 1b: match an idle warm non-parked slot whose history is an exact prefix of incoming."""
        best = None
        for slot in self.slots.values():
            if slot.busy or not slot.proc.is_alive() or slot.proc.has_parked_tools():
                continue
            if slot.system_hash != system_hash:
                continue
            slen = len(slot.prefix_hashes)
            if slen == 0 or len(prefix_hashes) <= slen:
                continue
            if prefix_hashes[slen - 1] == slot.prefix_hashes[-1]:
                score = (0 if slot.session_key == session_key else 1, -slen, -slot.last_used)
                if best is None or score < best[0]:
                    best = (score, slen, slot)
        return (best[1], best[2]) if best is not None else (0, None)

    async def _run_turn(self, params, emit):
        session_key = str(params.get('session_key') or 'default')
        model = str(params.get('model') or 'claude-sonnet-5-5')
        effort = params.get('effort')
        thinking = params.get('thinking')
        system_prompt = params.get('system_prompt')
        append_system_prompt = params.get('append_system_prompt')
        tools = list(params.get('tools') or [])
        tool_aliases = dict(params.get('tool_aliases') or {})
        messages = list(params.get('messages') or [])
        prefix_hashes = list(params.get('prefix_hashes') or [])
        trailing_tool_outputs = list(params.get('trailing_tool_outputs') or [])
        trailing_user_blocks = list(params.get('trailing_user_blocks') or [])
        timeout = float(params.get('timeout') or 600)

        system_hash = _hash_obj({'s': system_prompt, 'a': append_system_prompt})
        tools_hash = _hash_obj([{'n': t.get('wire_name') or t.get('name'), 's': t.get('input_schema')} for t in tools])
        tool_output_ids = [str(o.get('tool_use_id') or o.get('call_id') or '') for o in trailing_tool_outputs if o.get('tool_use_id') or o.get('call_id')]

        slot = None
        mode = 'cold'
        delta_messages = messages
        to_close = []

        async with self._slot_lock:
            # Tier 1a: exact parked tool_use continuation
            parked_slot = self._find_warm_parked_slot(session_key, tool_output_ids)
            if parked_slot is not None:
                parked_slot.busy = True
                self.slots.move_to_end(parked_slot.slot_id)
                slot = parked_slot
                mode = 'parked_tool_resume'
            else:
                # Tier 1b: warm idle session delta continuation
                matched_len, cont_slot = self._find_warm_continuation_slot(session_key, system_hash, prefix_hashes)
                if cont_slot is not None:
                    cont_slot.busy = True
                    self.slots.move_to_end(cont_slot.slot_id)
                    slot = cont_slot
                    mode = 'warm_continue'
                    delta_messages = messages[matched_len:]
                else:
                    to_close = await self._evict_if_full()

        for dead in to_close:
            await dead.proc.close()

        # Tier 2 / Tier 3: spawn fresh or `--resume` / `--fork-session --resume-session-at` process
        if slot is None:
            resume_sid = None
            fork_flag = False
            resume_at_uuid = None

            match_idx, entry = self.cache_tree.lookup_deepest(prefix_hashes[:-1], system_hash) if len(prefix_hashes) > 1 else (-1, None)
            if entry is not None:
                cand_sid = entry['session_id']
                cand_uuid = entry.get('chain_uuid') or ''
                # Check whether another live slot already owns `cand_sid`
                sid_in_use = any(s.proc.session_id == cand_sid and s.proc.is_alive() for s in self.slots.values())
                resume_sid = cand_sid
                if cand_uuid:
                    fork_flag = True
                    resume_at_uuid = cand_uuid
                    mode = 'disk_fork'
                elif sid_in_use:
                    fork_flag = True
                    mode = 'disk_fork'
                else:
                    mode = 'disk_resume'
                delta_messages = messages[match_idx + 1:]

            proc = claude_rpc.ClaudeProcess(
                self.claude_bin,
                cwd=self.work_dir,
                env=self._child_env(),
                model=model,
                effort=effort,
                thinking=thinking,
                system_prompt=system_prompt,
                append_system_prompt=append_system_prompt,
                tools=tools,
                tool_aliases=tool_aliases,
                resume=resume_sid,
                fork_session=fork_flag,
                resume_session_at=resume_at_uuid,
            )
            try:
                init_res = await proc.start(timeout=WORKER_START_TIMEOUT)
                self._cache_models_from_init(init_res)
            except Exception as err:
                await proc.close()
                # If disk resume/fork failed (e.g. transcript pruned), transparently fall back to Tier 3 cold start
                if resume_sid is not None:
                    log('envd', 'disk %s failed (%s); falling back to cold start' % (mode, err))
                    mode = 'cold_fallback'
                    delta_messages = messages
                    proc = claude_rpc.ClaudeProcess(
                        self.claude_bin,
                        cwd=self.work_dir,
                        env=self._child_env(),
                        model=model,
                        effort=effort,
                        thinking=thinking,
                        system_prompt=system_prompt,
                        append_system_prompt=append_system_prompt,
                        tools=tools,
                        tool_aliases=tool_aliases,
                    )
                    init_res = await proc.start(timeout=WORKER_START_TIMEOUT)
                    self._cache_models_from_init(init_res)
                else:
                    raise

            slot = SessionSlot(self._next_slot_id(), session_key, proc, system_hash, tools_hash, prefix_hashes)
            slot.busy = True
            async with self._slot_lock:
                self.slots[slot.slot_id] = slot

        try:
            # Apply live model / effort / tool updates on warm reused slots
            if mode == 'warm_continue':
                if model and slot.proc.model != model:
                    await slot.proc.set_model(model)
                if effort and slot.proc.effort != effort:
                    await slot.proc.set_effort(effort)
                if tools_hash != slot.tools_hash:
                    await slot.proc.update_tools(tools, tool_aliases=tool_aliases)
                    slot.tools_hash = tools_hash

            if mode == 'parked_tool_resume':
                result = await slot.proc.resume_tool_outputs(
                    trailing_tool_outputs,
                    extra_user_blocks=trailing_user_blocks,
                    on_event=emit,
                    timeout=timeout,
                )
            else:
                blocks = _fold_history_to_blocks(delta_messages)
                result = await slot.proc.send_user_turn(blocks, on_event=emit, timeout=timeout)

            # Update rate-limit cache
            if result.get('rate_limits'):
                self.last_rate_limits.update(result['rate_limits'])

            # Record assistant anchor in cache_tree for future Tier 1b / Tier 2 resume & fork!
            assistant_uuid = result.get('assistant_uuid') or ''
            sid = result.get('session_id') or slot.proc.session_id
            # Build expected next prefix hash covering incoming messages + this assistant reply
            reply_msg = {'role': 'assistant', 'content': _build_canonical_assistant_content(result)}
            next_prefix_hash = proto_common.extend_prefix_hash(prefix_hashes[-1] if prefix_hashes else '', reply_msg)
            updated_hashes = list(prefix_hashes) + [next_prefix_hash]
            slot.prefix_hashes = updated_hashes
            slot.last_used = time.monotonic()

            if sid and result.get('stop_reason') != 'error':
                # Only record fork anchor when turn ended cleanly (or at completed assistant msg)
                if result.get('stop_reason') != 'tool_use':
                    self.cache_tree.record(next_prefix_hash, sid, assistant_uuid, system_hash, model=result.get('model') or model)

            result['cache_mode'] = mode
            return result
        except Exception:
            # Drop unhealthy slot so no corrupted process lingers
            async with self._slot_lock:
                self.slots.pop(slot.slot_id, None)
            await slot.proc.close()
            raise
        finally:
            slot.busy = False
            slot.last_used = time.monotonic()
            if not slot.proc.is_alive():
                async with self._slot_lock:
                    self.slots.pop(slot.slot_id, None)

    def _cache_models_from_init(self, init_res):
        models = (init_res or {}).get('models')
        if not isinstance(models, list) or not models:
            return
        # Always preserve canonical `claude-*` model IDs so upstream panels (`fetch-models`)
        # do not collapse to CLI shorthand aliases (`default`, `opus`, `fable`, `sonnet`, `haiku`).
        merged = []
        seen = set()
        for item in DEFAULT_MODELS:
            mid = str(item['id'])
            seen.add(mid)
            merged.append(dict(item))
        for m in models:
            if isinstance(m, dict):
                mid = str(m.get('value') or m.get('id') or m.get('model') or '').strip()
                if mid.startswith('claude-') and mid not in seen:
                    seen.add(mid)
                    merged.append({
                        'id': mid,
                        'display_name': str(m.get('displayName') or m.get('name') or mid),
                        'description': str(m.get('description') or ''),
                    })
            elif isinstance(m, str):
                mid = m.strip()
                if mid.startswith('claude-') and mid not in seen:
                    seen.add(mid)
                    merged.append({'id': mid, 'display_name': mid})
        self.cached_models = merged

    async def _auth_status(self):
        proc = await asyncio.create_subprocess_exec(
            self.claude_bin, 'auth', 'status',
            cwd=self.work_dir,
            env=self._child_env(),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
        )
        try:
            stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=20.0)
        except asyncio.TimeoutError:
            with contextlib.suppress(OSError):
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            await proc.wait()
            return {'signed_in': False, 'error': 'auth status timed out'}
        raw = (stdout or b'').decode('utf-8', 'replace').strip()
        err = (stderr or b'').decode('utf-8', 'replace').strip()
        try:
            doc = json.loads(raw)
            if isinstance(doc, dict):
                return {
                    'signed_in': bool(doc.get('loggedIn', False)),
                    'auth_method': doc.get('authMethod'),
                    'api_provider': doc.get('apiProvider'),
                    'email': doc.get('email'),
                    'org_id': doc.get('orgId'),
                    'org_name': doc.get('orgName'),
                    'subscription_type': doc.get('subscriptionType'),
                }
        except ValueError:
            pass
        creds = self.home_dir / '.claude' / '.credentials.json'
        return {
            'signed_in': proc.returncode == 0 and ('logged in' in raw.lower() or creds.is_file()),
            'raw': (raw or err)[:300],
            'returncode': proc.returncode,
        }

    async def _login(self, method, emit, input_queue=None):
        """Run official `claude auth login` (or `claude setup-token`) inside a PTY over the isolated egress."""
        cmd = [self.claude_bin, 'setup-token'] if method == 'setup-token' else [self.claude_bin, 'auth', 'login']
        master_fd, slave_fd = pty.openpty()
        env = self._child_env()
        env['BROWSER'] = 'false'
        env['TERM'] = 'xterm-256color'
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            cwd=self.work_dir,
            env=env,
            stdin=slave_fd,
            stdout=slave_fd,
            stderr=slave_fd,
            start_new_session=True,
        )
        os.close(slave_fd)
        seen_urls = set()
        chunks = []
        loop = asyncio.get_running_loop()
        done_read = asyncio.Event()

        def _on_pty_readable():
            try:
                data = os.read(master_fd, 4096)
            except OSError:
                data = b''
            if not data:
                loop.remove_reader(master_fd)
                done_read.set()
                return
            text = ANSI_RE.sub('', data.decode('utf-8', 'replace'))
            chunks.append(text)
            emit({'type': 'output', 'text': text})
            for m in URL_RE.finditer(''.join(chunks[-8:])):
                url = m.group(0).rstrip('.,;)')
                if url not in seen_urls:
                    seen_urls.add(url)
                    emit({'type': 'browser_url', 'url': url})

        async def _pump_stdin():
            if input_queue is None:
                return
            try:
                while True:
                    item = await input_queue.get()
                    if item is None:
                        return
                    data = str(item).encode('utf-8')
                    os.write(master_fd, data)
            except (OSError, asyncio.CancelledError):
                return

        loop.add_reader(master_fd, _on_pty_readable)
        stdin_task = asyncio.create_task(_pump_stdin())
        try:
            await asyncio.wait_for(proc.wait(), timeout=LOGIN_TIMEOUT)
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(done_read.wait(), timeout=1.0)
        except asyncio.TimeoutError:
            with contextlib.suppress(OSError):
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            await proc.wait()
            raise rpc.RpcError('login_timeout', 'claude login timed out after %ds' % LOGIN_TIMEOUT)
        finally:
            stdin_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await stdin_task
            with contextlib.suppress(Exception):
                loop.remove_reader(master_fd)
            with contextlib.suppress(OSError):
                os.close(master_fd)

        auth = await self._auth_status()
        return {
            'ok': proc.returncode == 0 or bool(auth.get('signed_in')),
            'returncode': proc.returncode,
            'auth': auth,
        }

    async def _logout(self):
        proc = await asyncio.create_subprocess_exec(
            self.claude_bin, 'auth', 'logout',
            cwd=self.work_dir,
            env=self._child_env(),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
        )
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=20.0)
        # Drop any warm sessions holding old credentials
        async with self._slot_lock:
            old = list(self.slots.values())
            self.slots.clear()
        for slot in old:
            await slot.proc.close()
        return {
            'ok': proc.returncode == 0,
            'output': ((stdout or b'') + (stderr or b'')).decode('utf-8', 'replace').strip()[:300],
        }

    async def _probe_egress(self):
        """Verify PrivateNetwork isolation + egress proxy reachability to Anthropic."""
        def _http_probe(host, path):
            conn = http.client.HTTPSConnection('127.0.0.1', self.relay_http, timeout=20,
                                               context=ssl.create_default_context())
            conn.set_tunnel(host, 443)
            try:
                conn.request('GET', path, headers={'Host': host, 'User-Agent': 'claude-gateway-probe'})
                resp = conn.getresponse()
                body = resp.read(1024).decode('utf-8', 'replace').strip()
                return {'status': resp.status, 'body': body[:200]}
            finally:
                conn.close()

        direct_blocked = False
        try:
            s = socket.create_connection(('1.1.1.1', 443), timeout=2)
            s.close()
        except OSError:
            direct_blocked = True

        ip_res = await asyncio.to_thread(_http_probe, 'api.ipify.org', '/?format=json')
        anth_res = await asyncio.to_thread(_http_probe, 'api.anthropic.com', '/v1/messages')
        return {
            'hostname': self.hostname,
            'direct_blocked': direct_blocked,
            'egress_ip': ip_res,
            'anthropic': {'status': anth_res.get('status')},
        }

    async def dispatch(self, connection, request, emit):
        op = request.get('op')
        params = request.get('params') or {}
        if op == 'ping':
            return {'ok': True, 'name': self.name, 'hostname': self.hostname}
        if op == 'status':
            out = {
                'name': self.name,
                'hostname': self.hostname,
                'runtime': self.runtime_info,
                'max_workers': self.max_workers,
                'active_slots': len(self.slots),
                'busy_slots': sum(1 for s in self.slots.values() if s.busy),
                'parked_slots': sum(1 for s in self.slots.values() if s.proc.has_parked_tools()),
                'cache_tree_entries': len(self.cache_tree.entries),
                'rate_limits': dict(self.last_rate_limits),
                'uptime_seconds': int(time.time() - self.started_at),
            }
            if params.get('auth'):
                out['auth'] = await self._auth_status()
            return out
        if op == 'probe':
            return await self._probe_egress()
        if op == 'models':
            if not self.cached_models:
                # Probe live model list via a quick initialize if signed in
                proc = claude_rpc.ClaudeProcess(self.claude_bin, cwd=self.work_dir, env=self._child_env())
                try:
                    init_res = await proc.start(timeout=20.0)
                    self._cache_models_from_init(init_res)
                except Exception:
                    pass
                finally:
                    await proc.close()
            return {'data': list(self.cached_models or DEFAULT_MODELS)}
        if op == 'rate_limits':
            return {'rate_limits': dict(self.last_rate_limits)}
        if op == 'login':
            return await self._login(params.get('method') or 'oauth', emit, input_queue=request.get('_input_queue'))
        if op == 'logout':
            return await self._logout()
        if op == 'reset_workers':
            async with self._slot_lock:
                idle_slots = [s for sid, s in list(self.slots.items()) if not s.busy and self.slots.pop(sid, None)]
            for slot in idle_slots:
                await slot.proc.close()
            return {'ok': True, 'closed': len(idle_slots)}
        if op == 'run':
            return await self._run_turn(params, emit)
        raise rpc.RpcError('unknown_op', 'unsupported op: %r' % op)


def _build_canonical_assistant_content(result):
    blocks = []
    if result.get('text'):
        blocks.append({'type': 'text', 'text': str(result['text'])})
    for tc in result.get('tool_calls') or []:
        blocks.append({
            'type': 'tool_use',
            'id': str(tc.get('id') or tc.get('call_id') or ''),
            'name': str(tc.get('name') or ''),
            'input': tc.get('input') if isinstance(tc.get('input'), dict) else {},
        })
    return blocks


def _extend_prefix_hash(prev_hash, message):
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
    return _hash_obj({'p': prev_hash, 'r': message.get('role'), 'b': norm_blocks})


async def _serve(name):
    daemon = EnvDaemon(name)
    await daemon.start()
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    try:
        await stop.wait()
    finally:
        await daemon.stop()


def main(name):
    asyncio.run(_serve(name))
