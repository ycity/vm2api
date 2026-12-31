"""Environment daemon: runs inside one environment's sandboxed systemd unit.

Start-up order matters and every step refuses to continue if it fails: take the private hostname and
give back the one capability the unit starts with, verify the official runtime, start the relay, then
open the control socket. Workers are the CLI's own `acp` processes, launched the way T3 Code launches
them, one request per process at a time. Nothing here opens the files the CLI keeps in its profile."""
import asyncio
import contextlib
import ctypes
import json
import math
import os
import platform
import pwd
import re
import shutil
import socket
import struct
import sys
import time
import uuid

from . import acp, mcp_bridge, relay, rpc, runtime
from .common import (GW_GROUP, GW_USER, PYTHON, RELAY_HTTP_PORT, RELAY_SOCKS_PORT, WORKER_IDLE_SECONDS,
                     WORKER_START_TIMEOUT, env_home, env_sock, env_tmp, env_work, gemini_dir, gid_of, log)

def _capset_syscall(machine=None):
    arch = (machine if machine is not None else platform.machine()).lower()
    if arch in ('aarch64', 'arm64'):
        return 91   # Linux aarch64 __NR_capset
    return 126      # Linux x86_64 __NR_capset


CAPSET = _capset_syscall()
CAPABILITY_VERSION = 0x20080522
PR_CAP_AMBIENT, PR_CAP_AMBIENT_CLEAR_ALL = 47, 4
REAP_INTERVAL = 30
LOGIN_TIMEOUT = 15 * 60
LOGIN_URL = re.compile(r'https://accounts\.google\.com/\S+')
LOGGED_IN = re.compile(r'Logged in as (\S+)')
AUTH_TIMEOUT = 45
USAGE_SLUG = re.compile(r'^[A-Za-z0-9][A-Za-z0-9._:-]{0,99}$')
ACP_AGENT_NAME = 'gateway'
ACP_AGENT_SLUG = re.compile(r'^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$')
# Official Antigravity CLI ignores `_meta.disable_built_in_tools` on its default agent and still
# exposes IDE coding/shell/file/search tools. A custom main agent placed under
# `~/.gemini/config/agents/gateway.md` and launched with `--agent gateway
# --include-default-customizations=false` strips built-in tools and the IDE preamble natively
# without patching the official binary.
# Note: Antigravity CLI 1.6.x does not support a `disallowedTools` frontmatter key (only `tools: []`
# and `excludeDefaultComponents: true`); `manage_task` is injected unconditionally by
# `ManageTaskToolConverter` unless server-side Mendel flag `manage_task_force_disable` is set, and
# rare calls to it are intercepted and retried cleanly by `gateway.py`'s `LeakedToolRetry`.
GATEWAY_AGENT_MD = """\
---
name: gateway
description: Stateless API gateway model endpoint with bridged MCP tools only.
mainAgent: true
tools: []
inheritMcp: true
excludeDefaultComponents: true
---

Follow the system and conversation instructions provided in each session accurately and directly. Never invoke `manage_task`, `list_resources`, `read_resource`, or any built-in agent tool. Only invoke `call_mcp_tool` on `ServerName: "bridge"` when a conversation tool from `<tools>` is needed.
"""
USAGE_MIN_VERSION = (1, 5, 22)    # the first release with `agy usage`, the command T3 Code runs
# The CLI's quota command keeps what it writes under these names of the profile's data directory: one
# conversation of its own per run. The agent processes write conversations there too.
USAGE_LITTER = ('conversations', 'brain', 'implicit', 'log')
# A run that has been asked to stop normally frees its worker within a second or two. A request that
# arrives meanwhile waits that long for the worker instead of starting another agent process, because
# a process started at that moment was once seen never to answer its first session.
WIND_DOWN_WAIT = 15
# How long an agent that was asked to stop gets before its worker is taken away, so that one that
# ignores the cancel cannot hold a worker until the request's own deadline.
CANCEL_GRACE = 20
SESSION_IDLE_SECONDS = 24 * 3600
SESSION_WAIT_SECONDS = 25
ACTIVE_SESSION_PROTECT_SECONDS = 300
MAX_CACHED_SESSIONS = 48
MEI_STALE_SECONDS = 1200
# Each ACP session writes per-session artifacts under conversations/, brain/ and annotations/, plus
# worker logs under log/ and occasional crash logs under crashes/. Because envd only reuses open
# in-memory sessions (idle up to 24h) and never reloads older ones from disk, expired artifacts can be
# pruned periodically without touching credentials or global indexes.
PROFILE_RETENTION_SECONDS = 48 * 3600
PROFILE_SWEEP_INTERVAL = 600
PROFILE_SESSION_DIRS = ('conversations', 'brain', 'annotations')
PROFILE_AUX_DIRS = ('crashes',)
LOG_PID_RE = re.compile(r'-(\d+)\.log$')
PROBE_HOST = 'www.google.com'
HTTPS_PROBE = ("import http.client\n"
               "c = http.client.HTTPSConnection('127.0.0.1', %d, timeout=30)\n"
               "c.set_tunnel('%s', 443)\n"
               "c.request('GET', '/generate_204')\n"
               "print(c.getresponse().status)\n" % (RELAY_HTTP_PORT, PROBE_HOST))
EXIT_PROBE = ("import http.client, re\n"
              "c = http.client.HTTPSConnection('127.0.0.1', %d, timeout=30)\n"
              "c.set_tunnel('www.cloudflare.com', 443)\n"
              "c.request('GET', '/cdn-cgi/trace')\n"
              "found = re.search(r'^ip=(\\S+)$', c.getresponse().read().decode('ascii', 'replace'), re.M)\n"
              "print(found.group(1) if found else '')\n" % RELAY_HTTP_PORT)


def _why(problem):
    """A short reason for any exception that reaches a probe result."""
    return getattr(problem, 'strerror', None) or type(problem).__name__


def _retention_seconds(raw):
    """Parse AGW_PROFILE_RETENTION_HOURS into seconds (0 disables; positive values >= 1h)."""
    if raw is None or not str(raw).strip():
        return PROFILE_RETENTION_SECONDS
    try:
        hours = float(str(raw).strip())
    except ValueError:
        return PROFILE_RETENTION_SECONDS
    if not math.isfinite(hours):
        return PROFILE_RETENTION_SECONDS
    if hours <= 0:
        return 0
    return max(3600, int(hours * 3600))


def _acp_agent_name(raw):
    """Parse AGW_ACP_AGENT (None -> default 'gateway'; empty string disables custom agent)."""
    if raw is None:
        return ACP_AGENT_NAME
    cleaned = str(raw).strip()
    if not cleaned:
        return ''
    return cleaned if ACP_AGENT_SLUG.match(cleaned) else ACP_AGENT_NAME


def _is_older_than(path, cutoff):
    """Whether `path` and every non-symlink entry nested inside it is older than `cutoff`."""
    try:
        info = path.lstat()
    except OSError:
        return False
    if info.st_mtime >= cutoff:
        return False
    if not path.is_dir() or path.is_symlink():
        return True
    unreadable = False

    def on_error(_err):
        nonlocal unreadable
        unreadable = True

    for root, dirs, files in os.walk(path, onerror=on_error, followlinks=False):
        if unreadable:
            return False
        for name in (*dirs, *files):
            try:
                if os.lstat(os.path.join(root, name)).st_mtime >= cutoff:
                    return False
            except OSError:
                return False
    return not unreadable


def _entry_bytes(path):
    """Best-effort byte size of a file or directory without following symlinks."""
    try:
        info = path.lstat()
    except OSError:
        return 0
    if not path.is_dir() or path.is_symlink():
        return info.st_size
    total = 0
    for root, _dirs, files in os.walk(path, followlinks=False):
        for name in files:
            with contextlib.suppress(OSError):
                total += os.lstat(os.path.join(root, name)).st_size
    return total


def _remove_entry(path):
    size = _entry_bytes(path)
    try:
        if path.is_dir() and not path.is_symlink():
            shutil.rmtree(path)
        else:
            path.unlink()
        return True, size
    except OSError:
        return False, 0


def _at_least(version, wanted):
    """Whether a version such as `1.5.28` is `wanted` or newer. One that does not read as three
    numbers is taken to be old, so that a command it may not have is not tried."""
    found = re.match(r'(\d+)\.(\d+)\.(\d+)', str(version or ''))
    return bool(found) and tuple(int(part) for part in found.groups()) >= wanted


def _json_object(text):
    """The JSON document a command printed, or None. The CLI may say something before it. Taken as the
    last line that is one whole object, else as the whole output when that parses, else as the first
    complete object in it: never a smaller object inside the answer, such as one bucket of the quota
    report."""
    for candidate in reversed([line.strip() for line in text.splitlines() if line.strip()]):
        if candidate.startswith('{') and candidate.endswith('}'):
            with contextlib.suppress(ValueError):
                found = json.loads(candidate)
                if isinstance(found, dict):
                    return found
    with contextlib.suppress(ValueError):
        found = json.loads(text)
        if isinstance(found, dict):
            return found
    decoder = json.JSONDecoder()
    for match in re.finditer(r'\{', text):
        with contextlib.suppress(ValueError):
            return decoder.raw_decode(text, match.start())[0]
    return None


def _reset_time(raw):
    """A reset time as vm2api takes it: an ISO date, or None."""
    if not isinstance(raw, str) or not raw.strip():
        return None
    return raw.strip()[:64]


def usage_groups(payload):
    """The answer of the CLI's quota command in the shape vm2api keeps: one group per quota group, each
    with its windows. The command answers `{status, command: {name: 'usage', data: {groups: [{name,
    buckets: [{id, window, remaining_fraction, reset_time}]}]}}}`; a window is `{id, period: 5h | weekly,
    remaining_fraction, reset_at}`, and a fraction of exactly 0 is what makes vm2api hold an account
    back until the window resets."""
    if not isinstance(payload, dict):
        return []
    command = payload.get('command') if isinstance(payload.get('command'), dict) else payload
    data = command.get('data') if isinstance(command.get('data'), dict) else command
    groups, seen = [], set()
    entries = data.get('groups') if isinstance(data.get('groups'), list) else data.get('quotaGroups')
    for group in entries[:12] if isinstance(entries, list) else []:
        if not isinstance(group, dict):
            continue
        name = str(group.get('name') or group.get('displayName') or '').strip()[:128]
        windows = []
        buckets = group.get('buckets') if isinstance(group.get('buckets'), list) else []
        for bucket in buckets[:8]:
            if not isinstance(bucket, dict) or bucket.get('disabled') is True:
                continue
            identifier, period = bucket.get('id') or bucket.get('bucketId'), bucket.get('window')
            if not isinstance(identifier, str) or not USAGE_SLUG.match(identifier) or identifier in seen \
                    or period not in ('5h', 'weekly'):
                continue
            remaining = bucket.get('remaining_fraction') if bucket.get('remaining_fraction') is not None \
                else bucket.get('remainingFraction')
            if isinstance(remaining, bool) or not isinstance(remaining, (int, float)):
                continue
            seen.add(identifier)
            windows.append({'id': identifier, 'period': period, 'remaining_fraction': max(0.0, min(1.0, remaining)),
                            'reset_at': _reset_time(bucket.get('reset_time') or bucket.get('resetTime'))})
        if name and windows:
            groups.append({'name': name, 'windows': sorted(windows, key=lambda window: window['period'])})
    return groups


def _status(field):
    with open('/proc/self/status') as handle:
        for line in handle:
            if line.startswith(field):
                return line.split()[1]
    return None


ZERO = '0000000000000000'
DROPPED = ('CapEff:', 'CapPrm:', 'CapAmb:', 'CapInh:')


def _verify_zero_capabilities():
    left = {field[:-1]: _status(field) for field in DROPPED}
    if any(value != ZERO for value in left.values()):
        raise SystemExit('refusing to run: this environment could not give up its capability: %s' % left)


def _read_os_release():
    info = {}
    try:
        with open('/etc/os-release', 'r', encoding='utf-8') as fh:
            for raw in fh:
                line = raw.strip()
                if not line or line.startswith('#') or '=' not in line:
                    continue
                k, v = line.split('=', 1)
                info[k.strip()] = v.strip().strip('"').strip("'")
    except OSError:
        pass
    return info


def _drop_capabilities():
    """Ask for every capability set to be emptied. The version-3 format carries two 32-bit words per
    set, so the buffer is 24 bytes; anything shorter lets the kernel read past it into heap memory."""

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
    if os.environ.get('AGW_CONTAINER') == '1':
        _verify_zero_capabilities()
        hostname = socket.gethostname().strip()
        if not 0 < len(hostname) <= 63:
            raise SystemExit('refusing to run: container has no valid hostname')
        return hostname
    hostname = open('/etc/hostname').read().strip()
    if not 0 < len(hostname) <= 63:
        raise SystemExit('refusing to run: this environment has no private hostname')
    try:
        os.unshare(os.CLONE_NEWUTS)
        socket.sethostname(hostname)
    except OSError as problem:
        raise SystemExit('refusing to run: cannot take the private hostname (%s)' % problem)
    _drop_capabilities()
    if socket.gethostname() != hostname:
        raise SystemExit('refusing to run: the private hostname did not take effect')
    return hostname


class CachedSession:
    def __init__(self, session, workspace, model, thought, bridge_id=None, parked=False):
        self.session = session
        self.workspace = workspace
        self.model = model
        self.thought = thought
        self.bridge_id = bridge_id
        self.parked = parked
        self.last_used = time.monotonic()


class Worker:
    def __init__(self, number):
        self.number = number
        self.client = None
        self.busy = False
        self.starting = False
        self.idle_since = time.monotonic()
        self.spawned = 0
        self.sessions = {}
        self.pending_close = set()
        self.waiters = 0

    @property
    def usable(self):
        return self.client is not None and self.client.alive

    def describe(self):
        info = self.client.agent_info if self.client else {}
        return {'number': self.number, 'state': 'starting' if self.starting else 'busy' if self.busy else 'idle',
                'pid': self.client.process.pid if self.client else None, 'agent': info.get('name'),
                'agent_version': info.get('version'), 'spawned': self.spawned, 'sessions': len(self.sessions),
                'waiters': self.waiters,
                'idle_seconds': 0 if self.busy or self.starting else int(time.monotonic() - self.idle_since)}


class Daemon:
    def __init__(self, name):
        self.name = name
        self.home = env_home(name)
        self.tmp = env_tmp(name)
        self.work = env_work(name)
        self.max_workers = max(1, min(128, int(os.environ.get('AGW_MAX_WORKERS', '2'))))
        self.worker_idle_seconds = max(60, int(os.environ.get('AGW_WORKER_IDLE_SECONDS', str(WORKER_IDLE_SECONDS))))
        self.session_idle_seconds = max(60, int(os.environ.get('AGW_SESSION_IDLE_SECONDS', str(SESSION_IDLE_SECONDS))))
        self.session_wait_seconds = max(0.0, float(os.environ.get('AGW_SESSION_WAIT_SECONDS', str(SESSION_WAIT_SECONDS))))
        self.active_session_protect_seconds = max(
            0.0, float(os.environ.get('AGW_ACTIVE_SESSION_PROTECT_SECONDS', str(ACTIVE_SESSION_PROTECT_SECONDS)))
        )
        self.profile_retention_seconds = _retention_seconds(os.environ.get('AGW_PROFILE_RETENTION_HOURS'))
        self.acp_agent = _acp_agent_name(os.environ.get('AGW_ACP_AGENT'))
        self._last_profile_sweep = None
        self.workers = []
        self.next_number = 0
        self.changed = asyncio.Event()
        self.runs = {}
        self.winding = set()
        self.started = time.time()
        self.runtime = None
        self.hostname = None
        self.login_running = False
        self.last_login = 0        # when the last sign-in ended, whoever started it
        self.usage_running = False
        self.stats = {'spawned': 0, 'runs': 0, 'failed': 0}
        self.servers = []
        self.mcp_bridge = mcp_bridge.McpBridgeServer()

    def child_env(self):
        """The environment every CLI process gets: nothing inherited, everything set here."""
        home = str(self.home)
        proxy = 'http://127.0.0.1:%d' % RELAY_HTTP_PORT
        lang = os.environ.get('LANG') or 'en_US.UTF-8'
        env = {
            'PATH': '/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin',
            'HOME': home,
            'GEMINI_HOME': str(gemini_dir(self.name)),
            'TMPDIR': str(self.tmp),
            'SSH_CONNECTION': '127.0.0.1 0 127.0.0.1 0',
            'AGY_ACP_FORCE_FILE_STORAGE': '1',
            'AGY_CLI_DISABLE_AUTO_UPDATE': 'true',
            'PYTHONUNBUFFERED': '1',
            'ELECTRON_RUN_AS_NODE': '1',
            'HTTPS_PROXY': proxy, 'HTTP_PROXY': proxy, 'https_proxy': proxy, 'http_proxy': proxy,
            'NO_PROXY': '127.0.0.1,localhost', 'no_proxy': '127.0.0.1,localhost',
            'LANG': lang,
            'LC_ALL': os.environ.get('LC_ALL') or lang,
            'SSL_CERT_FILE': '/etc/ssl/certs/ca-certificates.crt',
        }
        if os.environ.get('TZ'):
            env['TZ'] = os.environ['TZ']
        return env

    def argv(self, *extra):
        return [self.runtime['path'], 'acp', '--gemini-dir', str(gemini_dir(self.name)), '--app-data-dir', 'antigravity-acp', *extra]

    def worker_argv(self):
        """Command for an ACP worker process. When `acp_agent` is set (default `gateway`), launch the
        official CLI with that custom tool-free main agent instead of the default IDE agent."""
        agent = getattr(self, 'acp_agent', None)
        if agent:
            return self.argv('--agent', agent, '--include-default-customizations=false')
        return self.argv()

    def _ensure_gateway_agent(self):
        """Write `~/.gemini/config/agents/gateway.md` when the managed custom agent is selected."""
        if getattr(self, 'acp_agent', None) != ACP_AGENT_NAME:
            return None
        root = gemini_dir(self.name)
        root.mkdir(mode=0o700, parents=True, exist_ok=True)
        config_dir = root / 'config'
        config_dir.mkdir(mode=0o700, exist_ok=True)
        agents_dir = config_dir / 'agents'
        agents_dir.mkdir(mode=0o700, exist_ok=True)
        target = agents_dir / ('%s.md' % ACP_AGENT_NAME)
        try:
            if target.is_file() and not target.is_symlink() and target.read_text(encoding='utf-8') == GATEWAY_AGENT_MD:
                return target
        except OSError:
            pass
        temp = agents_dir / ('.%s.%d.tmp' % (ACP_AGENT_NAME, os.getpid()))
        try:
            fd = os.open(str(temp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            try:
                os.write(fd, GATEWAY_AGENT_MD.encode('utf-8'))
            finally:
                os.close(fd)
            os.replace(temp, target)
        finally:
            with contextlib.suppress(OSError):
                temp.unlink()
        log('envd', 'wrote custom ACP agent definition %s' % target.name)
        return target

    def usage_argv(self):
        """`agy usage --json`: the CLI's own quota command since 1.5.22, and what T3 Code runs. It takes
        no flag for the profile: it always keeps its state in `antigravity-cli`, which `_link_profile`
        made the same as the `antigravity-acp` the agent processes were signed in under. A runtime older
        than that has no such command and is asked in print mode, which answers the same JSON."""
        if _at_least((self.runtime or {}).get('version'), USAGE_MIN_VERSION):
            return [self.runtime['path'], 'usage', '--json']
        return [self.runtime['path'], '-p', '/usage', '--output-format', 'json', '--print-timeout', '12s']

    def _link_profile(self):
        """The sign-in of this environment was made in ACP mode, which keeps its state in
        `antigravity-acp` in the profile. The quota command has no flag for that directory and always
        uses `antigravity-cli` next to it, so a symbolic link from one to the other is what lets the
        official command see the sign-in. A real directory of that name, left by a run before the link
        existed, is renamed rather than deleted."""
        root = gemini_dir(self.name)
        root.mkdir(mode=0o700, parents=True, exist_ok=True)
        link = root / 'antigravity-cli'
        if link.is_symlink():
            if os.readlink(link) == 'antigravity-acp':
                return
            link.unlink()
        elif link.exists():
            os.rename(link, link.with_name('antigravity-cli.before-link-%d' % int(time.time())))
        os.symlink('antigravity-acp', link)
        log('envd', 'linked antigravity-cli to antigravity-acp in the profile: the CLI can now report usage')

    def _litter(self):
        """What is present in the places the quota command writes to."""
        data = gemini_dir(self.name) / 'antigravity-acp'
        found = set()
        for part in USAGE_LITTER:
            folder = data / part
            if folder.is_dir():
                found.update(str(path.relative_to(data)) for path in folder.iterdir())
        return found

    def _sweep(self, before):
        """Remove what the quota command left behind since `before`: the conversation it keeps about its
        own run, and its log. Nothing there is written by an agent process while no turn runs, which is
        the only time the command is started."""
        data = gemini_dir(self.name) / 'antigravity-acp'
        removed = 0
        for name in self._litter() - before:
            path = data / name
            if name.startswith('log/') and not path.name.startswith('cli-'):
                continue                 # the logs of the agent processes are not ours to remove
            if path.is_dir() and not path.is_symlink():
                shutil.rmtree(path, ignore_errors=True)
            else:
                with contextlib.suppress(OSError):
                    path.unlink()
            removed += 1
        if removed:
            log('envd', 'removed %d item(s) the quota command left in the profile' % removed)

    def _profile_data_dir(self):
        home = getattr(self, 'home', None)
        return home / '.gemini' / 'antigravity-acp' if home is not None else None

    def _prune_profile(self, now_wall=None):
        """Remove expired per-session files, crash logs and closed worker logs from the profile
        without touching credentials, global indexes or active sessions."""
        retention = getattr(self, 'profile_retention_seconds', PROFILE_RETENTION_SECONDS)
        if retention <= 0 or getattr(self, 'usage_running', False) or getattr(self, 'login_running', False):
            return 0, 0
        data = self._profile_data_dir()
        if data is None or not data.is_dir():
            return 0, 0
        cutoff = (time.time() if now_wall is None else now_wall) - retention
        active_sessions = set()
        active_pids = set()
        for worker in self.workers:
            active_sessions.update(worker.sessions)
            active_sessions.update(worker.pending_close)
            proc = worker.client.process if worker.client is not None else None
            if proc is not None and getattr(proc, 'pid', None):
                active_pids.add(str(proc.pid))

        removed = 0
        freed = 0
        for part in PROFILE_SESSION_DIRS:
            folder = data / part
            if not folder.is_dir() or folder.is_symlink():
                continue
            try:
                entries = list(folder.iterdir())
            except OSError:
                continue
            for entry in entries:
                if entry.is_symlink():
                    continue
                sid = entry.name if entry.is_dir() else entry.name.split('.', 1)[0]
                if sid in active_sessions:
                    continue
                if _is_older_than(entry, cutoff):
                    ok, size = _remove_entry(entry)
                    if ok:
                        removed += 1
                        freed += size

        for part in PROFILE_AUX_DIRS:
            folder = data / part
            if not folder.is_dir() or folder.is_symlink():
                continue
            try:
                entries = list(folder.iterdir())
            except OSError:
                continue
            for entry in entries:
                if entry.is_symlink():
                    continue
                if _is_older_than(entry, cutoff):
                    ok, size = _remove_entry(entry)
                    if ok:
                        removed += 1
                        freed += size

        logs = data / 'log'
        if logs.is_dir() and not logs.is_symlink():
            try:
                entries = list(logs.iterdir())
            except OSError:
                entries = []
            for entry in entries:
                if entry.is_symlink() or not entry.is_file():
                    continue
                match = LOG_PID_RE.search(entry.name)
                if match and match.group(1) in active_pids:
                    continue
                if _is_older_than(entry, cutoff):
                    ok, size = _remove_entry(entry)
                    if ok:
                        removed += 1
                        freed += size

        if removed:
            log('envd', 'pruned %d expired profile item(s) older than %.1fh (freed %.1f MB)' % (
                removed, retention / 3600.0, freed / (1024.0 * 1024.0)))
        return removed, freed

    async def main(self):
        self.hostname = _take_private_hostname()
        self.runtime = runtime.verify()
        self._link_profile()
        self._ensure_gateway_agent()
        self._clear(self.work)
        self._clear(self.tmp)
        self.servers = await relay.serve(self.name)
        gw_uid = int(os.environ['AGW_GATEWAY_UID']) if os.environ.get('AGW_GATEWAY_UID') else pwd.getpwnam(GW_USER).pw_uid
        gw_gid = int(os.environ['AGW_GATEWAY_GID']) if os.environ.get('AGW_GATEWAY_GID') else gid_of(GW_GROUP)
        server = rpc.Server(env_sock(self.name), self.dispatch,
                            allowed_uids={0, gw_uid}, gid=gw_gid)
        await server.start()
        log('envd', 'ready: environment %s, hostname %s, runtime %s, agent %s, up to %d workers' % (
            self.name, self.hostname, self.runtime['version'], self.acp_agent or 'default', self.max_workers))
        while True:
            await asyncio.sleep(REAP_INTERVAL)
            await self._reap()

    @staticmethod
    def _clear(directory):
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        for path in directory.iterdir():
            if path.is_dir() and not path.is_symlink():
                shutil.rmtree(path, ignore_errors=True)
            else:
                try:
                    path.unlink()
                except OSError:
                    pass

    def _agent_log(self, worker):
        return lambda line: log('agent', 'w%d %s' % (worker.number, line))

    # ---- workers ---------------------------------------------------------------------------------

    async def spawn(self, worker):
        workspace = self.work / ('w%d' % worker.number)
        self._clear(workspace)
        self._ensure_gateway_agent()
        client = acp.AcpClient(self.worker_argv(), self.child_env(), str(workspace), on_stderr=self._agent_log(worker))
        started = time.monotonic()
        try:
            await client.start(timeout=WORKER_START_TIMEOUT)
        except asyncio.TimeoutError:
            raise rpc.RpcError('agent-start-timeout', 'the agent did not finish starting in %d seconds' % WORKER_START_TIMEOUT)
        except OSError as problem:
            raise rpc.RpcError('agent-start-failed', 'cannot start the runtime: %s' % _why(problem))
        worker.client = client
        worker.starting = False
        worker.spawned += 1
        self.stats['spawned'] += 1
        info = client.agent_info
        if info.get('name') != acp.AGENT_NAME:
            log('envd', 'warning: worker %d reports agent %r %r, expected %r' % (worker.number, info.get('name'), info.get('version'), acp.AGENT_NAME))
        log('envd', 'worker %d ready: %s %s, pid %d, %.1fs' % (
            worker.number, info.get('name'), info.get('version'), client.process.pid, time.monotonic() - started))

    def _has_protected_session(self, worker, now_mono):
        protect = max(0.0, float(getattr(self, 'active_session_protect_seconds', ACTIVE_SESSION_PROTECT_SECONDS)))
        if protect <= 0:
            return False
        return any((now_mono - entry.last_used) <= protect for entry in worker.sessions.values())

    def _worker_priority_key(self, worker, now_mono):
        protect = max(0.0, float(getattr(self, 'active_session_protect_seconds', ACTIVE_SESSION_PROTECT_SECONDS)))
        active_cnt = sum(
            1 for entry in worker.sessions.values()
            if protect > 0 and (now_mono - entry.last_used) <= protect
        )
        return (getattr(worker, 'waiters', 0), active_cnt, len(worker.sessions), worker.idle_since)

    async def acquire(self, prefer_dedicated=False):
        """An idle worker, a new one while there is room, otherwise wait for one to become free.

        While a cancelled run is still winding down, its worker is waited for first (see WIND_DOWN_WAIT).
        When `prefer_dedicated` is set (persistent stateful conversations), avoid piling onto an idle
        worker that already holds a recently active warm session while worker capacity remains."""
        waited = time.monotonic()
        while True:
            now_mono = time.monotonic()
            self.workers = [worker for worker in self.workers if worker.starting or worker.usable]
            idle = [worker for worker in self.workers if worker.usable and not worker.busy]
            if idle:
                # Prefer idle workers that do not have a warm-session waiter about to resume,
                # and for persistent sessions avoid workers holding recently active warm sessions
                # so concurrent conversations scale out instead of serializing on worker 1.
                unclaimed = [
                    worker for worker in idle
                    if getattr(worker, 'waiters', 0) == 0
                    and (not prefer_dedicated or not self._has_protected_session(worker, now_mono))
                ]
                if unclaimed:
                    worker = min(unclaimed, key=lambda item: self._worker_priority_key(item, now_mono))
                    worker.busy = True
                    return worker
                if len(self.workers) >= self.max_workers:
                    worker = min(idle, key=lambda item: self._worker_priority_key(item, now_mono))
                    worker.busy = True
                    return worker
            if len(self.workers) < self.max_workers:
                if self.winding and time.monotonic() - waited < WIND_DOWN_WAIT:
                    self.changed.clear()
                    try:
                        await asyncio.wait_for(self.changed.wait(), 1)
                    except asyncio.TimeoutError:
                        pass
                    continue
                self.next_number += 1
                worker = Worker(self.next_number)
                worker.busy = worker.starting = True
                self.workers.append(worker)
                try:
                    await self.spawn(worker)
                except BaseException:
                    self.workers.remove(worker)
                    self.changed.set()
                    raise
                return worker
            self.changed.clear()
            try:
                await asyncio.wait_for(self.changed.wait(), 5)
            except asyncio.TimeoutError:
                pass

    async def acquire_session(self, session_id):
        """Acquire the worker holding an open ACP session. If that worker is busy running another
        turn while other workers are free, wait up to `session_wait_seconds` before falling back to
        `session-miss` so concurrent turns do not evict and cold-start warm long-context sessions."""
        wait_limit = max(0.0, float(getattr(self, 'session_wait_seconds', SESSION_WAIT_SECONDS)))
        started = time.monotonic()
        deadline = started + wait_limit
        waited_on = None
        try:
            while True:
                self.workers = [worker for worker in self.workers if worker.starting or worker.usable]
                owner = next((worker for worker in self.workers if worker.usable and session_id in worker.sessions), None)
                if owner is None:
                    raise rpc.RpcError('session-miss', 'session %s is not open' % session_id)
                if not owner.busy:
                    owner.busy = True
                    waited = time.monotonic() - started
                    if waited >= 0.5:
                        log('envd', 'session %s waited %.1fs for worker %d and reused warm session' % (
                            session_id, waited, owner.number))
                    return owner
                if waited_on is not owner:
                    if waited_on is not None:
                        waited_on.waiters = max(0, getattr(waited_on, 'waiters', 1) - 1)
                    owner.waiters = getattr(owner, 'waiters', 0) + 1
                    waited_on = owner
                has_other_capacity = (any(worker.usable and not worker.busy for worker in self.workers)
                                      or len(self.workers) < self.max_workers)
                remaining = deadline - time.monotonic()
                if has_other_capacity and remaining <= 0:
                    raise rpc.RpcError('session-miss', 'session %s worker stayed busy for %.1fs while another worker is free' % (
                        session_id, wait_limit))
                timeout = min(remaining, 5.0) if has_other_capacity else 5.0
                self.changed.clear()
                try:
                    await asyncio.wait_for(self.changed.wait(), max(0.01, timeout))
                except asyncio.TimeoutError:
                    pass
        finally:
            if waited_on is not None:
                waited_on.waiters = max(0, getattr(waited_on, 'waiters', 1) - 1)

    async def _close_cached_entry(self, entry):
        try:
            await entry.session.close()
        except Exception:
            pass
        if getattr(entry, 'bridge_id', None):
            self.mcp_bridge.unregister(entry.bridge_id)
        shutil.rmtree(entry.workspace, ignore_errors=True)

    async def _drain_pending_closes(self, worker):
        while worker.pending_close:
            sid = worker.pending_close.pop()
            entry = worker.sessions.pop(sid, None)
            if entry is not None:
                await self._close_cached_entry(entry)

    async def _drop_session(self, session_id):
        for worker in list(self.workers):
            if session_id not in worker.sessions:
                continue
            if worker.busy or worker.starting or not worker.usable:
                worker.pending_close.add(session_id)
                return
            worker.busy = True
            try:
                entry = worker.sessions.pop(session_id, None)
                if entry is not None:
                    await self._close_cached_entry(entry)
            finally:
                worker.busy = False
                self.changed.set()
            return

    def release(self, worker, recycle=False):
        worker.busy = False
        worker.idle_since = time.monotonic()
        if (recycle or not worker.usable) and worker in self.workers:
            # Off the list at once, so that nothing is given to a worker on its way out.
            self.workers.remove(worker)
            asyncio.create_task(self._retire(worker))
        self.changed.set()

    async def _retire(self, worker):
        client, worker.client = worker.client, None
        entries = list(worker.sessions.values())
        worker.sessions.clear()
        worker.pending_close.clear()
        if worker in self.workers:
            self.workers.remove(worker)
        if client is not None:
            await client.close()
        for entry in entries:
            shutil.rmtree(entry.workspace, ignore_errors=True)
        self.changed.set()

    async def _reap(self):
        now_mono = time.monotonic()
        worker_idle = getattr(self, 'worker_idle_seconds', WORKER_IDLE_SECONDS)
        session_idle = getattr(self, 'session_idle_seconds', SESSION_IDLE_SECONDS)
        for worker in list(self.workers):
            if not (worker.usable and not (worker.busy or worker.starting)):
                continue
            if now_mono - worker.idle_since > worker_idle:
                log('envd', 'worker %d has been idle for %d minutes, stopping it' % (worker.number, worker_idle // 60))
                await self._retire(worker)
                continue
            expired = [sid for sid, entry in worker.sessions.items()
                       if sid in worker.pending_close or now_mono - entry.last_used > session_idle]
            if expired:
                worker.busy = True
                try:
                    for sid in expired:
                        worker.pending_close.discard(sid)
                        entry = worker.sessions.pop(sid, None)
                        if entry is not None:
                            await self._close_cached_entry(entry)
                finally:
                    worker.busy = False
                    self.changed.set()
        cutoff = time.time() - MEI_STALE_SECONDS
        tmp = getattr(self, 'tmp', None)
        if tmp is not None and tmp.is_dir():
            for path in tmp.iterdir():
                if path.is_dir() and path.name.startswith('_MEI') and path.stat().st_mtime < cutoff:
                    shutil.rmtree(path, ignore_errors=True)
        last_sweep = getattr(self, '_last_profile_sweep', None)
        if ((last_sweep is None or now_mono - last_sweep >= PROFILE_SWEEP_INTERVAL)
                and not getattr(self, 'usage_running', False)
                and not getattr(self, 'login_running', False)):
            self._last_profile_sweep = now_mono
            try:
                self._prune_profile()
            except Exception as problem:
                log('envd', 'profile prune failed: %s' % _why(problem))

    async def _auth_state(self):
        worker = await self.acquire()
        methods = [method.get('id') for method in worker.client.auth_methods if isinstance(method, dict)]
        method = 'oauth-personal' if not methods or 'oauth-personal' in methods else methods[0]
        recycled = False
        try:
            await worker.client.request('authenticate', {'methodId': method}, timeout=AUTH_TIMEOUT)
            return {'signed_in': True, 'method': method}
        except acp.AcpError as problem:
            return {'signed_in': False, 'method': method, 'code': problem.code, 'message': acp.scrub(problem, 200)}
        except asyncio.TimeoutError:
            recycled = True
            self.release(worker, recycle=True)
            return {'signed_in': 'unknown', 'method': method, 'message': 'authenticate did not answer in time; worker replaced'}
        except OSError as problem:
            return {'signed_in': False, 'method': method, 'message': 'worker failed: %s' % _why(problem)}
        finally:
            if not recycled:
                self.release(worker)

    # ---- ops -------------------------------------------------------------------------------------

    async def dispatch(self, connection, request, send):
        op = request.get('op')
        params = request.get('params') or {}
        if op == 'ping':
            # No CLI process is started for this; the gateway asks it of every environment every few seconds.
            return {'pong': True, 'name': self.name, 'hostname': self.hostname, 'login': self.last_login}
        if op == 'login':
            if not request.get('exclusive'):
                raise rpc.RpcError('bad-request', 'login needs its own connection')
            return await self.op_login(connection, send)
        handler = {'status': self.op_status, 'probe': self.op_probe, 'models': self.op_models,
                   'run': self.op_run, 'cancel': self.op_cancel, 'usage': self.op_usage}.get(op)
        if handler is None:
            raise rpc.RpcError('unknown-op', 'unknown op %r' % op)
        return await handler(params, send)

    async def op_status(self, params, send):
        state = {'name': self.name, 'hostname': self.hostname, 'pid': os.getpid(),
                 'max_workers': self.max_workers, 'acp_agent': self.acp_agent or None,
                 'cap_eff': _status('CapEff:'),
                 'runtime': {key: self.runtime[key] for key in ('version', 'sha256', 'size')}}
        if params.get('auth'):
            state['auth'] = await self._auth_state()
        # Taken last, so the workers shown are the ones that exist after the sign-in check above.
        state.update({'uptime': int(time.time() - self.started),
                      'workers': [worker.describe() for worker in self.workers],
                      'runs': len(self.runs), 'stats': dict(self.stats)})
        return state

    async def _direct(self, host, port):
        try:
            reader, writer = await asyncio.wait_for(asyncio.open_connection(host, port), 5)
        except asyncio.TimeoutError:
            return 'blocked (timeout)'
        except OSError as problem:
            return 'blocked (%s)' % _why(problem)
        writer.close()
        return 'REACHABLE'

    async def _dns(self):
        try:
            await asyncio.wait_for(asyncio.get_running_loop().run_in_executor(None, socket.getaddrinfo, PROBE_HOST, 443), 15)
            return 'RESOLVED'
        except asyncio.TimeoutError:
            return 'blocked (timeout)'
        except socket.gaierror as problem:
            return 'blocked (%s)' % _why(problem)

    async def _via_http(self):
        try:
            reader, writer = await asyncio.open_connection('127.0.0.1', RELAY_HTTP_PORT)
            request = 'CONNECT %s:443 HTTP/1.1\r\nHost: %s:443\r\n\r\n' % (PROBE_HOST, PROBE_HOST)
            writer.write(request.encode('ascii'))
            await writer.drain()
            status = (await asyncio.wait_for(reader.readline(), 45)).decode('latin-1').strip()
            reason = ''
            while True:
                line = await asyncio.wait_for(reader.readline(), 10)
                if line in (b'\r\n', b'\n', b''):
                    break
                if line.lower().startswith(b'x-agw-reason:'):
                    reason = line.decode('latin-1').split(':', 1)[1].strip()
            writer.close()
            return 'open' if ' 200 ' in status else 'refused (%s)' % (reason or status)
        except asyncio.TimeoutError:
            return 'no answer (timeout)'
        except OSError as problem:
            return 'failed (%s)' % _why(problem)

    async def _via_socks(self):
        try:
            reader, writer = await asyncio.open_connection('127.0.0.1', RELAY_SOCKS_PORT)
            name = PROBE_HOST.encode('idna')
            writer.write(b'\x05\x01\x00')
            await writer.drain()
            if await reader.readexactly(2) != b'\x05\x00':
                return 'refused (greeting)'
            writer.write(b'\x05\x01\x00\x03' + bytes([len(name)]) + name + struct.pack('!H', 443))
            await writer.drain()
            reply = await asyncio.wait_for(reader.readexactly(10), 45)
            writer.close()
            return 'open' if reply[1] == 0 else 'refused (socks reply %d)' % reply[1]
        except asyncio.TimeoutError:
            return 'no answer (timeout)'
        except (OSError, asyncio.IncompleteReadError) as problem:
            return 'failed (%s)' % _why(problem)

    async def _through(self, script):
        """Run a small HTTPS request inside this environment, through the whole chain, trusting only the
        system certificate store. Returns its output and, when that is empty, why."""
        try:
            process = await asyncio.create_subprocess_exec(
                PYTHON, '-I', '-B', '-c', script, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
                env={'SSL_CERT_FILE': '/etc/ssl/certs/ca-certificates.crt'})
            out, err = await asyncio.wait_for(process.communicate(), 60)
        except asyncio.TimeoutError:
            return '', 'no answer (timeout)'
        except OSError as problem:
            return '', 'failed (%s)' % _why(problem)
        lines = err.decode('utf-8', 'replace').strip().splitlines()
        return out.decode('ascii', 'replace').strip(), 'failed (%s)' % (acp.scrub(lines[-1] if lines else 'no output', 120))

    async def _via_https(self):
        """One real encrypted request through the whole chain."""
        out, failure = await self._through(HTTPS_PROBE)
        return 'ok (HTTP %s)' % out if out.isdigit() else failure

    async def _exit_ip(self):
        """The address the world sees when this environment goes out: proof of which egress it uses."""
        out, failure = await self._through(EXIT_PROBE)
        return out if re.fullmatch(r'[0-9a-fA-F.:]+', out) else 'not reported (%s)' % failure

    async def op_probe(self, params, send):
        """What this environment can see of the world and of itself. With `quick`, only whether one
        encrypted request goes through the whole chain: the answer the gateway needs before it keeps
        a new proxy binding."""
        if params.get('quick'):
            return {'https': await self._via_https()}
        hosts = [line.strip() for line in open('/etc/hosts').read().splitlines() if line.strip() and not line.startswith('#')]
        os_rel = _read_os_release()
        return {
            'uid': os.getuid(), 'gid': os.getgid(), 'groups': os.getgroups(),
            'container': os.environ.get('AGW_CONTAINER') == '1',
            'os_release': ('%s %s' % (os_rel.get('ID', ''), os_rel.get('VERSION_ID', ''))).strip() or None,
            'hostname': socket.gethostname(),
            'hostname_file': open('/etc/hostname').read().strip(),
            'hosts_file': hosts,
            'machine_id': open('/etc/machine-id').read().strip(),
            'interfaces': sorted(os.listdir('/sys/class/net')),
            'processes_visible': len([entry for entry in os.listdir('/proc') if entry.isdigit()]),
            'cap_eff': _status('CapEff:'), 'cap_amb': _status('CapAmb:'), 'no_new_privs': _status('NoNewPrivs:'),
            'runtime': {key: self.runtime[key] for key in ('version', 'sha256')},
            'direct_tcp': await self._direct('1.1.1.1', 443),
            'direct_tcp_v6': await self._direct('2606:4700:4700::1111', 443),
            'dns': await self._dns(),
            'relay_http': await self._via_http(),
            'relay_socks': await self._via_socks(),
            'https': await self._via_https(),
            'exit_ip': await self._exit_ip(),
        }

    async def op_models(self, params, send):
        worker = await self.acquire()
        session = acp.Session(worker.client)
        workspace = self.work / ('m-' + uuid.uuid4().hex[:8])
        recycle = False
        try:
            workspace.mkdir(mode=0o700)
            await session.new(str(workspace))
            return {'models': session.models, 'model': session.option_values('model'),
                    'thought_level': session.option_values('thought_level'),
                    'system_prompt_append': worker.client.supports_system_prompt_append(),
                    'http_mcp': worker.client.supports_http_mcp(),
                    'agent': worker.client.agent_info, 'capabilities': worker.client.agent_capabilities}
        except asyncio.TimeoutError:
            recycle = True
            raise
        finally:
            try:
                await session.close()
            except Exception:
                recycle = True
            finally:
                shutil.rmtree(workspace, ignore_errors=True)
                self.release(worker, recycle=recycle)

    async def op_run(self, params, send):
        resume_tool = params.get('resume_tool_result')
        blocks = params.get('blocks')
        if resume_tool is None:
            if not isinstance(blocks, list) or not blocks or any(
                    not isinstance(block, dict) or block.get('type') not in ('text', 'image') for block in blocks):
                raise rpc.RpcError('bad-request', 'blocks must be a non-empty list of ACP text and image blocks')
        elif not isinstance(resume_tool, dict) or not params.get('reuse_session_id'):
            raise rpc.RpcError('bad-request', 'resume_tool_result requires reuse_session_id and a result dict')
        # The gateway names the run so that it can cancel it later; ours is used when it does not.
        run_id = params.get('run_id') if re.fullmatch(r'[A-Za-z0-9_-]{1,48}', str(params.get('run_id') or '')) else uuid.uuid4().hex[:12]
        # Known before a worker is waited for, so that a cancel also reaches a run still in the queue.
        self.runs[run_id] = [None, asyncio.current_task()]
        try:
            if params.get('close_session_id'):
                await self._drop_session(params['close_session_id'])
            for sid in params.get('close_session_ids') or ():
                if sid and sid != params.get('close_session_id'):
                    await self._drop_session(sid)
            reuse_id = params.get('reuse_session_id')
            if reuse_id:
                worker = await self.acquire_session(reuse_id)
                return await self._turn(worker, run_id, params, send, reuse_id=reuse_id)
            prefer_dedicated = (bool(params['prefer_dedicated']) if 'prefer_dedicated' in params
                                else bool(params.get('keep_session')))
            for attempt in (1, 2):
                worker = await self.acquire(prefer_dedicated=prefer_dedicated)
                try:
                    return await self._turn(worker, run_id, params, send)
                except rpc.RpcError as problem:
                    # That worker has been replaced; the run gets one more on a fresh one.
                    if problem.code != 'agent-silent' or attempt == 2:
                        raise
                    log('envd', 'run %s: the agent never opened a session; trying once more on a new worker' % run_id)
        finally:
            self.runs.pop(run_id, None)
            self.winding.discard(run_id)

    async def _turn(self, worker, run_id, params, send, reuse_id=None):
        """One attempt at one run on one worker. A worker on which the agent stops answering before the
        prompt is even sent is replaced, because it has been seen to stay that way for good."""
        session, workspace, entry, bridge_id = None, None, None, None
        blocks = params.get('blocks') or []
        resume_tool = params.get('resume_tool_result')
        recycle, kept, outcome, clock, stages = False, False, 'answered', time.monotonic(), []
        seen, noticed = [], []

        def stage(name):
            stages.append('%s %.1fs' % (name, time.monotonic() - clock))

        def silent(verb, past):
            nonlocal recycle, outcome
            recycle, outcome = True, 'never %s' % past
            return rpc.RpcError('agent-silent', 'the agent did not %s within the time allowed' % verb)

        def forward(update):
            if not seen:
                seen.append(True)
                stage('first update')
            if isinstance(update, dict) and update.get('sessionUpdate') == 'notice':
                # The client says it takes notices, so the agent sends them: its own word on the state of
                # the session, never part of the answer. The heading is kept for the run's line in the
                # journal, shortened and scrubbed; compaction updates need no record.
                heading = update.get('title') or update.get('content') or ''
                if isinstance(heading, str) and heading.strip():
                    noticed.append('%s: %s' % (update.get('severity') or update.get('subtype') or 'notice',
                                               acp.scrub(heading, 120)))
            send({'type': 'update', 'update': update})

        try:
            if reuse_id:
                entry = worker.sessions.pop(reuse_id, None)
                if entry is None:
                    outcome = 'session miss'
                    raise rpc.RpcError('session-miss', 'session %s is no longer open' % reuse_id)
                session, workspace, bridge_id = entry.session, entry.workspace, entry.bridge_id
                if params.get('model') and entry.model and params['model'] != entry.model:
                    outcome = 'session model mismatch'
                    raise rpc.RpcError('session-miss', 'session %s uses a different model' % reuse_id)
                if resume_tool is not None:
                    if not entry.parked or session.parked_permission is None:
                        outcome = 'session not parked'
                        raise rpc.RpcError('session-miss', 'session %s is not parked on a tool call' % reuse_id)
                elif entry.parked or session.parked_permission is not None:
                    outcome = 'session parked mismatch'
                    raise rpc.RpcError('session-miss', 'session %s is parked awaiting a tool result' % reuse_id)
                self.runs[run_id][0] = session
                stage('reused')
                if resume_tool is None and params.get('thought') and params['thought'] != entry.thought:
                    try:
                        await session.set_thought(params['thought'])
                        entry.thought = params['thought']
                    except acp.AcpError:
                        send({'type': 'notice', 'text': 'the agent refused thought level %r and keeps its own' % params['thought']})
                    except asyncio.TimeoutError:
                        recycle, outcome = True, 'never took the thought level'
                        raise rpc.RpcError('session-miss', 'reused session did not take thought level in time') from None
            else:
                session = acp.Session(worker.client)
                self.runs[run_id][0] = session
                workspace = self.work / (('s-' + uuid.uuid4().hex[:12]) if params.get('keep_session') else ('r-' + run_id))
                workspace.mkdir(mode=0o700)
                mcp_servers = None
                if params.get('mcp_tools'):
                    bridge_obj, bridge_url = await self.mcp_bridge.register(
                        params['mcp_tools'], server_name=params.get('mcp_server_name'))
                    bridge_id = bridge_obj.bridge_id
                    mcp_servers = [{'type': 'http', 'name': bridge_obj.server_name, 'url': bridge_url, 'headers': []}]
                try:
                    await session.new(str(workspace), params.get('system_append'),
                                      disable_built_in_tools=bool(params.get('disable_built_in_tools')),
                                      mcp_servers=mcp_servers)
                except asyncio.TimeoutError:
                    raise silent('open a session', 'opened a session') from None
                stage('session')
                if params.get('require_system_append') and not session.system_append_accepted:
                    outcome = 'refused system prompt append'
                    raise rpc.RpcError('appendix-refused', 'the agent refused systemPrompt.append')
                if params.get('model'):
                    try:
                        await session.set_model(params['model'])
                    except acp.AcpError as problem:
                        # The caller's fault, not this environment's: the gateway answers 404 without blaming it.
                        outcome = 'refused the model'
                        raise rpc.RpcError('bad-model', 'the agent does not accept model %r (%s)' % (
                            params['model'], acp.scrub(problem, 120))) from None
                    except asyncio.TimeoutError:
                        raise silent('take the model', 'took the model') from None
                if params.get('thought'):
                    try:
                        await session.set_thought(params['thought'])
                    except acp.AcpError:
                        send({'type': 'notice', 'text': 'the agent refused thought level %r and keeps its own' % params['thought']})
                    except asyncio.TimeoutError:
                        raise silent('take the thought level', 'took the thought level') from None
                entry = CachedSession(session, workspace, params.get('model'), params.get('thought'), bridge_id=bridge_id)
            send({'type': 'started', 'worker': worker.number, 'model': entry.model, 'session_id': session.session_id,
                  'reused': bool(reuse_id), 'system_append_accepted': session.system_append_accepted,
                  'built_in_tools_disabled': session.built_in_tools_disabled})
            stage('ready')
            self.stats['runs'] += 1
            if resume_tool is not None:
                perm = session.parked_permission
                content_items = mcp_bridge.parts_to_mcp_content(resume_tool.get('content'))
                self.mcp_bridge.supply_result(bridge_id, perm['tool_name'], content_items,
                                              is_error=bool(resume_tool.get('is_error')))
                result = await session.resume_permission(forward, allow=True, timeout=params.get('timeout'))
            else:
                result = await session.run(blocks, forward, timeout=params.get('timeout'))
            parked = bool(isinstance(result, dict) and result.get('parked'))
            stop = result.get('stopReason') if isinstance(result, dict) else None
            send({'type': 'stop', 'stopReason': stop, 'parked': parked})
            entry.parked = parked
            if params.get('keep_session') and not getattr(session, 'interrupted', False) and stop != 'cancelled' and worker.usable:
                while len(worker.sessions) >= MAX_CACHED_SESSIONS:
                    oldest_id = min(worker.sessions, key=lambda sid: worker.sessions[sid].last_used)
                    await self._close_cached_entry(worker.sessions.pop(oldest_id))
                entry.last_used = time.monotonic()
                worker.sessions[session.session_id] = entry
                kept = True
            outcome = 'answered, stop %s%s%s' % (stop, ', parked' if parked else '', ', kept' if kept else '')
            out = {'stopReason': stop, 'result': result, 'session_id': session.session_id,
                   'reused': bool(reuse_id), 'system_append_accepted': session.system_append_accepted,
                   'built_in_tools_disabled': session.built_in_tools_disabled,
                   'parked': parked}
            if parked and isinstance(result, dict) and result.get('tool_call'):
                out['tool_call'] = result['tool_call']
            return out
        except asyncio.CancelledError:
            self.stats['failed'] += 1
            recycle, outcome = True, 'cancelled'
            raise
        except acp.AcpError as problem:
            self.stats['failed'] += 1
            outcome = 'agent error %s' % problem.code
            send({'type': 'error', 'code': problem.code, 'message': acp.scrub(problem, 200)})
            raise rpc.RpcError('agent-error', '%s: %s' % (problem.code, acp.scrub(problem, 200))) from None
        except asyncio.TimeoutError:
            self.stats['failed'] += 1
            recycle, outcome = True, 'did not finish before the deadline'
            send({'type': 'error', 'code': 'timeout', 'message': 'the agent did not finish before the deadline'})
            raise rpc.RpcError('timeout', 'the agent did not finish before the deadline') from None
        finally:
            if session is not None:
                recycle = recycle or getattr(session, 'interrupted', False)
            if not kept:
                if session is not None:
                    try:
                        await session.close()
                    except Exception:
                        recycle = True
                if bridge_id is not None:
                    self.mcp_bridge.unregister(bridge_id)
                if workspace is not None:
                    shutil.rmtree(workspace, ignore_errors=True)
            if not recycle and worker.usable:
                await self._drain_pending_closes(worker)
            self.release(worker, recycle=recycle)
            # One line per run: where its time went and what the agent noted about the session, never
            # what was said.
            log('envd', 'run %s on worker %d: %s%s (%s)%s' % (
                run_id, worker.number, outcome, ', worker replaced' if recycle else '',
                ', '.join(stages) or 'nothing staged', '; notices: ' + ' | '.join(noticed[:6]) if noticed else ''))

    async def op_cancel(self, params, send):
        entry = self.runs.get(params.get('run_id'))
        if entry is None:
            return {'found': False}
        session, task = entry
        self.winding.add(params.get('run_id'))
        if session is None or not session.session_id:
            # Still waiting for a worker or for its session: nothing is under way, so it is dropped now.
            task.cancel()
        else:
            session.client.notify('session/cancel', {'sessionId': session.session_id})
            asyncio.get_running_loop().call_later(CANCEL_GRACE, self._abandon, params.get('run_id'), task)
        return {'found': True}

    def _abandon(self, run_id, task):
        """CANCEL_GRACE seconds after a cancel: an agent still on that run loses its worker."""
        if run_id in self.runs and not task.done():
            log('envd', 'run %s did not stop within %d seconds of being cancelled; its worker is replaced' % (run_id, CANCEL_GRACE))
            task.cancel()

    async def op_login(self, connection, send):
        """Run the CLI's own `--login` inside the environment; the admin's terminal is its terminal."""
        if self.login_running:
            raise rpc.RpcError('busy', 'a login is already in progress for this environment')
        self.login_running = True
        workspace = self.work / 'login'
        self._clear(workspace)
        process = await asyncio.create_subprocess_exec(
            *self.argv('--login'), stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE, env=self.child_env(), cwd=str(workspace), limit=acp.LINE_LIMIT)

        async def pump(stream, label):
            while True:
                line = await stream.readline()
                if not line:
                    return
                text = line.decode('utf-8', 'replace').strip()
                found = LOGIN_URL.search(text)
                if found:
                    # The CLI prints the link indented. It goes to the admin whole and unredacted,
                    # or it cannot be opened; every other line is shortened as usual.
                    send({'type': 'url', 'url': found.group(0)})
                    continue
                account = LOGGED_IN.search(text)
                if account:
                    # Who signed in, for the panel that shows it. The line itself is not passed on.
                    send({'type': 'account', 'email': account.group(1)[:254]})
                send({'type': 'line', 'stream': label, 'text': acp.scrub(text)})

        pumps = [asyncio.create_task(pump(process.stdout, 'stdout')),
                 asyncio.create_task(pump(process.stderr, 'stderr'))]
        watch = asyncio.create_task(process.wait())
        deadline = time.monotonic() + LOGIN_TIMEOUT
        try:
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    send({'type': 'notice', 'text': 'login timed out after %d minutes' % (LOGIN_TIMEOUT // 60)})
                    process.kill()
                    break
                feeding = asyncio.ensure_future(connection.recv())
                try:
                    await asyncio.wait({watch, feeding}, timeout=remaining, return_when=asyncio.FIRST_COMPLETED)
                finally:
                    feeding.cancel()
                    await asyncio.gather(feeding, return_exceptions=True)
                if watch.done() or feeding.cancelled():
                    break
                message = feeding.result()
                if message is None:
                    process.kill()
                    break
                text = message.get('input')
                if text is None:
                    process.stdin.close()
                else:
                    process.stdin.write((text if text.endswith('\n') else text + '\n').encode())
                    await process.stdin.drain()
            code = await watch
        except asyncio.CancelledError:
            raise
        finally:
            for task in pumps:
                task.cancel()
            if process.returncode is None:
                process.kill()
            await asyncio.gather(watch, *pumps, return_exceptions=True)
            self._clear(workspace)
            self.login_running = False
            self.last_login = time.time()
        send({'type': 'exit', 'code': code})
        if code == 0:
            # Retire pre-login idle workers so the post-login auth check and model discovery start a
            # fresh `agy acp` process with the newly saved OAuth token (a worker started while signed
            # out keeps an empty model catalog in memory).
            for worker in list(self.workers):
                if not worker.busy and not worker.starting:
                    await self._retire(worker)
        auth = await self._auth_state()
        send({'type': 'auth', 'auth': auth})
        return {'exit_code': code, 'auth': auth}

    async def op_usage(self, params, send):
        """What is left of the account's quota, from the official CLI's own `/usage` command, run in this
        environment like any other CLI process. Nothing here reads what the CLI keeps in its profile.
        The gateway asks for this far more seldom than the control plane asks it."""
        if self.usage_running:
            raise rpc.RpcError('busy', 'a usage query is already running for this environment')
        if self.runs:
            # Not beside a turn: the command writes into the same profile, and what it leaves is swept
            # only when no turn can have written there too.
            return {'ok': False, 'code': 'busy', 'message': 'a turn is in progress in this environment'}
        self.usage_running = True
        workspace = self.work / 'usage'
        self._clear(workspace)
        before = self._litter()
        limit = max(3, min(120, int(params.get('timeout') or 60)))
        try:
            process = await asyncio.create_subprocess_exec(
                *self.usage_argv(), stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE, env=self.child_env(), cwd=str(workspace),
                limit=acp.LINE_LIMIT)
            try:
                out, err = await asyncio.wait_for(process.communicate(), limit)
            except asyncio.TimeoutError:
                process.kill()
                await process.communicate()
                return {'ok': False, 'code': 'timeout', 'message': 'the usage query did not answer in %d seconds' % limit}
        except OSError as problem:
            return {'ok': False, 'code': 'spawn_failed', 'message': 'worker failed: %s' % _why(problem)}
        finally:
            self._clear(workspace)
            self.usage_running = False
        if not self.runs:
            self._sweep(before)
        lines = err.decode('utf-8', 'replace').strip().splitlines()
        data = _json_object(out.decode('utf-8', 'replace'))
        if process.returncode != 0 or not isinstance(data, dict):
            # The last line the CLI printed says why; it is shortened and scrubbed like every other line.
            return {'ok': False, 'code': 'usage_failed', 'message': acp.scrub(lines[-1] if lines else 'no output', 200)}
        return {'ok': True, 'quota_groups': usage_groups(data)}


def main(name):
    daemon = Daemon(name)
    try:
        asyncio.run(daemon.main())
    except KeyboardInterrupt:
        pass
    except (runtime.RuntimeProblem, OSError) as problem:
        log('envd', 'refusing to run: %s' % problem)
        sys.exit(1)
