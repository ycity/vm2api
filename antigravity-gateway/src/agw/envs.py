"""Environment lifecycle: accounts, directories, proxy binding and the two systemd units per environment.

An environment is one Google account. It owns two unprivileged accounts: `agw-<name>` runs the CLI
inside a private network namespace, `agwe-<name>` runs the egress process in the host network
namespace. They share one directory holding two sockets, and nothing else. Deleting an environment
deletes its accounts, its profile and its proxy binding; that is the only way an account changes here.
The egress proxy of an existing environment can be changed (`agw env proxy`); its account cannot.

This systemd (255) has no HostName= setting, so the environment daemon takes its own hostname at
start-up and immediately gives back the single capability the unit grants it for that purpose."""
import grp
import hashlib
import json
import os
import pwd
import re
import secrets
import shutil
import time
from pathlib import Path

try:
    from zoneinfo import ZoneInfo
except ImportError:
    ZoneInfo = None

from . import common, runtime
from .common import (ADMIN_DIR, ADMIN_SOCK, ENV_UID_MAX, ENV_UID_MIN, ETC, GATEWAY_PORT, GW_GROUP, GW_ID, GW_USER,
                     HOSTADMIN_SERVICE_UNIT, HOSTADMIN_SOCKET_UNIT, IDENTITY_DIR, LAUNCHER, PANEL_TITLE_RE, PYTHON, ROOT,
                     RUNNER, UNIT_DIR, VAR, VM2API_DIR, VM2API_ID_RE, atomic_write, egress_group, egress_sock_dir,
                     egress_user, env_group, env_home, env_sock, env_sock_dir, env_tmp, env_user, env_var_dir, env_work,
                     free_id_pair, gid_of, hosts_file, hostname_file, identity_dir, identity_file, is_valid_name,
                     load_registry, machine_id_file, need_root, now, proxy_file, read_json, run, save_registry, unit_names,
                     vm2api_id, write_json)
from .egress import parse_proxy

GATEWAY_UNIT = 'antigravity-gateway.service'
DOCKER_BIN = '/usr/bin/docker'
OS_DISTRO_IMAGES = (
    ('ubuntu', 'gw-ubuntu:24.04'),
    ('debian', 'gw-debian:13'),
)
OS_DISTRO_MAP = dict(OS_DISTRO_IMAGES)
ALL_GATEWAY_REGISTRIES = (
    Path('/etc/antigravity-gateway/envs.json'),
    Path('/etc/codex-gateway/registry.json'),
    Path('/etc/claude-gateway/registry.json'),
)
TZ_RE = re.compile(r'^[A-Za-z0-9._+-]+(?:/[A-Za-z0-9._+-]+)*$')

DEFAULTS = {'max_workers': 2, 'memory_max': '5G', 'cpu_quota': '300%'}
LAUNCHER_TEXT = '#!/bin/sh\nexec %s -I -B %s cli "$@"\n' % (PYTHON, RUNNER)
LIMITS = {'max_workers': (re.compile(r'^(?:[1-9]|[1-9]\d|1[01]\d|12[0-8])$'), 'a whole number from 1 to 128'),
          'memory_max': (re.compile(r'^[1-9]\d*(K|M|G)$'), 'a size such as 5G'),
          'cpu_quota': (re.compile(r'^([1-9]\d?|1\d\d|200|300|400)%$'), '10% to 400%')}


def docker_container_name(name):
    return 'agw-env-%s' % name


def docker_network_name(name):
    return 'agw-net-%s' % name


def empty_mask_dir():
    return VAR / 'empty-ro'


def _gen_mac():
    """Generate a locally-administered unicast MAC address (bit 1 set, bit 0 clear)."""
    first = (secrets.randbelow(256) & 0xFE) | 0x02
    rest = [secrets.randbelow(256) for _ in range(5)]
    return ':'.join('%02x' % b for b in ([first] + rest))


def validate_timezone(tz):
    raw = str(tz or '').strip()
    if not raw or len(raw) > 64 or '..' in raw or not TZ_RE.match(raw):
        return ''
    if ZoneInfo is not None:
        try:
            ZoneInfo(raw)
        except Exception:
            return ''
    return raw


def _docker_image_exists(image):
    if not Path(DOCKER_BIN).is_file():
        return False
    return run(DOCKER_BIN, 'image', 'inspect', image, check=False).returncode == 0


def available_os_distros():
    found = []
    for distro, image in OS_DISTRO_IMAGES:
        if _docker_image_exists(image):
            found.append((distro, image))
    return found


def _docker_available():
    return bool(available_os_distros())


def _normalize_distro(raw):
    val = str(raw or '').strip().lower()
    return val if val in OS_DISTRO_MAP else ''


def _collect_global_docker_envs(extra_registries=ALL_GATEWAY_REGISTRIES):
    items = []
    for path in extra_registries or ():
        try:
            doc = read_json(path, {})
        except Exception:
            continue
        envs_map = doc.get('envs') if isinstance(doc, dict) else None
        if not isinstance(envs_map, dict):
            continue
        for env_name, rec in envs_map.items():
            if not isinstance(rec, dict) or (rec.get('runtime_mode') or 'systemd') != 'docker':
                continue
            d = _normalize_distro(rec.get('os_distro'))
            if not d:
                img = str(rec.get('docker_image') or '').lower()
                if 'debian' in img:
                    d = 'debian'
                elif 'ubuntu' in img:
                    d = 'ubuntu'
            if d:
                items.append((str(rec.get('created') or ''), env_name, d))
    return items


def choose_os_distro(requested=None, local_envs=None, available=None, extra_registries=ALL_GATEWAY_REGISTRIES):
    """Pick `(os_distro, docker_image)` alternating Ubuntu and Debian across slots."""
    avail = list(available) if available is not None else available_os_distros()
    avail_map = dict(avail)
    if requested is not None and str(requested).strip():
        want = _normalize_distro(requested)
        if not want:
            raise ValueError('invalid os_distro %r (expected ubuntu or debian)' % (requested,))
        return want, avail_map.get(want) or OS_DISTRO_MAP[want]
    if not avail:
        return OS_DISTRO_IMAGES[0]
    if len(avail) == 1:
        return avail[0]
    distros = [d for d, _ in avail]

    local_counts = {d: 0 for d in distros}
    local_items = []
    for env_name, rec in (local_envs or {}).items():
        if not isinstance(rec, dict) or (rec.get('runtime_mode') or 'systemd') != 'docker':
            continue
        d = _normalize_distro(rec.get('os_distro'))
        if d in local_counts:
            local_counts[d] += 1
            local_items.append((str(rec.get('created') or ''), env_name, d))

    min_local = min(local_counts.values())
    cands = [d for d in distros if local_counts[d] == min_local]
    if len(cands) == 1:
        return cands[0], avail_map[cands[0]]

    global_items = _collect_global_docker_envs(extra_registries)
    global_counts = {d: 0 for d in cands}
    for _created, _ename, d in global_items:
        if d in global_counts:
            global_counts[d] += 1
    min_global = min(global_counts.values())
    cands = [d for d in cands if global_counts[d] == min_global]
    if len(cands) == 1:
        return cands[0], avail_map[cands[0]]

    history = local_items or global_items
    if history:
        last_d = sorted(history, key=lambda x: (x[0], x[1]))[-1][2]
        for d in cands:
            if d != last_d:
                return d, avail_map[d]
    return cands[0], avail_map[cands[0]]


def _ensure_docker_network(name):
    net = docker_network_name(name)
    if run(DOCKER_BIN, 'network', 'inspect', net, check=False).returncode != 0:
        run(DOCKER_BIN, 'network', 'create', '--internal', '--driver', 'bridge', net)
    return net


SYNTHETIC_PASSWD_BASE = """\
root:x:0:0:root:/root:/bin/bash
daemon:x:1:1:daemon:/usr/sbin:/usr/sbin/nologin
bin:x:2:2:bin:/bin:/usr/sbin/nologin
sys:x:3:3:sys:/dev:/usr/sbin/nologin
sync:x:4:65534:sync:/bin:/bin/sync
games:x:5:60:games:/usr/games:/usr/sbin/nologin
man:x:6:12:man:/var/cache/man:/usr/sbin/nologin
lp:x:7:7:lp:/var/spool/lpd:/usr/sbin/nologin
mail:x:8:8:mail:/var/mail:/usr/sbin/nologin
news:x:9:9:news:/var/spool/news:/usr/sbin/nologin
uucp:x:10:10:uucp:/var/spool/uucp:/usr/sbin/nologin
proxy:x:13:13:proxy:/bin:/usr/sbin/nologin
www-data:x:33:33:www-data:/var/www:/usr/sbin/nologin
backup:x:34:34:backup:/var/backups:/usr/sbin/nologin
list:x:38:38:Mailing List Manager:/var/list:/usr/sbin/nologin
irc:x:39:39:ircd:/run/ircd:/usr/sbin/nologin
_apt:x:42:65534::/nonexistent:/usr/sbin/nologin
nobody:x:65534:65534:nobody:/nonexistent:/usr/sbin/nologin
"""

SYNTHETIC_GROUP_BASE = """\
root:x:0:
daemon:x:1:
bin:x:2:
sys:x:3:
adm:x:4:
tty:x:5:
disk:x:6:
lp:x:7:
mail:x:8:
news:x:9:
uucp:x:10:
man:x:12:
proxy:x:13:
kmem:x:15:
dialout:x:20:
fax:x:21:
voice:x:22:
cdrom:x:24:
floppy:x:25:
tape:x:26:
sudo:x:27:
audio:x:29:
dip:x:30:
www-data:x:33:
backup:x:34:
operator:x:37:
list:x:38:
irc:x:39:
src:x:40:
shadow:x:42:
utmp:x:43:
video:x:44:
sasl:x:45:
plugdev:x:46:
users:x:100:
nogroup:x:65534:
"""


def _write_identity_files(name, hostname, euid, egid, timezone=''):
    """Write clean synthetic /etc identity files, preserving existing machine-id."""
    ident = identity_dir(name)
    ident.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(ident, 0o700)
    mid_path = machine_id_file(name)
    if mid_path.is_file():
        mid = mid_path.read_text(encoding='utf-8').strip() or secrets.token_hex(16)
    else:
        mid = secrets.token_hex(16)
    gw_gid = GW_ID
    try:
        gw_gid = gid_of(GW_GROUP)
    except KeyError:
        pass
    hosts_text = (
        '127.0.0.1 localhost %s\n'
        '::1 localhost ip6-localhost ip6-loopback\n'
    ) % hostname
    resolv_text = 'nameserver 1.1.1.1\n'
    passwd_text = SYNTHETIC_PASSWD_BASE + 'dev:x:%d:%d:Developer:/home/dev:/bin/bash\n' % (int(euid), int(egid))
    group_text = SYNTHETIC_GROUP_BASE + 'dev:x:%d:\nstaff:x:%d:dev\n' % (int(egid), int(gw_gid))
    tz_valid = validate_timezone(timezone) if timezone else ''
    atomic_write(hostname_file(name), (hostname + '\n').encode(), mode=0o644)
    atomic_write(mid_path, (mid + '\n').encode(), mode=0o644)
    atomic_write(hosts_file(name), hosts_text.encode(), mode=0o644)
    atomic_write(ident / 'resolv.conf', resolv_text.encode(), mode=0o644)
    atomic_write(ident / 'passwd', passwd_text.encode(), mode=0o644)
    atomic_write(ident / 'group', group_text.encode(), mode=0o644)
    atomic_write(ident / 'timezone', ((tz_valid or 'UTC') + '\n').encode(), mode=0o644)
    return mid

HARDENING = """\
PrivateTmp=yes
ProtectSystem=strict
ProtectHome=yes
ProtectProc=invisible
ProcSubset=pid
ProtectKernelTunables=yes
ProtectKernelModules=yes
ProtectControlGroups=yes
ProtectClock=yes
RestrictRealtime=yes
RestrictSUIDSGID=yes
LockPersonality=yes
NoNewPrivileges=yes
RestrictAddressFamilies=AF_UNIX
RestrictAddressFamilies=AF_INET
RestrictAddressFamilies=AF_INET6
RestrictAddressFamilies=AF_NETLINK
SystemCallArchitectures=native
SystemCallFilter=~@mount
SystemCallFilter=~setns
MemoryDenyWriteExecute=yes
UMask=0077
"""


def egress_unit(name):
    return '''[Unit]
Description=Antigravity gateway egress for environment {name}
After=network-online.target
Wants=network-online.target
StartLimitIntervalSec=0

[Service]
Type=simple
User={egress}
Group={egress}
ExecStart={python} -I -B {runner} egress {name}
Restart=always
RestartSec=5
TimeoutStopSec=15
{hardening}PrivateDevices=yes
RestrictNamespaces=yes
CapabilityBoundingSet=
ReadWritePaths={root}/egress
SyslogIdentifier=agw-egress-{name}

[Install]
WantedBy=multi-user.target
'''.format(name=name, egress=egress_user(name), python=PYTHON, runner=RUNNER, hardening=HARDENING,
           root=env_var_dir(name))


def env_unit(name, spec):
    root = env_var_dir(name)
    return '''[Unit]
Description=Antigravity gateway environment {name}
After=antigravity-egress-{name}.service
Wants=antigravity-egress-{name}.service
StartLimitIntervalSec=0

[Service]
Type=simple
User={user}
Group={group}
ExecStart={python} -I -B {runner} envd {name}
Restart=always
RestartSec=5
TimeoutStopSec=20
{hardening}PrivateNetwork=yes
DevicePolicy=closed
RestrictNamespaces=uts
CapabilityBoundingSet=CAP_SYS_ADMIN
AmbientCapabilities=CAP_SYS_ADMIN
ReadWritePaths={root}/home
ReadWritePaths={root}/tmp
ReadWritePaths={root}/work
ReadWritePaths={root}/sock
BindReadOnlyPaths={root}/identity/machine-id:/etc/machine-id
BindReadOnlyPaths={root}/identity/hostname:/etc/hostname
BindReadOnlyPaths={root}/identity/hosts:/etc/hosts
Environment=AGW_MAX_WORKERS={max_workers}
MemoryMax={memory_max}
CPUQuota={cpu_quota}
TasksMax={tasks_max}
SyslogIdentifier=agw-env-{name}

[Install]
WantedBy=multi-user.target
'''.format(name=name, user=env_user(name), group=env_group(name), python=PYTHON, runner=RUNNER,
           hardening=HARDENING, root=root, tasks_max=max(512, int(spec['max_workers']) * 128), **spec)


def env_unit_docker(name, entry):
    root = env_var_dir(name)
    ident = identity_dir(name)
    mask = empty_mask_dir()
    cname = docker_container_name(name)
    net = docker_network_name(name)
    euid = int(entry.get('uid') or common.lookup(env_user(name)).pw_uid)
    gw_uid = GW_ID
    gw_gid = GW_ID
    acct = common.lookup(GW_USER)
    if acct is not None:
        gw_uid, gw_gid = acct.pw_uid, acct.pw_gid
    max_workers = int(entry.get('max_workers') or DEFAULTS['max_workers'])
    memory_max = str(entry.get('memory_max') or DEFAULTS['memory_max'])
    cpu_quota = str(entry.get('cpu_quota') or DEFAULTS['cpu_quota'])
    tz_valid = validate_timezone(entry.get('timezone', ''))
    tasks_max = max(512, max_workers * 128)
    mem_docker = memory_max.strip().lower()
    cpus_val = max(0.25, int(cpu_quota.strip().rstrip('%')) / 100.0)
    hostname = entry.get('hostname') or name
    mac = entry.get('mac_address') or _gen_mac()
    image = entry.get('docker_image') or OS_DISTRO_MAP.get(
        _normalize_distro(entry.get('os_distro')), OS_DISTRO_IMAGES[0][1])

    cmd = [
        DOCKER_BIN, 'run', '--rm', '--init',
        '--name', cname,
        '--network', net,
        '--mac-address', mac,
        '--hostname', hostname,
        '--cgroupns=private',
        '--read-only',
        '--cap-drop', 'ALL',
        '--security-opt', 'no-new-privileges:true',
        '--user', '%d:%d' % (euid, euid),
        '--group-add', str(int(gw_gid)),
        '--memory', mem_docker,
        '--memory-swap', mem_docker,
        '--cpus', '%.2f' % cpus_val,
        '--pids-limit', str(tasks_max),
        '--tmpfs', '/tmp:rw,nosuid,nodev,size=512m',
        '--tmpfs', '/var/tmp:rw,nosuid,nodev,size=64m',
        '-e', 'AGW_CONTAINER=1',
        '-e', 'AGW_MAX_WORKERS=%d' % max_workers,
        '-e', 'AGW_HOME_DIR=/home/dev',
        '-e', 'AGW_WORKSPACE_DIR=/home/dev/workspace',
        '-e', 'AGW_TMP_DIR=/tmp',
        '-e', 'AGW_ENV_SOCK=/run/app/env.sock',
        '-e', 'AGW_EGRESS_SOCK=/run/egress/egress.sock',
        '-e', 'AGW_GATEWAY_UID=%d' % int(gw_uid),
        '-e', 'AGW_GATEWAY_GID=%d' % int(gw_gid),
        '-e', 'AGW_BINARY=/usr/local/bin/antigravity',
        '-e', 'AGW_RUNTIME_ACTIVE=/usr/local/lib/pyagent/runtime-active.json',
    ]
    if tz_valid:
        cmd += ['-e', 'TZ=%s' % tz_valid]
    cmd += ['-e', 'LANG=en_US.UTF-8', '-e', 'LC_ALL=en_US.UTF-8']
    cmd += [
        '-v', '%s/agw:/usr/local/lib/pyagent/agw:ro' % ROOT,
        '-v', '%s/run.py:/usr/local/lib/pyagent/run.py:ro' % ROOT,
        '-v', '%s/runtime/current/antigravity:/usr/local/bin/antigravity:ro' % ROOT,
        '-v', '%s/runtime/active.json:/usr/local/lib/pyagent/runtime-active.json:ro' % ROOT,
        '-v', '%s/home:/home/dev' % root,
        '-v', '%s/work:/home/dev/workspace' % root,
        '-v', '%s/sock:/run/app' % root,
        '-v', '%s/egress:/run/egress' % root,
        '-v', '%s/machine-id:/etc/machine-id:ro' % ident,
        '-v', '%s/passwd:/etc/passwd:ro' % ident,
        '-v', '%s/group:/etc/group:ro' % ident,
        '-v', '%s/hosts:/etc/hosts:ro' % ident,
        '-v', '%s/resolv.conf:/etc/resolv.conf:ro' % ident,
        '-v', '%s/timezone:/etc/timezone:ro' % ident,
        '-v', '%s:/sys/class/dmi:ro' % mask,
        '-v', '%s:/sys/devices/virtual/dmi:ro' % mask,
        '-v', '%s:/sys/bus/pci:ro' % mask,
        '-v', '%s:/sys/firmware:ro' % mask,
    ]
    if tz_valid:
        host_tz = Path('/usr/share/zoneinfo/%s' % tz_valid)
        if host_tz.is_file():
            cmd += ['-v', '%s:/etc/localtime:ro' % host_tz]
    cmd += [
        '--entrypoint', '/usr/bin/python3',
        image,
        '-I', '-B', '/usr/local/lib/pyagent/run.py', 'envd', name,
    ]
    exec_start = ' '.join(cmd)
    return '''[Unit]
Description=Antigravity gateway isolated Docker environment {name}
After=docker.service antigravity-egress-{name}.service
Requires=docker.service antigravity-egress-{name}.service
StartLimitIntervalSec=0

[Service]
Type=simple
ExecStartPre=-{docker} rm -f {cname}
ExecStartPre=/bin/sh -c '{docker} network inspect {net} >/dev/null 2>&1 || {docker} network create --internal --driver bridge {net}'
ExecStart={exec_start}
ExecStop=-{docker} stop -t 15 {cname}
Restart=always
RestartSec=5
TimeoutStopSec=25
SyslogIdentifier=agw-env-{name}

[Install]
WantedBy=multi-user.target
'''.format(name=name, docker=DOCKER_BIN, cname=cname, net=net, exec_start=exec_start)


def render_env_unit(name, entry):
    if (entry.get('runtime_mode') or 'systemd') == 'docker':
        return env_unit_docker(name, entry)
    spec = {k: entry.get(k, DEFAULTS[k]) for k in DEFAULTS}
    return env_unit(name, spec)


def gateway_unit():
    return '''[Unit]
Description=Antigravity gateway (model APIs over isolated Antigravity environments)
After=network.target
StartLimitIntervalSec=0

[Service]
Type=simple
User={user}
Group={group}
ExecStart={python} -I -B {runner} gateway
Restart=always
RestartSec=5
TimeoutStopSec=20
{hardening}PrivateDevices=yes
RestrictNamespaces=yes
CapabilityBoundingSet=
IPAddressDeny=any
IPAddressAllow=localhost
# The socket vm2api's control plane talks to lives there.
ReadWritePaths={var}/vm2api
MemoryMax=1G
CPUQuota=200%
SyslogIdentifier=agw-gateway

[Install]
WantedBy=multi-user.target
'''.format(user=GW_USER, group=GW_GROUP, python=PYTHON, runner=RUNNER, hardening=HARDENING, var=VAR)


def hostadmin_socket_unit():
    return '''[Unit]
Description=Antigravity gateway privileged helper (one root process per request)

[Socket]
ListenStream={socket}
SocketGroup={group}
SocketMode=0660
Accept=yes
MaxConnections=4
TimeoutSec=900

[Install]
WantedBy=sockets.target
'''.format(socket=ADMIN_SOCK, group=GW_GROUP)


def hostadmin_service_unit():
    # Unconfined on purpose: creating an environment means accounts, unit files and systemctl, the
    # same work `agw env create` does. The gateway can reach the socket and nothing else of it.
    return '''[Unit]
Description=Antigravity gateway privileged helper

[Service]
Type=simple
ExecStart={python} -I -B {runner} hostadmin
StandardInput=socket
StandardOutput=socket
StandardError=journal
TimeoutStartSec=600
TimeoutStopSec=15
UMask=0077
SyslogIdentifier=agw-hostadmin
'''.format(python=PYTHON, runner=RUNNER)


def _write_unit(name, text):
    unit = UNIT_DIR / name
    if not unit.exists() or unit.read_text() != text:
        atomic_write(unit, text.encode())
        return True
    return False


def ensure_base():
    """Directories, the gateway account, the launcher and the gateway unit. Safe to repeat."""
    need_root()
    if not RUNNER.is_file():
        raise SystemExit('%s is not deployed' % ROOT)
    account = common.lookup(GW_USER)
    if account is None:
        if GW_ID in {entry.pw_uid for entry in pwd.getpwall()} | {entry.gr_gid for entry in grp.getgrall()}:
            gid = free_id_pair(GW_ID, GW_ID + 99)
        else:
            gid = GW_ID
        run('groupadd', '--gid', str(gid), GW_GROUP)
        run('useradd', '--uid', str(gid), '--gid', GW_GROUP, '--no-create-home', '--home-dir', '/nonexistent',
            '--shell', '/usr/sbin/nologin', GW_USER)
    # /var/lib/antigravity-gateway/envs is traversable but not listable: environment names are not
    # for the environments themselves.
    for path, mode in ((ROOT, 0o755), (VAR, 0o711), (VAR / 'envs', 0o711), (ETC, 0o751), (ETC / 'envs', 0o711)):
        path.mkdir(mode=mode, parents=True, exist_ok=True)
        os.chown(path, 0, 0)
        os.chmod(path, mode)
    atomic_write(LAUNCHER, LAUNCHER_TEXT.encode(), mode=0o755)
    save_registry(load_registry())
    # The gateway owns the directory of the socket vm2api talks to; the helper's socket directory is
    # root's and systemd sets the socket's group; identity files are written by root and read by the group.
    account = common.lookup(GW_USER)
    for path, mode, uid, gid in ((VM2API_DIR, 0o750, account.pw_uid, account.pw_gid), (ADMIN_DIR, 0o755, 0, 0),
                                 (IDENTITY_DIR, 0o750, 0, gid_of(GW_GROUP))):
        path.mkdir(mode=mode, parents=True, exist_ok=True)
        os.chown(path, uid, gid)
        os.chmod(path, mode)
    rewritten = [name for name, text in ((GATEWAY_UNIT, gateway_unit()), (HOSTADMIN_SOCKET_UNIT, hostadmin_socket_unit()),
                                         (HOSTADMIN_SERVICE_UNIT, hostadmin_service_unit())) if _write_unit(name, text)]
    if rewritten:
        run('systemctl', 'daemon-reload', check=False)
    run('systemctl', 'enable', '--now', HOSTADMIN_SOCKET_UNIT, check=False, timeout=120)
    print('base ready: %s, %s, account %s (uid %d), launcher %s, unit %s, helper socket %s' % (
        ROOT, ETC, GW_USER, account.pw_uid, LAUNCHER, GATEWAY_UNIT, unit_state(HOSTADMIN_SOCKET_UNIT)))
    if GATEWAY_UNIT in rewritten:
        print('the gateway unit changed: apply it with: agw gateway restart')


def gateway_config():
    """The gateway's configuration, created with a fresh API key the first time."""
    path = ETC / 'gateway.json'
    if not path.exists():
        config = {'listen': '127.0.0.1:%d' % GATEWAY_PORT, 'api_keys': ['agw-' + secrets.token_urlsafe(32)],
                  'strategy': 'sticky', 'models': {}, 'effort': {}, 'environments': {}, 'vm2api': {}}
        write_json(path, config, mode=0o640, gid=gid_of(GW_GROUP))
    return path


def gateway(action):
    need_root()
    if action == 'init':
        path = gateway_config()
        run('systemctl', 'enable', '--now', GATEWAY_UNIT, timeout=120)
        time.sleep(1.5)
        print('gateway %s; configuration %s (mode 0640 root:%s)' % (unit_state(GATEWAY_UNIT), path, GW_GROUP))
        print('the API key stays in that file; show it with: agw gateway key')
    elif action == 'key':
        print(json.loads((ETC / 'gateway.json').read_text())['api_keys'][0])
    elif action in ('start', 'stop', 'restart'):
        run('systemctl', action, GATEWAY_UNIT, check=False, timeout=120)
        print('gateway %s' % unit_state(GATEWAY_UNIT))
    else:
        raise SystemExit('unknown gateway action %s' % action)


def unit_state(unit):
    return (run('systemctl', 'is-active', unit, check=False).stdout or '').strip() or 'unknown'


def _check_new(name):
    need_root()
    if not is_valid_name(name):
        raise SystemExit('environment names are 1-24 characters of a-z, 0-9 and -, starting with a letter or digit')
    if name in load_registry()['envs']:
        raise SystemExit('environment %s already exists' % name)
    for account in (env_user(name), egress_user(name), env_group(name), egress_group(name)):
        if common.lookup(account) is not None or any(group.gr_name == account for group in grp.getgrall()):
            raise SystemExit('account %s already exists; refusing to reuse it' % account)
    for path in (env_var_dir(name), proxy_file(name)):
        if path.exists():
            raise SystemExit('%s already exists; refusing to reuse it' % path)
    for unit in unit_names(name):
        if (UNIT_DIR / unit).exists():
            raise SystemExit('%s already exists; refusing to reuse it' % unit)


def _random_hostname():
    letters = 'abcdefghijklmnopqrstuvwxyz'
    return secrets.choice(letters) + ''.join(secrets.choice(letters + '0123456789') for _ in range(11))


def _make_directories(name, hostname):
    uid = common.lookup(env_user(name)).pw_uid
    # The environment's directory can be traversed but not listed; the identity files inside are for
    # root only, they reach the sandbox through read-only bind mounts onto /etc.
    identity_dir(name).mkdir(mode=0o700, parents=True)
    os.chmod(env_var_dir(name), 0o711)
    os.chmod(identity_dir(name), 0o700)
    atomic_write(machine_id_file(name), (secrets.token_hex(16) + '\n').encode())
    atomic_write(hostname_file(name), (hostname + '\n').encode())
    atomic_write(hosts_file(name), b'127.0.0.1 localhost\n::1 localhost ip6-localhost ip6-loopback\n')
    for directory in (env_home(name), env_tmp(name), env_work(name)):
        directory.mkdir(mode=0o700)
        os.chown(directory, uid, uid)
    # Socket directories. The group is inherited by the sockets created inside, so the gateway
    # group may connect to env.sock and this environment's users may connect to egress.sock, and
    # nobody else can reach either.
    for directory, owner, group in ((env_sock_dir(name), uid, gid_of(GW_GROUP)),
                                    (egress_sock_dir(name), common.lookup(egress_user(name)).pw_uid, gid_of(env_group(name)))):
        directory.mkdir(mode=0o750)
        os.chown(directory, owner, group)
        os.chmod(directory, 0o2750)


def create(name, proxy_url, start=True, panel=None, identity=None, runtime_mode=None, os_distro=None, timezone='', **options):
    _check_new(name)
    if panel is not None:
        # What vm2api sent when it asked for the environment; checked before anything is made.
        if not is_valid_name(name) or not VM2API_ID_RE.match(str(panel.get('id') or '')) \
                or not PANEL_TITLE_RE.match(str(panel.get('name') or '')) \
                or not re.match(r'^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$', str(panel.get('proxy_id') or '')):
            raise SystemExit('what vm2api sent for this environment is not valid')
    try:
        parse_proxy(proxy_url)
    except ValueError as problem:
        raise SystemExit(str(problem))
    if panel is not None and isinstance(identity, dict) and len(json.dumps(identity)) > 512 * 1024:
        raise SystemExit('the record vm2api sent for this environment is too large')
    runtime.verify()
    spec = {key: options.get(key) or DEFAULTS[key] for key in DEFAULTS}
    for key, (pattern, hint) in LIMITS.items():
        if not pattern.match(str(spec[key])):
            raise SystemExit('%s must be %s' % (key, hint))
    spec['max_workers'] = int(spec['max_workers'])
    mode = str(runtime_mode or ('docker' if _docker_available() else 'systemd')).strip().lower()
    if mode not in ('docker', 'systemd'):
        raise SystemExit('invalid runtime_mode %r (expected docker or systemd)' % (runtime_mode,))
    tz = validate_timezone(timezone) if timezone else ''
    hostname = _random_hostname()
    mac = _gen_mac()
    registry = load_registry()
    chosen_distro, chosen_image = ('', '')
    if mode == 'docker':
        chosen_distro, chosen_image = choose_os_distro(requested=os_distro, local_envs=registry['envs'])
    try:
        uid = free_id_pair(ENV_UID_MIN, ENV_UID_MAX - 1)
        run('groupadd', '--gid', str(uid), env_group(name))
        run('useradd', '--uid', str(uid), '--gid', env_group(name), '--no-create-home', '--home-dir', str(env_home(name)),
            '--shell', '/usr/sbin/nologin', env_user(name))
        egress_uid = free_id_pair(ENV_UID_MIN, ENV_UID_MAX)
        run('groupadd', '--gid', str(egress_uid), egress_group(name))
        run('useradd', '--uid', str(egress_uid), '--gid', egress_group(name), '--no-create-home',
            '--home-dir', '/nonexistent', '--shell', '/usr/sbin/nologin', egress_user(name))
        _make_directories(name, hostname)
        _write_identity_files(name, hostname, uid, uid, timezone=tz)
        _write_proxy(name, proxy_url, egress_uid)
        entry = {'uid': uid, 'egress_uid': egress_uid, 'hostname': hostname, 'mac_address': mac,
                 'runtime_mode': mode, 'os_distro': chosen_distro or None, 'docker_image': chosen_image or None,
                 'timezone': tz, 'created': now(), 'enabled': True, **spec}
        if mode == 'docker':
            runtime.ensure_current_link()
            mask = empty_mask_dir()
            mask.mkdir(mode=0o555, parents=True, exist_ok=True)
            os.chown(mask, 0, 0)
            os.chmod(mask, 0o555)
            _ensure_docker_network(name)
        for unit, text in zip(unit_names(name), (egress_unit(name), render_env_unit(name, entry))):
            atomic_write(UNIT_DIR / unit, text.encode())
        registry = load_registry()
        registry['envs'][name] = entry
        if panel is not None:
            vm2api_rec = {
                'id': panel['id'], 'name': panel['name'], 'proxy_id': panel['proxy_id'], 'added': now(),
                'proxy_sha256': hashlib.sha256(proxy_url.strip().encode()).hexdigest(),
                'telemetry': bool(panel.get('telemetry', True))}
            if isinstance(panel.get('concurrency_override'), bool):
                vm2api_rec['concurrency_override'] = panel['concurrency_override']
            if isinstance(panel.get('max_sessions_override'), bool):
                vm2api_rec['max_sessions_override'] = panel['max_sessions_override']
            ms = panel.get('max_sessions')
            if isinstance(ms, int) and not isinstance(ms, bool) and 1 <= ms <= 256:
                vm2api_rec['max_sessions'] = ms
            registry['envs'][name]['vm2api'] = vm2api_rec
        save_registry(registry)
        if panel is not None and isinstance(identity, dict):
            store_identity(name, identity)
        run('systemctl', 'daemon-reload')
        if start:
            run('systemctl', 'enable', *unit_names(name), timeout=120)
            run('systemctl', 'start', *unit_names(name), timeout=120)
    except (RuntimeError, OSError, ValueError, runtime.RuntimeProblem) as problem:
        _teardown(name)
        raise SystemExit('could not create environment %s, changes undone: %s' % (name, problem))
    print('environment %s created: accounts %s (uid %d) and %s (uid %d), hostname %s, up to %d workers' % (
        name, env_user(name), uid, egress_user(name), egress_uid, hostname, int(spec['max_workers'])))
    if start:
        time.sleep(3)
        states = [unit_state(unit) for unit in unit_names(name)]
        print('services: egress %s, environment %s' % tuple(states))
        if 'active' not in states:
            print('WARNING: not both services are running. Look at: journalctl -u %s -u %s -n 30' % unit_names(name))
        else:
            print('next: agw env status %s --auth   and, if not signed in,   agw env login %s' % (name, name))


def _write_proxy(name, proxy_url, gid):
    """The binding is one line, readable by root and this environment's egress account only."""
    atomic_write(proxy_file(name), (proxy_url.strip() + '\n').encode(), mode=0o440, gid=gid)


def set_proxy(name, proxy_url, panel=None):
    """Give an existing environment another egress upstream; its sign-in and profile stay as they are.

    Returns the previous binding, so the caller can put it back if the new one turns out not to work.
    `panel` is what vm2api is to be told afterwards: the id of the proxy there and the digest of its URL."""
    need_root()
    registry = load_registry()
    if name not in registry['envs']:
        raise SystemExit('no environment named %s' % name)
    try:
        parse_proxy(proxy_url)
    except ValueError as problem:
        raise SystemExit(str(problem))
    path = proxy_file(name)
    previous = path.read_text().strip() if path.exists() else None
    _write_proxy(name, proxy_url, int(registry['envs'][name]['egress_uid']))
    run('systemctl', 'restart', *unit_names(name), timeout=180)
    time.sleep(3)
    states = [unit_state(unit) for unit in unit_names(name)]
    if 'active' not in states:
        raise SystemExit('services did not come back: egress %s, environment %s' % tuple(states))
    if panel is not None:
        vm2api_patch(name, proxy_id=panel.get('proxy_id'), proxy_sha256=hashlib.sha256(proxy_url.strip().encode()).hexdigest())
    return previous


def _teardown(name):
    egress_service, env_service = unit_names(name)
    run('systemctl', 'disable', '--now', egress_service, env_service, check=False, timeout=120)
    if Path(DOCKER_BIN).is_file():
        run(DOCKER_BIN, 'rm', '-f', docker_container_name(name), check=False, timeout=60)
        run(DOCKER_BIN, 'network', 'rm', docker_network_name(name), check=False, timeout=60)
    for unit in (egress_service, env_service):
        (UNIT_DIR / unit).unlink(missing_ok=True)
    run('systemctl', 'daemon-reload', check=False)
    run('systemctl', 'reset-failed', egress_service, env_service, check=False)
    proxy_file(name).unlink(missing_ok=True)
    identity_file(name).unlink(missing_ok=True)
    shutil.rmtree(env_var_dir(name), ignore_errors=True)
    for account, group in ((egress_user(name), egress_group(name)), (env_user(name), env_group(name))):
        if common.lookup(account) is not None:
            run('userdel', account, check=False)
        if any(entry.gr_name == group for entry in grp.getgrall()):
            run('groupdel', group, check=False)
    registry = load_registry()
    registry['envs'].pop(name, None)
    save_registry(registry)


def remove(name, yes=False):
    need_root()
    if name not in load_registry()['envs']:
        raise SystemExit('no environment named %s' % name)
    if not yes:
        reply = input('Remove environment %s? This deletes its Google sign-in and profile. Type the name to confirm: ' % name)
        if reply.strip() != name:
            raise SystemExit('cancelled')
    _teardown(name)
    print('environment %s removed' % name)


def set_enabled(name, enabled):
    need_root()
    registry = load_registry()
    if name not in registry['envs']:
        raise SystemExit('no environment named %s' % name)
    registry['envs'][name]['enabled'] = bool(enabled)
    registry['envs'][name]['changed'] = now()
    save_registry(registry)
    run('systemctl', 'enable' if enabled else 'disable', '--now', *unit_names(name), check=False, timeout=180)
    print('environment %s %s' % (name, 'enabled and started' if enabled else 'disabled and stopped'))


def set_workers(name, limit, restart=False):
    """How many turns an environment takes at once. The daemon reads it when it starts, so the unit is
    rewritten and the daemon restarted now (the environment is idle) or at its next restart."""
    need_root()
    registry = load_registry()
    entry = registry['envs'].get(name)
    if entry is None:
        raise SystemExit('no environment named %s' % name)
    spec = {key: limit if key == 'max_workers' else entry[key] for key in DEFAULTS}
    for key, (pattern, hint) in LIMITS.items():
        if not pattern.match(str(spec[key])):
            raise SystemExit('%s must be %s' % (key, hint))
    spec['max_workers'] = int(spec['max_workers'])
    entry.update(spec)
    entry['changed'] = now()
    save_registry(registry)
    atomic_write(UNIT_DIR / unit_names(name)[1], render_env_unit(name, entry).encode())
    run('systemctl', 'daemon-reload')
    if restart and entry.get('enabled', True):
        run('systemctl', 'restart', unit_names(name)[1], timeout=120)
    print('environment %s takes up to %d workers at once' % (name, int(limit)))


def update(name, max_workers=None, memory_max=None, cpu_quota=None, timezone=None,
           runtime_mode=None, os_distro=None, restart=True, force_units=False):
    """Update environment resource limits, timezone, or Docker/systemd runtime mode while preserving identity."""
    need_root()
    registry = load_registry()
    entry = registry['envs'].get(name)
    if entry is None:
        raise SystemExit('no environment named %s' % name)
    changed = False
    units_changed = bool(force_units)
    if runtime_mode is not None:
        mode = str(runtime_mode).strip().lower()
        if mode not in ('docker', 'systemd'):
            raise SystemExit('invalid runtime_mode %r (expected docker or systemd)' % (runtime_mode,))
        if (entry.get('runtime_mode') or 'systemd') != mode:
            entry['runtime_mode'] = mode
            units_changed = True
            changed = True
    if not entry.get('mac_address'):
        entry['mac_address'] = _gen_mac()
        changed = True
        if entry.get('runtime_mode') == 'docker':
            units_changed = True
    if entry.get('runtime_mode') == 'docker':
        if os_distro is not None or not entry.get('os_distro') or not entry.get('docker_image'):
            others = {k: v for k, v in registry['envs'].items() if k != name}
            want_d = os_distro if os_distro is not None else entry.get('os_distro')
            chosen_distro, chosen_image = choose_os_distro(requested=want_d, local_envs=others)
            if entry.get('os_distro') != chosen_distro or entry.get('docker_image') != chosen_image:
                entry['os_distro'] = chosen_distro
                entry['docker_image'] = chosen_image
                units_changed = True
                changed = True
    spec = {k: entry.get(k, DEFAULTS[k]) for k in DEFAULTS}
    if max_workers is not None:
        spec['max_workers'] = int(max_workers)
    if memory_max is not None:
        spec['memory_max'] = str(memory_max)
    if cpu_quota is not None:
        spec['cpu_quota'] = str(cpu_quota)
    for key, (pattern, hint) in LIMITS.items():
        if not pattern.match(str(spec[key])):
            raise SystemExit('%s must be %s' % (key, hint))
    spec['max_workers'] = int(spec['max_workers'])
    for k, v in spec.items():
        if entry.get(k) != v:
            entry[k] = v
            units_changed = True
            changed = True
    if timezone is not None:
        tz = validate_timezone(timezone)
        if entry.get('timezone', '') != tz:
            entry['timezone'] = tz
            units_changed = True
            changed = True
    if units_changed:
        euid = int(entry.get('uid') or common.lookup(env_user(name)).pw_uid)
        _write_identity_files(name, entry['hostname'], euid, euid, timezone=entry.get('timezone', ''))
        if entry.get('runtime_mode') == 'docker':
            runtime.ensure_current_link()
            mask = empty_mask_dir()
            mask.mkdir(mode=0o555, parents=True, exist_ok=True)
            os.chown(mask, 0, 0)
            os.chmod(mask, 0o555)
            _ensure_docker_network(name)
        atomic_write(UNIT_DIR / unit_names(name)[1], render_env_unit(name, entry).encode())
        run('systemctl', 'daemon-reload')
    if changed:
        entry['changed'] = now()
        save_registry(registry)
    if units_changed and restart and entry.get('enabled', True):
        run('systemctl', 'restart', unit_names(name)[1], timeout=120)
    return entry


def store_identity(name, identity):
    """Keep the machine identity vm2api made for an environment, only to show it back to vm2api.
    It is never applied: the environment keeps the identity it was given when it was created."""
    if not is_valid_name(name) or not isinstance(identity, dict) or len(json.dumps(identity)) > 512 * 1024:
        raise SystemExit('not a usable record of an identity')
    # Readable by root and the gateway, which shows it back and nothing else.
    atomic_write(identity_file(name), (json.dumps(identity, sort_keys=True) + '\n').encode(), mode=0o640, gid=gid_of(GW_GROUP))


def restart(name):
    need_root()
    if name not in load_registry()['envs']:
        raise SystemExit('no environment named %s' % name)
    run('systemctl', 'restart', *unit_names(name), timeout=180)
    print('environment %s restarted' % name)


def vm2api_patch(environment, **fields):
    """Change what vm2api is told about an environment. Fields left out or set to None keep their value.
    (The environment is not called `name` here: `name` is one of vm2api's fields, the title in its panel.)"""
    need_root()
    registry = load_registry()
    entry = registry['envs'].get(environment)
    if entry is None:
        raise SystemExit('no environment named %s' % environment)
    record = entry.setdefault('vm2api', {'id': vm2api_id(environment), 'name': environment, 'added': now()})
    record.update({key: value for key, value in fields.items() if value is not None})
    entry['changed'] = now()
    save_registry(registry)
    return record


def adopt(name, display_name=None, proxy_id=None):
    """Have vm2api list and schedule an environment that was made with `agw env create`; nothing about
    the environment itself changes. `proxy_id` is the proxy vm2api has for this environment's egress:
    without one vm2api cannot place the environment."""
    need_root()
    if name not in load_registry()['envs']:
        raise SystemExit('no environment named %s' % name)
    display_name = str(display_name or '').strip() or name
    proxy_id = str(proxy_id or '').strip()
    if not PANEL_TITLE_RE.match(display_name):
        raise SystemExit('the name shown in the panel must be 1 to 80 characters, on one line')
    if not re.match(r'^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$', proxy_id):
        raise SystemExit('the id of the environment\'s proxy in vm2api is needed: --proxy-id')
    path = proxy_file(name)
    digest = hashlib.sha256(path.read_text().strip().encode()).hexdigest() if path.exists() else None
    record = vm2api_patch(name, name=display_name, proxy_id=proxy_id, proxy_sha256=digest)
    print('environment %s is now known to vm2api as %s (shown as %s, proxy %s)' % (
        name, record['id'], record['name'], record['proxy_id']))
    print('the gateway picks it up within moments:   agw vm2api status')


def vm2api_forget(name):
    """Stop listing an environment to vm2api. The environment itself, and its sign-in, stay as they are."""
    need_root()
    registry = load_registry()
    entry = registry['envs'].get(name)
    if entry is None:
        raise SystemExit('no environment named %s' % name)
    entry.pop('vm2api', None)
    entry['changed'] = now()
    save_registry(registry)
    identity_file(name).unlink(missing_ok=True)
    print('environment %s is no longer listed to vm2api; it keeps working on its own' % name)


def listing():
    rows = []
    for name, entry in sorted(load_registry()['envs'].items()):
        egress_service, env_service = unit_names(name)
        rows.append({'name': name, 'enabled': entry['enabled'], 'max_workers': int(entry['max_workers']),
                     'uid': entry['uid'], 'hostname': entry['hostname'], 'created': entry['created'],
                     'runtime_mode': entry.get('runtime_mode') or 'systemd',
                     'os_distro': entry.get('os_distro'),
                     'docker_image': entry.get('docker_image'),
                     'mac_address': entry.get('mac_address'),
                     'timezone': entry.get('timezone', ''),
                     'vm2api': (entry.get('vm2api') or {}).get('id'),
                     'egress': unit_state(egress_service), 'env': unit_state(env_service),
                     'socket': env_sock(name).exists()})
    return rows
