"""Host provisioning for claude-gateway: system accounts, isolated environment dirs, systemd units,
proxy bindings, and gateway configuration.

All mutations require root (invoked either by `clgw` CLI or by the root-only socket-activated
`claude-hostadmin` helper)."""
import datetime
import grp
import json
import os
import pwd
import re
import secrets
import shutil
import subprocess
import time
from pathlib import Path

try:
    from zoneinfo import ZoneInfo
except ImportError:
    ZoneInfo = None

from . import egress
from .common import (ADMIN_SOCK, BIN_LINK, ENV_UID_FIRST, ENV_UID_LAST, ETC, GATEWAY_PORT, GW_GROUP,
                     GW_UID, GW_USER, HOSTNAME_PREFIX, INSTALL, MAX_WORKERS_LIMIT, PYTHON, RUN, SYSTEMD, VAR,
                     atomic_write, check_name, claude_home, egress_user, env_dir, env_home,
                     env_identity_dir, env_run_dir, env_sock, env_tmp, env_user, env_work, gid_of,
                     load_json, load_registry, log, need_root, proxy_file, save_registry, uid_of)

DEFAULTS = {'max_workers': 3, 'memory_max': '2G', 'cpu_quota': '200%'}
TMPFILES = Path('/etc/tmpfiles.d')
MEMORY_MAX_RE = re.compile(r'^[1-9]\d*[KMG]$')
CPU_QUOTA_RE = re.compile(r'^[1-9]\d*%$')
TZ_RE = re.compile(r'^[A-Za-z0-9._+-]+(?:/[A-Za-z0-9._+-]+)*$')

GATEWAY_UNIT = 'claude-gateway.service'
HOSTADMIN_SOCKET = 'claude-hostadmin.socket'
HOSTADMIN_SERVICE = 'claude-hostadmin@.service'
DOCKER_BIN = '/usr/bin/docker'
DOCKER_IMAGE = os.environ.get('CLGW_DOCKER_IMAGE') or 'gw-ubuntu:24.04'
LEGACY_UBUNTU_IMAGE = 'clgw-ubuntu:24.04'
OS_DISTRO_IMAGES = (
    ('ubuntu', 'gw-ubuntu:24.04'),
    ('debian', 'gw-debian:13'),
)
OS_DISTRO_MAP = dict(OS_DISTRO_IMAGES)
ALL_GATEWAY_REGISTRIES = (
    Path('/etc/claude-gateway/registry.json'),
    Path('/etc/codex-gateway/registry.json'),
    Path('/etc/antigravity-gateway/envs.json'),
)
MAC_RE = re.compile(r'^(?:[0-9a-f]{2}:){5}[0-9a-f]{2}$')


def docker_container_name(name):
    return 'clgw-env-%s' % name


def docker_network_name(name):
    return 'clgw-net-%s' % name


def empty_mask_dir():
    return VAR / 'empty-ro'


def _gen_mac():
    """Generate a locally-administered unicast MAC address (bit 1 set, bit 0 clear)."""
    first = (secrets.randbelow(256) & 0xFE) | 0x02
    rest = [secrets.randbelow(256) for _ in range(5)]
    return ':'.join('%02x' % b for b in ([first] + rest))


def _docker_image_exists(image):
    if not Path(DOCKER_BIN).is_file():
        return False
    return _run(DOCKER_BIN, 'image', 'inspect', image, check=False).returncode == 0


def available_os_distros():
    found = []
    for distro, image in OS_DISTRO_IMAGES:
        if _docker_image_exists(image):
            found.append((distro, image))
        elif distro == 'ubuntu' and _docker_image_exists(LEGACY_UBUNTU_IMAGE):
            found.append((distro, LEGACY_UBUNTU_IMAGE))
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
            doc = load_json(path, {})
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
                elif 'ubuntu' in img or rec.get('runtime_mode') == 'docker':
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
        return 'ubuntu', DOCKER_IMAGE
    if len(avail) == 1:
        return avail[0]
    distros = [d for d, _ in avail]

    local_counts = {d: 0 for d in distros}
    local_items = []
    for env_name, rec in (local_envs or {}).items():
        if not isinstance(rec, dict) or (rec.get('runtime_mode') or 'systemd') != 'docker':
            continue
        d = _normalize_distro(rec.get('os_distro')) or 'ubuntu'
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
    if _run(DOCKER_BIN, 'network', 'inspect', net, check=False).returncode != 0:
        _run(DOCKER_BIN, 'network', 'create', '--internal', '--driver', 'bridge', net)
    return net

# Systemd sandbox hardening shared by gateway, egress, and environment units.
# Note: MemoryDenyWriteExecute=yes is intentionally omitted from env_unit because the official
# Claude Code binary embeds Bun/JavaScriptCore JIT, which requires W+X mappings.
BASE_HARDENING = """\
NoNewPrivileges=yes
PrivateTmp=yes
ProtectSystem=strict
ProtectProc=invisible
ProcSubset=pid
ProtectKernelTunables=yes
ProtectKernelModules=yes
ProtectKernelLogs=yes
ProtectControlGroups=yes
ProtectClock=yes
RestrictRealtime=yes
RestrictSUIDSGID=yes
LockPersonality=yes
RestrictAddressFamilies=AF_UNIX AF_INET AF_INET6 AF_NETLINK
SystemCallArchitectures=native
SystemCallFilter=~@mount
SystemCallFilter=~setns
UMask=0077
"""

# Paths masked inside every isolated Claude environment so the CLI cannot enumerate sibling
# gateways, vm2api, Docker, Lima host artifacts, systemd units, or hypervisor DMI strings.
ENV_INACCESSIBLE_PATHS = (
    '-/opt/vm2api',
    '-/opt/antigravity-gateway',
    '-/opt/codex-gateway',
    '-/opt/vm-codex-bridge',
    '-/etc/antigravity-gateway',
    '-/etc/codex-gateway',
    '-/etc/claude-gateway',
    '-/etc/systemd/system',
    '-/var/lib/antigravity-gateway',
    '-/var/lib/codex-gateway',
    '-/var/lib/docker',
    '-/var/lib/containerd',
    '-/run/antigravity-gateway',
    '-/run/codex-gateway',
    '-/run/docker',
    '-/run/docker.sock',
    '-/run/vm2api-gemini-maintenance',
    '-/mnt/lima-cidata',
    '-/var/lib/cloud',
    '-/etc/cloud',
    '-/sys/class/dmi',
    '-/sys/devices/virtual/dmi',
    '-/sys/bus/pci',
    '-/sys/firmware',
)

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


def _write_identity_files(name, hostname, euid, egid, machine_id=None, timezone=''):
    """Write clean synthetic /etc identity files bound read-only into the environment."""
    ident = _ensure_dir(env_identity_dir(name), 0o755, 0, 0)
    mid_path = ident / 'machine-id'
    if machine_id:
        mid = str(machine_id).strip()
    elif mid_path.is_file():
        mid = mid_path.read_text(encoding='utf-8').strip() or secrets.token_hex(16)
    else:
        mid = secrets.token_hex(16)
    gw_gid = GW_UID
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
    atomic_write(ident / 'hostname', hostname + '\n', mode=0o644)
    atomic_write(mid_path, mid + '\n', mode=0o644)
    atomic_write(ident / 'hosts', hosts_text, mode=0o644)
    atomic_write(ident / 'resolv.conf', resolv_text, mode=0o644)
    atomic_write(ident / 'passwd', passwd_text, mode=0o644)
    atomic_write(ident / 'group', group_text, mode=0o644)
    atomic_write(ident / 'timezone', (tz_valid or 'UTC') + '\n', mode=0o644)
    return mid


def env_unit(name):
    return 'claude-env-%s.service' % name


def egress_unit(name):
    return 'claude-egress-%s.service' % name


def _validate_memory_max(value):
    text = str(value).strip()
    if not MEMORY_MAX_RE.match(text):
        raise ValueError('invalid memory_max %r (expected e.g. 2G, 4G, 512M)' % (value,))
    return text


def _validate_cpu_quota(value):
    text = str(value).strip()
    if not CPU_QUOTA_RE.match(text):
        raise ValueError('invalid cpu_quota %r (expected e.g. 200%%, 300%%)' % (value,))
    return text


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


def _run(*args, check=True):
    proc = subprocess.run(list(args), capture_output=True, text=True)
    if check and proc.returncode != 0:
        raise RuntimeError('%s failed (%d): %s' % (
            ' '.join(args), proc.returncode, (proc.stderr or proc.stdout).strip()[:300]))
    return proc


def unit_state(unit):
    proc = _run('systemctl', 'is-active', unit, check=False)
    return (proc.stdout or proc.stderr or 'unknown').strip()


def _ensure_group(name, gid=None):
    try:
        return grp.getgrnam(name).gr_gid
    except KeyError:
        cmd = ['groupadd', '--system']
        if gid is not None:
            cmd += ['--gid', str(gid)]
        cmd.append(name)
        _run(*cmd)
        return grp.getgrnam(name).gr_gid


def _ensure_user(name, uid, gid, home='/nonexistent'):
    try:
        return pwd.getpwnam(name).pw_uid
    except KeyError:
        _run('useradd', '--system', '--uid', str(uid), '--gid', str(gid),
             '--home-dir', str(home), '--no-create-home', '--shell', '/usr/sbin/nologin', name)
        return pwd.getpwnam(name).pw_uid


def _alloc_uid_pair():
    used_uids = {entry.pw_uid for entry in pwd.getpwall()}
    used_gids = {entry.gr_gid for entry in grp.getgrall()}
    for uid in range(ENV_UID_FIRST, ENV_UID_LAST, 2):
        if uid not in used_uids and (uid + 1) not in used_uids and uid not in used_gids and (uid + 1) not in used_gids:
            return uid, uid + 1
    raise RuntimeError('no free UID pair in %d..%d' % (ENV_UID_FIRST, ENV_UID_LAST))


def _ensure_dir(path, mode=0o755, uid=0, gid=0):
    p = Path(path)
    p.mkdir(parents=True, exist_ok=True)
    os.chmod(p, mode)
    os.chown(p, uid, gid)
    return p


def _write_gateway_unit():
    unit = """[Unit]
Description=Claude Gateway (official Claude Code CLI pool)
After=network-online.target claude-hostadmin.socket systemd-tmpfiles-setup.service
Wants=network-online.target claude-hostadmin.socket

[Service]
Type=simple
User={user}
Group={group}
ExecStart={python} -I -B {install}/run.py _gateway
Restart=on-failure
RestartSec=2
{hardening}PrivateDevices=yes
ProtectHome=yes
RestrictNamespaces=yes
CapabilityBoundingSet=
MemoryDenyWriteExecute=yes
IPAddressDeny=any
IPAddressAllow=localhost
ReadWritePaths={run_dir}
ReadOnlyPaths={etc_dir} {install}

[Install]
WantedBy=multi-user.target
""".format(user=GW_USER, group=GW_GROUP, python=PYTHON, install=INSTALL, hardening=BASE_HARDENING,
           run_dir=RUN, etc_dir=ETC)
    atomic_write(SYSTEMD / GATEWAY_UNIT, unit, mode=0o644)


def _write_hostadmin_units():
    sock_unit = """[Unit]
Description=Claude Gateway Host Admin Socket

[Socket]
ListenStream={sock}
SocketUser=root
SocketGroup={group}
SocketMode=0660
Accept=yes

[Install]
WantedBy=sockets.target
""".format(sock=ADMIN_SOCK, group=GW_GROUP)
    svc_unit = """[Unit]
Description=Claude Gateway Host Admin Worker

[Service]
Type=simple
User=root
Group=root
ExecStart={python} -I -B {install}/run.py _hostadmin
StandardInput=socket
StandardOutput=socket
StandardError=journal
""".format(python=PYTHON, install=INSTALL)
    atomic_write(SYSTEMD / HOSTADMIN_SOCKET, sock_unit, mode=0o644)
    atomic_write(SYSTEMD / HOSTADMIN_SERVICE, svc_unit, mode=0o644)


def _base_tmpfile():
    return TMPFILES / 'claude-gateway.conf'


def _env_tmpfile(name):
    return TMPFILES / ('claude-gateway-env-%s.conf' % name)


def _write_base_tmpfile():
    if not TMPFILES.is_dir():
        return
    content = (
        'd %s 0755 root root -\n'
        'd %s/envs 0755 root root -\n'
    ) % (RUN, RUN)
    atomic_write(_base_tmpfile(), content, mode=0o644)


def _write_env_tmpfile(name):
    if not TMPFILES.is_dir():
        return
    e_user = env_user(name)
    content = 'd %s 0771 %s %s -\n' % (env_run_dir(name), e_user, e_user)
    atomic_write(_env_tmpfile(name), content, mode=0o644)


def _egress_unit_text(name):
    x_user = egress_user(name)
    e_user = env_user(name)
    pfile = proxy_file(name)
    rdir = env_run_dir(name)
    return """[Unit]
Description=Claude Gateway Egress Proxy for {name}
After=network-online.target systemd-tmpfiles-setup.service
Wants=network-online.target

[Service]
Type=simple
User={x_user}
Group={x_user}
SupplementaryGroups={e_user}
ExecStart={python} -I -B {install}/run.py _egress {name}
Restart=on-failure
RestartSec=2
{hardening}PrivateDevices=yes
ProtectHome=yes
RestrictNamespaces=yes
CapabilityBoundingSet=
AmbientCapabilities=
MemoryDenyWriteExecute=yes
ReadOnlyPaths={pfile} {install}
ReadWritePaths={rdir}

[Install]
WantedBy=multi-user.target
""".format(name=name, x_user=x_user, e_user=e_user, python=PYTHON, install=INSTALL,
           hardening=BASE_HARDENING, pfile=pfile, rdir=rdir)


def _env_unit_text(name, max_workers, memory_max, cpu_quota, timezone=''):
    e_user = env_user(name)
    edir = env_dir(name)
    rdir = env_run_dir(name)
    ident = env_identity_dir(name)
    tz_valid = validate_timezone(timezone)
    tz_line = ('Environment=TZ=%s\n' % tz_valid) if tz_valid else ''
    gw_uid = GW_UID
    gw_gid = GW_UID
    try:
        gw_uid = uid_of(GW_USER)
        gw_gid = gid_of(GW_GROUP)
    except KeyError:
        pass
    tasks_max = max(512, int(max_workers) * 128)
    inaccessible = ' '.join(ENV_INACCESSIBLE_PATHS)
    return """[Unit]
Description=Claude Gateway Isolated Environment {name}
After={egress_unit} systemd-tmpfiles-setup.service
Requires={egress_unit}

[Service]
Type=simple
User={e_user}
Group={e_user}
SupplementaryGroups={gw_group}
Environment=CLGW_MAX_WORKERS={max_workers}
Environment=CLGW_HOME_DIR=/home/dev
Environment=CLGW_WORKSPACE_DIR=/home/dev/workspace
Environment=CLGW_STATE_DIR=/var/lib/appstate
Environment=CLGW_TMP_DIR=/tmp
Environment=CLGW_GATEWAY_UID={gw_uid}
Environment=CLGW_GATEWAY_GID={gw_gid}
{tz_line}ExecStart={python} -I -B {install}/run.py _envd {name}
Restart=on-failure
RestartSec=2
{hardening}PrivateNetwork=yes
PrivateDevices=yes
DevicePolicy=closed
ProtectHome=tmpfs
RestrictNamespaces=uts
MemoryMax={memory_max}
CPUQuota={cpu_quota}
TasksMax={tasks_max}
CapabilityBoundingSet=CAP_SYS_ADMIN
AmbientCapabilities=CAP_SYS_ADMIN
InaccessiblePaths={inaccessible}
BindReadOnlyPaths={ident}/hostname:/etc/hostname {ident}/machine-id:/etc/machine-id {ident}/hosts:/etc/hosts {ident}/resolv.conf:/etc/resolv.conf {ident}/passwd:/etc/passwd {ident}/group:/etc/group
BindPaths={edir}/home:/home/dev {edir}/work:/home/dev/workspace {edir}/state:/var/lib/appstate
ReadOnlyPaths={install}
ReadWritePaths={rdir}

[Install]
WantedBy=multi-user.target
""".format(name=name, egress_unit=egress_unit(name), e_user=e_user, gw_group=GW_GROUP,
           max_workers=int(max_workers), gw_uid=gw_uid, gw_gid=gw_gid, tz_line=tz_line,
           python=PYTHON, install=INSTALL, hardening=BASE_HARDENING, memory_max=memory_max,
           cpu_quota=cpu_quota, tasks_max=tasks_max, inaccessible=inaccessible, ident=ident,
           edir=edir, rdir=rdir)


def _env_unit_text_docker(name, max_workers, memory_max, cpu_quota, timezone='',
                          hostname='', euid=None, mac_address='', docker_image=''):
    edir = env_dir(name)
    rdir = env_run_dir(name)
    ident = env_identity_dir(name)
    mask = empty_mask_dir()
    cname = docker_container_name(name)
    net = docker_network_name(name)
    tz_valid = validate_timezone(timezone)
    if euid is None:
        euid = uid_of(env_user(name))
    gw_uid = GW_UID
    gw_gid = GW_UID
    try:
        gw_uid = uid_of(GW_USER)
        gw_gid = gid_of(GW_GROUP)
    except KeyError:
        pass
    tasks_max = max(512, int(max_workers) * 128)
    mem_docker = str(memory_max).strip().lower()
    cpus_val = max(0.25, int(str(cpu_quota).strip().rstrip('%')) / 100.0)
    host_name = hostname or (HOSTNAME_PREFIX + name)
    mac = mac_address or _gen_mac()
    image = docker_image or DOCKER_IMAGE

    cmd = [
        DOCKER_BIN, 'run', '--rm', '--init',
        '--name', cname,
        '--network', net,
        '--mac-address', mac,
        '--hostname', host_name,
        '--cgroupns=private',
        '--read-only',
        '--cap-drop', 'ALL',
        '--security-opt', 'no-new-privileges:true',
        '--user', '%d:%d' % (int(euid), int(euid)),
        '--group-add', str(int(gw_gid)),
        '--memory', mem_docker,
        '--memory-swap', mem_docker,
        '--cpus', '%.2f' % cpus_val,
        '--pids-limit', str(tasks_max),
        '--tmpfs', '/tmp:rw,nosuid,nodev,size=256m',
        '--tmpfs', '/var/tmp:rw,nosuid,nodev,size=32m',
        '-e', 'CLGW_CONTAINER=1',
        '-e', 'CLGW_MAX_WORKERS=%d' % int(max_workers),
        '-e', 'CLGW_HOME_DIR=/home/dev',
        '-e', 'CLGW_WORKSPACE_DIR=/home/dev/workspace',
        '-e', 'CLGW_STATE_DIR=/var/lib/appstate',
        '-e', 'CLGW_TMP_DIR=/tmp',
        '-e', 'CLGW_ENV_SOCK=/run/app/env.sock',
        '-e', 'CLGW_EGRESS_SOCK=/run/app/egress.sock',
        '-e', 'CLGW_GATEWAY_UID=%d' % int(gw_uid),
        '-e', 'CLGW_GATEWAY_GID=%d' % int(gw_gid),
        '-e', 'CLGW_CLAUDE_BIN=/usr/local/bin/claude',
        '-e', 'CLGW_RUNTIME_MANIFEST=/usr/local/lib/pyagent/runtime-manifest.json',
    ]
    if tz_valid:
        cmd += ['-e', 'TZ=%s' % tz_valid]
    cmd += ['-e', 'LANG=en_US.UTF-8', '-e', 'LC_ALL=en_US.UTF-8', '-e', 'CLGW_LOCALE=en_US.UTF-8']
    cmd += [
        '-v', '%s/clgw:/usr/local/lib/pyagent/clgw:ro' % INSTALL,
        '-v', '%s/run.py:/usr/local/lib/pyagent/run.py:ro' % INSTALL,
        '-v', '%s/runtime/current/claude:/usr/local/bin/claude:ro' % INSTALL,
        '-v', '%s/runtime/current/manifest.json:/usr/local/lib/pyagent/runtime-manifest.json:ro' % INSTALL,
        '-v', '%s/home:/home/dev' % edir,
        '-v', '%s/work:/home/dev/workspace' % edir,
        '-v', '%s/state:/var/lib/appstate' % edir,
        '-v', '%s:/run/app' % rdir,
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
        '-I', '-B', '/usr/local/lib/pyagent/run.py', '_envd', name,
    ]
    exec_start = ' '.join(cmd)
    return """[Unit]
Description=Claude Gateway Isolated Docker Environment {name}
After=docker.service {egress_unit} systemd-tmpfiles-setup.service
Requires=docker.service {egress_unit}

[Service]
Type=simple
ExecStartPre=-{docker} rm -f {cname}
ExecStartPre=/bin/sh -c '{docker} network inspect {net} >/dev/null 2>&1 || {docker} network create --internal --driver bridge {net}'
ExecStart={exec_start}
ExecStop=-{docker} stop -t 15 {cname}
Restart=on-failure
RestartSec=3
TimeoutStopSec=25

[Install]
WantedBy=multi-user.target
""".format(name=name, egress_unit=egress_unit(name), docker=DOCKER_BIN, cname=cname,
           net=net, exec_start=exec_start)


def _render_env_unit(name, entry):
    mode = entry.get('runtime_mode') or 'systemd'
    mw = entry.get('max_workers', DEFAULTS['max_workers'])
    mm = entry.get('memory_max', DEFAULTS['memory_max'])
    cq = entry.get('cpu_quota', DEFAULTS['cpu_quota'])
    tz = entry.get('timezone', '')
    if mode == 'docker':
        return _env_unit_text_docker(
            name, mw, mm, cq, timezone=tz,
            hostname=entry.get('hostname', ''),
            euid=entry.get('uid'),
            mac_address=entry.get('mac_address', ''),
            docker_image=entry.get('docker_image') or OS_DISTRO_MAP.get(
                _normalize_distro(entry.get('os_distro')), DOCKER_IMAGE),
        )
    return _env_unit_text(name, mw, mm, cq, timezone=tz)


def _write_env_units(name, entry):
    _write_base_tmpfile()
    _write_env_tmpfile(name)
    euid = entry.get('uid')
    if euid is None:
        try:
            euid = uid_of(env_user(name))
        except KeyError:
            euid = 0
    _ensure_dir(env_dir(name) / 'state', 0o700, int(euid), int(euid))
    if (entry.get('runtime_mode') or 'systemd') == 'docker':
        _ensure_dir(empty_mask_dir(), 0o555, 0, 0)
        _ensure_docker_network(name)
    atomic_write(SYSTEMD / egress_unit(name), _egress_unit_text(name), mode=0o644)
    atomic_write(SYSTEMD / env_unit(name), _render_env_unit(name, entry), mode=0o644)


def _refresh_units(name, entry):
    euid = entry.get('uid')
    if euid is None:
        euid = uid_of(env_user(name))
    hostname = entry.get('hostname') or (HOSTNAME_PREFIX + secrets.token_hex(4))
    _write_identity_files(name, hostname, euid, euid, timezone=entry.get('timezone', ''))
    _write_env_units(name, entry)
    _run('systemctl', 'daemon-reload')


def _units_stale(name, entry=None):
    if entry is None:
        entry = load_registry()['envs'].get(name) or {}
    expected = (
        (SYSTEMD / egress_unit(name), _egress_unit_text(name)),
        (SYSTEMD / env_unit(name), _render_env_unit(name, entry)),
    )
    for path, text in expected:
        try:
            if path.read_text(encoding='utf-8') != text:
                return True
        except (OSError, UnicodeDecodeError):
            return True
    return False


def install_base():
    """Create base directories, claude-gw user, clgw launcher, and base systemd units."""
    need_root()
    gid = _ensure_group(GW_GROUP, GW_UID)
    _ensure_user(GW_USER, GW_UID, gid)
    _ensure_dir(ETC, 0o755, 0, 0)
    _ensure_dir(ETC / 'proxies', 0o711, 0, 0)
    _ensure_dir(VAR, 0o755, 0, 0)
    _ensure_dir(VAR / 'envs', 0o711, 0, 0)
    _ensure_dir(RUN, 0o755, 0, 0)
    _ensure_dir(RUN / 'envs', 0o755, 0, 0)
    _write_base_tmpfile()
    if not (ETC / 'registry.json').is_file():
        save_registry({'envs': {}})
    launcher = '#!/usr/bin/env bash\nexec %s -I -B %s/run.py "$@"\n' % (PYTHON, INSTALL)
    atomic_write(BIN_LINK, launcher, mode=0o755)
    _write_hostadmin_units()
    _write_gateway_unit()
    _run('systemctl', 'daemon-reload')
    _run('systemctl', 'enable', '--now', HOSTADMIN_SOCKET)
    log('install', 'base directories, %s user, %s, and hostadmin socket are ready' % (GW_USER, BIN_LINK))


def create(name, proxy_url, max_workers=None, memory_max=None, cpu_quota=None, allow_direct=False,
           enabled=True, timezone=None, runtime_mode=None, os_distro=None):
    """Create a fully isolated Linux environment (Docker Ubuntu/Debian or systemd) for one Claude account."""
    need_root()
    check_name(name)
    raw_proxy = str(proxy_url or '').strip()
    if raw_proxy:
        egress.parse_proxy(raw_proxy, allow_direct=allow_direct)
    reg = load_registry()
    if name in reg['envs']:
        raise ValueError('environment %s already exists' % name)

    e_user = env_user(name)
    x_user = egress_user(name)
    euid, xuid = _alloc_uid_pair()
    egid = _ensure_group(e_user, euid)
    _ensure_user(e_user, euid, egid, home=env_home(name))
    xgid = _ensure_group(x_user, xuid)
    _ensure_user(x_user, xuid, xgid)

    _ensure_dir(env_dir(name), 0o711, 0, 0)
    _ensure_dir(env_home(name), 0o700, euid, egid)
    _ensure_dir(env_home(name) / 'workspace', 0o700, euid, egid)
    _ensure_dir(claude_home(name), 0o700, euid, egid)
    _ensure_dir(env_tmp(name), 0o700, euid, egid)
    _ensure_dir(env_work(name), 0o700, euid, egid)
    _ensure_dir(env_dir(name) / 'state', 0o700, euid, egid)

    hostname = HOSTNAME_PREFIX + secrets.token_hex(4)
    tz = validate_timezone(timezone) if timezone else ''
    _write_identity_files(name, hostname, euid, egid, timezone=tz)

    rdir = _ensure_dir(env_run_dir(name), 0o771, euid, egid)
    os.chown(rdir, euid, egid)
    os.chmod(rdir, 0o771)

    pfile = proxy_file(name)
    atomic_write(pfile, (raw_proxy + '\n') if raw_proxy else '', mode=0o600, uid=xuid, gid=xgid)

    mw = max(1, min(MAX_WORKERS_LIMIT, int(max_workers or DEFAULTS['max_workers'])))
    mm = _validate_memory_max(memory_max or DEFAULTS['memory_max'])
    cq = _validate_cpu_quota(cpu_quota or DEFAULTS['cpu_quota'])
    mode = str(runtime_mode or ('docker' if _docker_available() else 'systemd')).strip().lower()
    if mode not in ('docker', 'systemd'):
        raise ValueError('invalid runtime_mode %r (expected docker or systemd)' % (runtime_mode,))
    mac = _gen_mac()
    chosen_distro, chosen_image = ('', '')
    if mode == 'docker':
        chosen_distro, chosen_image = choose_os_distro(requested=os_distro, local_envs=reg['envs'])

    now_iso = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0).isoformat().replace('+00:00', 'Z')
    entry = {
        'name': name,
        'uid': euid,
        'egress_uid': xuid,
        'hostname': hostname,
        'mac_address': mac,
        'runtime_mode': mode,
        'os_distro': chosen_distro or None,
        'docker_image': chosen_image or None,
        'max_workers': mw,
        'memory_max': mm,
        'cpu_quota': cq,
        'timezone': tz,
        'enabled': bool(enabled),
        'created': now_iso,
        'changed': now_iso,
    }
    _write_env_units(name, entry)
    reg['envs'][name] = entry
    save_registry(reg)
    _run('systemctl', 'daemon-reload')
    if enabled:
        _run('systemctl', 'enable', '--now', egress_unit(name), env_unit(name))
        sock = env_sock(name)
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline and not sock.exists():
            time.sleep(0.1)
    return reg['envs'][name]


def set_proxy(name, proxy_url, allow_direct=False):
    need_root()
    check_name(name)
    reg = load_registry()
    if name not in reg['envs']:
        raise ValueError('no environment named %s' % name)
    raw = str(proxy_url or '').strip()
    if raw:
        egress.parse_proxy(raw, allow_direct=allow_direct)
    pfile = proxy_file(name)
    previous = pfile.read_text(encoding='utf-8').strip() if pfile.is_file() else None
    xuid = uid_of(egress_user(name))
    xgid = gid_of(egress_user(name))
    atomic_write(pfile, (raw + '\n') if raw else '', mode=0o600, uid=xuid, gid=xgid)
    if unit_state(egress_unit(name)) == 'active':
        _run('systemctl', 'restart', egress_unit(name))
        if unit_state(env_unit(name)) == 'active':
            sock = env_sock(name)
            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline and not sock.exists():
                time.sleep(0.1)
    return previous


def update(name, proxy_url=None, allow_direct=False, max_workers=None, memory_max=None, cpu_quota=None,
           enabled=None, timezone=None, runtime_mode=None, os_distro=None, force_units=False):
    need_root()
    check_name(name)
    reg = load_registry()
    entry = reg['envs'].get(name)
    if entry is None:
        raise ValueError('no environment named %s' % name)
    changed = False
    units_changed = bool(force_units)
    if runtime_mode is not None:
        mode = str(runtime_mode).strip().lower()
        if mode not in ('docker', 'systemd'):
            raise ValueError('invalid runtime_mode %r (expected docker or systemd)' % (runtime_mode,))
        if entry.get('runtime_mode') != mode:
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
            others = {k: v for k, v in reg['envs'].items() if k != name}
            want_d = os_distro if os_distro is not None else entry.get('os_distro')
            chosen_distro, chosen_image = choose_os_distro(requested=want_d, local_envs=others)
            if entry.get('os_distro') != chosen_distro or entry.get('docker_image') != chosen_image:
                entry['os_distro'] = chosen_distro
                entry['docker_image'] = chosen_image
                units_changed = True
                changed = True
    if proxy_url is not None:
        raw = str(proxy_url).strip()
        if raw:
            egress.parse_proxy(raw, allow_direct=allow_direct)
        pfile = proxy_file(name)
        cur = pfile.read_text(encoding='utf-8').strip() if pfile.is_file() else ''
        if cur != raw:
            xuid = uid_of(egress_user(name))
            xgid = gid_of(egress_user(name))
            atomic_write(pfile, (raw + '\n') if raw else '', mode=0o600, uid=xuid, gid=xgid)
            changed = True
            if unit_state(egress_unit(name)) == 'active':
                _run('systemctl', 'restart', egress_unit(name))
    if max_workers is not None:
        mw = max(1, min(MAX_WORKERS_LIMIT, int(max_workers)))
        if entry.get('max_workers') != mw:
            entry['max_workers'] = mw
            units_changed = True
            changed = True
    if memory_max is not None:
        mm = _validate_memory_max(memory_max)
        if entry.get('memory_max') != mm:
            entry['memory_max'] = mm
            units_changed = True
            changed = True
    if cpu_quota is not None:
        cq = _validate_cpu_quota(cpu_quota)
        if entry.get('cpu_quota') != cq:
            entry['cpu_quota'] = cq
            units_changed = True
            changed = True
    if timezone is not None:
        tz = validate_timezone(timezone)
        if entry.get('timezone', '') != tz:
            entry['timezone'] = tz
            units_changed = True
            changed = True
    if enabled is not None and bool(enabled) != bool(entry.get('enabled', True)):
        entry['enabled'] = bool(enabled)
        changed = True
    if units_changed:
        _refresh_units(name, entry)
        if entry.get('enabled', True):
            _run('systemctl', 'restart', env_unit(name))
    if enabled is not None:
        if entry['enabled']:
            _run('systemctl', 'enable', '--now', egress_unit(name), env_unit(name))
        else:
            _run('systemctl', 'disable', '--now', env_unit(name), egress_unit(name), check=False)
    if changed:
        entry['changed'] = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0).isoformat().replace('+00:00', 'Z')
        save_registry(reg)
    return entry


def remove(name):
    need_root()
    check_name(name)
    _run('systemctl', 'disable', '--now', env_unit(name), egress_unit(name), check=False)
    if Path(DOCKER_BIN).is_file():
        _run(DOCKER_BIN, 'rm', '-f', docker_container_name(name), check=False)
        _run(DOCKER_BIN, 'network', 'rm', docker_network_name(name), check=False)
    for u in (SYSTEMD / env_unit(name), SYSTEMD / egress_unit(name), _env_tmpfile(name)):
        if u.exists():
            u.unlink()
    _run('systemctl', 'daemon-reload', check=False)
    pfile = proxy_file(name)
    if pfile.exists():
        pfile.unlink()
    shutil.rmtree(env_dir(name), ignore_errors=True)
    shutil.rmtree(env_run_dir(name), ignore_errors=True)
    for user in (env_user(name), egress_user(name)):
        _run('userdel', user, check=False)
        _run('groupdel', user, check=False)
    reg = load_registry()
    reg['envs'].pop(name, None)
    save_registry(reg)


def control(name, action):
    need_root()
    check_name(name)
    reg = load_registry()
    entry = reg['envs'].get(name)
    if entry is None:
        raise ValueError('no environment named %s' % name)
    if action == 'restart':
        if _units_stale(name, entry):
            _refresh_units(name, entry)
        _run('systemctl', 'restart', egress_unit(name), env_unit(name))
    elif action == 'enable':
        entry['enabled'] = True
        save_registry(reg)
        if _units_stale(name, entry):
            _refresh_units(name, entry)
        _run('systemctl', 'enable', '--now', egress_unit(name), env_unit(name))
    elif action == 'disable':
        entry['enabled'] = False
        save_registry(reg)
        _run('systemctl', 'disable', '--now', env_unit(name), egress_unit(name), check=False)
    else:
        raise ValueError('unsupported action: %s' % action)


def _normalize_claude_credentials(raw):
    """Normalize vm2api or Claude OAuth credential payload into official `.credentials.json` format."""
    if not isinstance(raw, dict):
        raise ValueError('credentials payload must be a JSON object')
    inner = raw.get('claudeAiOauth') if isinstance(raw.get('claudeAiOauth'), dict) else raw
    access = str(inner.get('accessToken') or inner.get('access_token') or '').strip()
    refresh = str(inner.get('refreshToken') or inner.get('refresh_token') or '').strip()
    if not access and not refresh:
        raise ValueError('credentials missing accessToken/refreshToken')
    expires = inner.get('expiresAt')
    if expires is None:
        expires = inner.get('expires_at')
    if isinstance(expires, (int, float)) and expires > 0 and expires < 10_000_000_000:
        expires = int(expires * 1000)
    elif isinstance(expires, (int, float)):
        expires = int(expires)
    else:
        expires = int(time.time() * 1000) + 3600 * 1000
    scopes = inner.get('scopes')
    if isinstance(scopes, str):
        scopes = [s for s in scopes.split() if s]
    elif not isinstance(scopes, list):
        scopes = ['user:inference', 'user:profile', 'user:sessions:claude_code']
    oauth_obj = {
        'accessToken': access,
        'refreshToken': refresh,
        'expiresAt': expires,
        'scopes': scopes,
    }
    for src_k, dst_k in (
        ('subscriptionType', 'subscriptionType'),
        ('subscription_type', 'subscriptionType'),
        ('rateLimitTier', 'rateLimitTier'),
        ('rate_limit_tier', 'rateLimitTier'),
    ):
        val = inner.get(src_k)
        if val and dst_k not in oauth_obj:
            oauth_obj[dst_k] = str(val)
    return {'claudeAiOauth': oauth_obj}


def sync_credentials(name, credentials):
    need_root()
    check_name(name)
    reg = load_registry()
    entry = reg['envs'].get(name)
    if entry is None:
        raise ValueError('no environment named %s' % name)
    euid = int(entry.get('uid') or uid_of(env_user(name)))
    doc = _normalize_claude_credentials(credentials)
    cdir = _ensure_dir(claude_home(name), 0o700, euid, euid)
    cred_path = cdir / '.credentials.json'
    atomic_write(cred_path, json.dumps(doc, ensure_ascii=False, separators=(',', ':')) + '\n',
                 mode=0o600, uid=euid, gid=euid)
    return {'ok': True, 'name': name}


def wipe_credentials(name):
    need_root()
    check_name(name)
    cred_path = claude_home(name) / '.credentials.json'
    if cred_path.exists():
        cred_path.unlink()
    return {'ok': True, 'name': name}


def ensure_account(name, proxy_url=None, max_workers=None, memory_max=None, cpu_quota=None,
                   timezone=None, credentials=None, enabled=True, allow_direct=False):
    """Idempotently create or update an isolated Docker/systemd environment for a vm2api slot."""
    need_root()
    check_name(name)
    reg = load_registry()
    if name not in reg['envs']:
        entry = create(
            name,
            proxy_url or '',
            max_workers=max_workers,
            memory_max=memory_max,
            cpu_quota=cpu_quota,
            allow_direct=allow_direct,
            enabled=bool(enabled),
            timezone=timezone,
        )
    else:
        entry = update(
            name,
            proxy_url=proxy_url,
            allow_direct=allow_direct,
            max_workers=max_workers,
            memory_max=memory_max,
            cpu_quota=cpu_quota,
            enabled=enabled,
            timezone=timezone,
        )
        if enabled:
            if unit_state(env_unit(name)) != 'active' or unit_state(egress_unit(name)) != 'active':
                _run('systemctl', 'enable', '--now', egress_unit(name), env_unit(name))
    if credentials:
        sync_credentials(name, credentials)
    if enabled:
        sock = env_sock(name)
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline and not sock.exists():
            time.sleep(0.1)
    return entry


def listing():
    reg = load_registry()
    out = []
    for name, entry in sorted((reg.get('envs') or {}).items()):
        pfile = proxy_file(name)
        has_proxy = pfile.is_file() and bool(pfile.read_text(encoding='utf-8').strip()) if os.geteuid() == 0 else pfile.exists()
        out.append({
            'name': name,
            'enabled': bool(entry.get('enabled', True)),
            'uid': entry.get('uid'),
            'egress_uid': entry.get('egress_uid'),
            'hostname': entry.get('hostname'),
            'mac_address': entry.get('mac_address', ''),
            'runtime_mode': entry.get('runtime_mode', 'systemd'),
            'os_distro': entry.get('os_distro'),
            'docker_image': entry.get('docker_image'),
            'max_workers': entry.get('max_workers', DEFAULTS['max_workers']),
            'memory_max': entry.get('memory_max', DEFAULTS['memory_max']),
            'cpu_quota': entry.get('cpu_quota', DEFAULTS['cpu_quota']),
            'timezone': entry.get('timezone', ''),
            'proxy_configured': has_proxy,
            'env': unit_state(env_unit(name)),
            'egress': unit_state(egress_unit(name)),
            'socket': env_sock(name).exists(),
        })
    return out


def gateway(action):
    need_root()
    cfg_path = ETC / 'gateway.json'
    if action == 'init':
        gw_gid = gid_of(GW_GROUP)
        if not cfg_path.is_file():
            key = 'sk-clgw-' + secrets.token_hex(24)
            cfg = {
                'listen': '127.0.0.1:%d' % GATEWAY_PORT,
                'api_keys': [key],
                'strategy': 'sticky',
                'queue_seconds': 180,
                'request_seconds': 660,
                'cooldown_seconds': 300,
            }
            atomic_write(cfg_path, json.dumps(cfg, indent=2, sort_keys=True) + '\n',
                         mode=0o640, uid=0, gid=gw_gid)
            log('gateway', 'wrote initial %s' % cfg_path)
        _write_gateway_unit()
        _run('systemctl', 'daemon-reload')
        _run('systemctl', 'enable', '--now', GATEWAY_UNIT)
        print('gateway initialized and started on 127.0.0.1:%d' % GATEWAY_PORT)
        return
    if action == 'key':
        cfg = load_json(cfg_path)
        keys = cfg.get('api_keys') or []
        if not keys:
            raise SystemExit('no api_keys in %s (run: clgw gateway init)' % cfg_path)
        print(keys[0])
        return
    if action in ('start', 'stop', 'restart'):
        _run('systemctl', action, GATEWAY_UNIT)
        print('gateway %s: ok' % action)
        return
    raise ValueError('unsupported gateway action: %s' % action)
