"""Host provisioning for codex-gateway: system accounts, isolated environment dirs, systemd units,
proxy bindings, and official `$CODEX_HOME/auth.json` management.

All mutations require root (invoked either by `cgw` CLI or by the root-only socket-activated
`codex-hostadmin` helper)."""
import base64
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
except ImportError:  # Python 3.8 fallback
    ZoneInfo = None

from . import egress
from .common import (ADMIN_SOCK, BIN_LINK, ENV_UID_FIRST, ENV_UID_LAST, ETC, GATEWAY_PORT, GW_GROUP,
                     GW_UID, GW_USER, HOSTNAME_PREFIX, INSTALL, MAX_WORKERS_LIMIT, PYTHON, RUN, SYSTEMD, VAR,
                     VM2API_DIR, VM2API_TOKEN, atomic_write, check_name, codex_home, egress_user,
                     env_dir, env_home, env_identity_dir, env_run_dir, env_sock, env_tmp, env_user,
                     env_work, gid_of, load_json, load_registry, log, need_root, proxy_file,
                     save_registry, uid_of)

DEFAULTS = {'max_workers': 2, 'memory_max': '2G', 'cpu_quota': '200%'}
TMPFILES = Path('/etc/tmpfiles.d')
MEMORY_MAX_RE = re.compile(r'^[1-9]\d*[KMG]$')
CPU_QUOTA_RE = re.compile(r'^[1-9]\d*%$')


def _validate_memory_max(value):
    text = str(value).strip()
    if not MEMORY_MAX_RE.match(text):
        raise ValueError('invalid memory_max %r (expected e.g. 2G, 6G, 512M)' % (value,))
    return text


def _validate_cpu_quota(value):
    text = str(value).strip()
    if not CPU_QUOTA_RE.match(text):
        raise ValueError('invalid cpu_quota %r (expected e.g. 200%%, 300%%)' % (value,))
    return text
GATEWAY_UNIT = 'codex-gateway.service'
HOSTADMIN_SOCKET = 'codex-hostadmin.socket'
HOSTADMIN_SERVICE = 'codex-hostadmin@.service'


def env_unit(name):
    return 'codex-env-%s.service' % name


def egress_unit(name):
    return 'codex-egress-%s.service' % name


def _run(*args, check=True):
    proc = subprocess.run(list(args), capture_output=True, text=True)
    if check and proc.returncode != 0:
        raise RuntimeError('%s failed (%d): %s' % (' '.join(args), proc.returncode, (proc.stderr or proc.stdout).strip()[:300]))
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
Description=Codex Gateway (official codex CLI pool and vm2api ABI 2 host)
After=network-online.target codex-hostadmin.socket systemd-tmpfiles-setup.service
Wants=network-online.target codex-hostadmin.socket

[Service]
Type=simple
User={user}
Group={group}
ExecStart={python} -I -B {install}/run.py _gateway
Restart=on-failure
RestartSec=2
NoNewPrivileges=yes
PrivateTmp=yes
ProtectSystem=strict
ProtectHome=yes
ReadWritePaths={vm2api_dir} {run_dir}
ReadOnlyPaths={etc_dir} {install}

[Install]
WantedBy=multi-user.target
""".format(user=GW_USER, group=GW_GROUP, python=PYTHON, install=INSTALL,
           vm2api_dir=VM2API_DIR, run_dir=RUN, etc_dir=ETC)
    atomic_write(SYSTEMD / GATEWAY_UNIT, unit, mode=0o644)


def _write_hostadmin_units():
    sock_unit = """[Unit]
Description=Codex Gateway Host Admin Socket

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
Description=Codex Gateway Host Admin Worker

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


TZ_RE = re.compile(r'^[A-Za-z0-9._+-]+(?:/[A-Za-z0-9._+-]+)*$')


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


def _read_vm2api_slot_timezone(name, credential_path=None):
    """Best-effort lookup of vm2api's proxy_geo timezone for a slot from `/opt/vm2api/vms/<id>.json`."""
    candidates = []
    if credential_path:
        cp = _valid_vm2api_cred_path(credential_path)
        if cp is not None:
            candidates.append(cp.parent.parent / (cp.parent.name + '.json'))
    base = Path(os.environ.get('CGW_VM2API_VMS_DIR') or '/opt/vm2api/vms')
    candidates.append(base / ('%s.json' % name))
    for path in candidates:
        try:
            if not path.is_file() or path.is_symlink():
                continue
            doc = json.loads(path.read_text(encoding='utf-8'))
            if not isinstance(doc, dict):
                continue
            tz = doc.get('timezone')
            if not tz:
                tz = (((doc.get('computer_profile') or {}).get('egress') or {}).get('geo') or {}).get('timezone')
            valid = validate_timezone(tz)
            if valid:
                return valid
        except Exception:
            continue
    return ''


MANAGED_REQUIREMENTS = (
    '# Written by codex-gateway and bind-mounted read-only into every environment.\n'
    '# The official CLI re-enables its built-in unified exec unless a requirements layer pins it\n'
    '# (config and per-thread `features.unified_exec=false` are overridden). Pinned off, the\n'
    '# official CLI has no shell of its own to run inside the sandbox; client tools are the\n'
    '# only tools (the model catalog handling lives in cgw.model_catalog).\n'
    '[features]\n'
    'unified_exec = false\n'
)
MANAGED_REQUIREMENTS_PATH = ETC / 'requirements.toml'
MANAGED_REQUIREMENTS_TARGET = '/etc/codex/requirements.toml'


def _ensure_managed_requirements(path=None):
    """Keep the managed requirements layer that pins the official CLI's built-in exec off."""
    path = Path(path) if path is not None else MANAGED_REQUIREMENTS_PATH
    if not path.is_file() or path.read_text(encoding='utf-8') != MANAGED_REQUIREMENTS:
        atomic_write(path, MANAGED_REQUIREMENTS, mode=0o644)
    return path


def _base_tmpfile():
    return TMPFILES / 'codex-gateway.conf'


def _env_tmpfile(name):
    return TMPFILES / ('codex-gateway-env-%s.conf' % name)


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
Description=Codex Gateway Egress Proxy for {name}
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
NoNewPrivileges=yes
PrivateTmp=yes
PrivateDevices=yes
ProtectSystem=strict
ProtectHome=yes
CapabilityBoundingSet=
AmbientCapabilities=
ReadOnlyPaths={pfile} {install}
ReadWritePaths={rdir}

[Install]
WantedBy=multi-user.target
""".format(name=name, x_user=x_user, e_user=e_user, python=PYTHON, install=INSTALL, pfile=pfile, rdir=rdir)


def _env_unit_text(name, max_workers, memory_max, cpu_quota, timezone='', managed=None):
    e_user = env_user(name)
    edir = env_dir(name)
    rdir = env_run_dir(name)
    ident = env_identity_dir(name)
    tz_valid = validate_timezone(timezone)
    tz_line = ('Environment=TZ=%s\n' % tz_valid) if tz_valid else ''
    managed = str(managed if managed is not None else MANAGED_REQUIREMENTS_PATH)
    return """[Unit]
Description=Codex Gateway Isolated Environment {name}
After={egress_unit} systemd-tmpfiles-setup.service
Requires={egress_unit}

[Service]
Type=simple
User={e_user}
Group={e_user}
SupplementaryGroups={gw_group}
Environment=CGW_MAX_WORKERS={max_workers}
Environment=CGW_HOME_DIR=/home/dev
Environment=CGW_WORKSPACE_DIR=/home/dev/workspace
{tz_line}ExecStart={python} -I -B {install}/run.py _envd {name}
Restart=on-failure
RestartSec=2
PrivateNetwork=yes
PrivateTmp=yes
PrivateDevices=yes
ProtectSystem=strict
ProtectHome=tmpfs
MemoryMax={memory_max}
CPUQuota={cpu_quota}
CapabilityBoundingSet=CAP_SYS_ADMIN
AmbientCapabilities=CAP_SYS_ADMIN
BindReadOnlyPaths={ident}/hostname:/etc/hostname {ident}/machine-id:/etc/machine-id {managed}:{target}
BindPaths={edir}/home:/home/dev {edir}/work:/home/dev/workspace
ReadOnlyPaths={install}
ReadWritePaths={edir}/home {edir}/tmp {edir}/work {rdir}

[Install]
WantedBy=multi-user.target
""".format(name=name, egress_unit=egress_unit(name), e_user=e_user, gw_group=GW_GROUP,
           max_workers=int(max_workers), tz_line=tz_line, python=PYTHON, install=INSTALL,
           memory_max=memory_max, cpu_quota=cpu_quota, ident=ident, edir=edir, rdir=rdir,
           managed=managed, target=MANAGED_REQUIREMENTS_TARGET)


def _write_env_units(name, max_workers, memory_max, cpu_quota, timezone=''):
    managed = _ensure_managed_requirements()
    _write_base_tmpfile()
    _write_env_tmpfile(name)
    atomic_write(SYSTEMD / egress_unit(name), _egress_unit_text(name), mode=0o644)
    atomic_write(SYSTEMD / env_unit(name),
                 _env_unit_text(name, max_workers, memory_max, cpu_quota, timezone, managed=managed), mode=0o644)


def _refresh_units(name, entry):
    """Render both units from the current template and reload systemd."""
    _write_env_units(name, entry.get('max_workers', DEFAULTS['max_workers']),
                     entry.get('memory_max', DEFAULTS['memory_max']),
                     entry.get('cpu_quota', DEFAULTS['cpu_quota']), timezone=entry.get('timezone', ''))
    _run('systemctl', 'daemon-reload')


def _units_stale(name, entry=None):
    """True when an on-disk unit differs from what the current template renders."""
    if entry is None:
        entry = load_registry()['envs'].get(name) or {}
    expected = (
        (SYSTEMD / egress_unit(name), _egress_unit_text(name)),
        (SYSTEMD / env_unit(name), _env_unit_text(
            name, entry.get('max_workers', DEFAULTS['max_workers']), entry.get('memory_max', DEFAULTS['memory_max']),
            entry.get('cpu_quota', DEFAULTS['cpu_quota']), entry.get('timezone', ''))),
    )
    for path, text in expected:
        try:
            if path.read_text(encoding='utf-8') != text:
                return True
        except (OSError, UnicodeDecodeError):
            return True
    return False


def _ensure_workspace_dir(name):
    euid = uid_of(env_user(name))
    egid = gid_of(env_user(name))
    _ensure_dir(env_home(name) / 'workspace', 0o700, euid, egid)


def install_base():
    """Create base directories, codex-gw user, CLI symlink, and base systemd units."""
    need_root()
    gid = _ensure_group(GW_GROUP, GW_UID)
    uid = _ensure_user(GW_USER, GW_UID, gid)
    _ensure_dir(ETC, 0o755, 0, 0)
    _ensure_dir(ETC / 'proxies', 0o711, 0, 0)
    _ensure_managed_requirements()
    _ensure_dir(VAR, 0o755, 0, 0)
    _ensure_dir(VAR / 'envs', 0o711, 0, 0)
    _ensure_dir(VM2API_DIR, 0o750, uid, gid)
    _ensure_dir(RUN, 0o755, 0, 0)
    _ensure_dir(RUN / 'envs', 0o755, 0, 0)
    _write_base_tmpfile()
    if not VM2API_TOKEN.is_file():
        atomic_write(VM2API_TOKEN, secrets.token_hex(24) + '\n', mode=0o600, uid=uid, gid=gid)
    else:
        os.chmod(VM2API_TOKEN, 0o600)
        os.chown(VM2API_TOKEN, uid, gid)
    if not (ETC / 'registry.json').is_file():
        save_registry({'envs': {}})
    launcher = '#!/usr/bin/env bash\nexec %s -I -B %s/run.py "$@"\n' % (PYTHON, INSTALL)
    atomic_write(BIN_LINK, launcher, mode=0o755)
    _write_hostadmin_units()
    _write_gateway_unit()
    _run('systemctl', 'daemon-reload')
    _run('systemctl', 'enable', '--now', HOSTADMIN_SOCKET)
    log('install', 'base directories, %s user, %s, and hostadmin socket are ready' % (GW_USER, BIN_LINK))


def _ensure_codex_config(name, euid, egid):
    """Ensure `$CODEX_HOME/config.toml` keeps auth in file storage and disables auto-updates."""
    chome = codex_home(name)
    _ensure_dir(chome, 0o700, euid, egid)
    cfg = chome / 'config.toml'
    if not cfg.is_file():
        content = (
            'cli_auth_credentials_store = "file"\n'
            'check_for_update_on_startup = false\n'
            '\n'
            '[analytics]\n'
            'enabled = false\n'
        )
        atomic_write(cfg, content, mode=0o600, uid=euid, gid=egid)


def create(name, proxy_url, max_workers=None, memory_max=None, cpu_quota=None, allow_direct=False,
           enabled=True, timezone=None, credential_path=None):
    """Create a fully isolated Linux environment for one ChatGPT/Codex account."""
    need_root()
    check_name(name)
    raw_proxy = str(proxy_url or '').strip()
    if raw_proxy:
        egress.parse_proxy(raw_proxy, allow_direct=allow_direct)
    elif not allow_direct:
        # Allowed to store empty proxy only when caller explicitly requests fail-closed unbound slot
        pass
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
    gw_gid = gid_of(GW_GROUP)

    edir = _ensure_dir(env_dir(name), 0o711, 0, 0)
    _ensure_dir(env_home(name), 0o700, euid, egid)
    _ensure_dir(env_home(name) / 'workspace', 0o700, euid, egid)
    _ensure_dir(env_tmp(name), 0o700, euid, egid)
    _ensure_dir(env_work(name), 0o700, euid, egid)
    ident = _ensure_dir(env_identity_dir(name), 0o755, 0, 0)
    _ensure_codex_config(name, euid, egid)

    hostname = HOSTNAME_PREFIX + secrets.token_hex(4)
    machine_id = secrets.token_hex(16)
    atomic_write(ident / 'hostname', hostname + '\n', mode=0o644)
    atomic_write(ident / 'machine-id', machine_id + '\n', mode=0o644)

    rdir = _ensure_dir(env_run_dir(name), 0o770, euid, gw_gid)
    os.chown(rdir, euid, gw_gid)
    # Give egress user group traverse/write via e_user group on run dir by creating subdir/ACL-free:
    # Actually egress unit has SupplementaryGroups=e_user and env unit has Group=e_user + SupplementaryGroups=gw_group.
    # So make rdir owned by e_user:gw_group mode 0770? Wait: egress needs to create egress.sock inside rdir!
    # If rdir is owned by x_user:e_user mode 0770 and GW_USER is in... wait: gw_user needs to connect to env.sock!
    # Make RUN/envs/<name> mode 0775 (0771) owned by e_user:e_user so both e_user (owner) and x_user (SupplementaryGroups=e_user)
    # can create sockets there, while env.sock is 0660 e_user:codex-gw and egress.sock is 0660 x_user:e_user!
    os.chown(rdir, euid, egid)
    os.chmod(rdir, 0o771)

    pfile = proxy_file(name)
    atomic_write(pfile, (raw_proxy + '\n') if raw_proxy else '', mode=0o600, uid=xuid, gid=xgid)

    mw = max(1, min(MAX_WORKERS_LIMIT, int(max_workers or DEFAULTS['max_workers'])))
    mm = _validate_memory_max(memory_max or DEFAULTS['memory_max'])
    cq = _validate_cpu_quota(cpu_quota or DEFAULTS['cpu_quota'])
    tz = validate_timezone(timezone) or _read_vm2api_slot_timezone(name, credential_path=credential_path)
    _write_env_units(name, mw, mm, cq, timezone=tz)

    now_iso = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0).isoformat().replace('+00:00', 'Z')
    reg['envs'][name] = {
        'name': name,
        'uid': euid,
        'egress_uid': xuid,
        'hostname': hostname,
        'max_workers': mw,
        'memory_max': mm,
        'cpu_quota': cq,
        'timezone': tz,
        'enabled': bool(enabled),
        'created': now_iso,
        'changed': now_iso,
    }
    save_registry(reg)
    _run('systemctl', 'daemon-reload')
    if enabled:
        _run('systemctl', 'enable', '--now', egress_unit(name), env_unit(name))
        sock = env_sock(name)
        deadline = time.monotonic() + 10.0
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
    return previous


def update(name, proxy_url=None, allow_direct=False, max_workers=None, memory_max=None, cpu_quota=None,
           enabled=None, timezone=None, credential_path=None, force_units=False):
    need_root()
    check_name(name)
    reg = load_registry()
    entry = reg['envs'].get(name)
    if entry is None:
        raise ValueError('no environment named %s' % name)
    changed = False
    units_changed = bool(force_units)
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
    eff_tz = validate_timezone(timezone) if timezone is not None else ''
    if not eff_tz:
        eff_tz = _read_vm2api_slot_timezone(name, credential_path=credential_path)
    if eff_tz and entry.get('timezone') != eff_tz:
        entry['timezone'] = eff_tz
        units_changed = True
        changed = True
    if enabled is not None and bool(enabled) != bool(entry.get('enabled', True)):
        entry['enabled'] = bool(enabled)
        changed = True
    if units_changed:
        _ensure_workspace_dir(name)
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


def _decode_jwt_claims(token):
    if not isinstance(token, str) or token.count('.') < 2:
        return {}
    try:
        payload = token.split('.')[1]
        payload += '=' * ((4 - len(payload) % 4) % 4)
        return json.loads(base64.urlsafe_b64decode(payload.encode('ascii')).decode('utf-8'))
    except Exception:
        return {}


def _valid_vm2api_cred_path(credential_path):
    """Only allow vm2api's per-slot `codex-credentials.json` under `/opt/vm2api/vms/<id>/`."""
    if not isinstance(credential_path, str) or not credential_path.strip():
        return None
    p = Path(credential_path.strip())
    if not p.is_absolute() or p.name != 'codex-credentials.json' or '..' in p.parts:
        return None
    base = Path(os.environ.get('CGW_VM2API_VMS_DIR') or '/opt/vm2api/vms').resolve()
    try:
        parent = p.parent.resolve()
        parent.relative_to(base)
    except (OSError, ValueError):
        return None
    if parent == base or p.is_symlink():
        return None
    return p


def _write_vm2api_cred_file(credential_path, credential, meta):
    target = _valid_vm2api_cred_path(credential_path)
    if target is None:
        return
    email = (meta or {}).get('email') or credential.get('email') or None
    acct_id = (meta or {}).get('account_id') or credential.get('chatgpt_account_id') or credential.get('account_id') or None
    plan = (meta or {}).get('plan_type') or credential.get('chatgpt_plan_type') or None
    exp = credential.get('expires_at') or (meta or {}).get('expires_at') or 0
    row = {
        'id': email or acct_id or 'codex',
        'access_token': str(credential.get('access_token') or '').strip(),
        'refresh_token': str(credential.get('refresh_token') or '').strip(),
        'id_token': str(credential.get('id_token') or '').strip(),
        'expires_at': exp,
        'chatgpt_account_id': acct_id,
        'email': email,
    }
    if plan:
        row['chatgpt_plan_type'] = plan
    if credential.get('chatgpt_subscription_active_until'):
        row['chatgpt_subscription_active_until'] = credential['chatgpt_subscription_active_until']
    atomic_write(target, json.dumps({'accounts': [row]}, indent=2) + '\n', mode=0o600, uid=0, gid=0)


def write_auth(name, credential, credential_path=None):
    """Write official `$CODEX_HOME/auth.json` inside the isolated environment (0600, env UID),
    and when vm2api supplies its per-slot `credential_path`, mirror the ABI 2 single-writer file
    (0600, root:root) so panel quota refresh, catalog sync, and STOP->START stay in sync."""
    need_root()
    check_name(name)
    reg = load_registry()
    if name not in reg['envs']:
        raise ValueError('no environment named %s' % name)
    if not isinstance(credential, dict):
        raise ValueError('credential must be a JSON object')
    access = str(credential.get('access_token') or '').strip()
    refresh = str(credential.get('refresh_token') or '').strip()
    id_token = str(credential.get('id_token') or '').strip()
    account_id = str(credential.get('chatgpt_account_id') or credential.get('account_id') or '').strip()
    if not access and not refresh:
        raise ValueError('credential must include access_token or refresh_token')
    if not account_id:
        for tok in (access, id_token):
            claims = _decode_jwt_claims(tok)
            auth_ns = claims.get('https://api.openai.com/auth') or {}
            if isinstance(auth_ns, dict) and auth_ns.get('chatgpt_account_id'):
                account_id = str(auth_ns['chatgpt_account_id'])
                break
    euid = uid_of(env_user(name))
    egid = gid_of(env_user(name))
    _ensure_codex_config(name, euid, egid)
    now_iso = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0).isoformat().replace('+00:00', 'Z')
    auth_doc = {
        'auth_mode': 'chatgpt',
        'OPENAI_API_KEY': None,
        'tokens': {
            'id_token': id_token,
            'access_token': access,
            'refresh_token': refresh,
            'account_id': account_id or None,
        },
        'last_refresh': now_iso,
    }
    atomic_write(codex_home(name) / 'auth.json', json.dumps(auth_doc, indent=2) + '\n',
                 mode=0o600, uid=euid, gid=egid)
    meta = read_auth_meta(name)
    if credential_path:
        _write_vm2api_cred_file(credential_path, credential, meta)
    return meta


def seed_auth_from_file(name, credential_path):
    """Re-seed `$CODEX_HOME/auth.json` from vm2api's per-slot `codex-credentials.json` if present."""
    need_root()
    check_name(name)
    if (codex_home(name) / 'auth.json').is_file():
        return read_auth_meta(name)
    src = _valid_vm2api_cred_path(credential_path)
    if src is None or not src.is_file():
        return {'present': False}
    doc = load_json(src, {})
    accounts = doc.get('accounts') if isinstance(doc.get('accounts'), list) else []
    first = accounts[0] if accounts and isinstance(accounts[0], dict) else None
    if not first or not (first.get('access_token') or first.get('refresh_token')):
        return {'present': False}
    return write_auth(name, first, credential_path=None)


def sync_auth_to_file(name, credential_path):
    """Mirror refreshed tokens from `$CODEX_HOME/auth.json` back to vm2api's `codex-credentials.json`."""
    need_root()
    check_name(name)
    auth_path = codex_home(name) / 'auth.json'
    if not auth_path.is_file():
        return {'synced': False}
    doc = load_json(auth_path, {})
    tokens = doc.get('tokens') if isinstance(doc.get('tokens'), dict) else {}
    if not (tokens.get('access_token') or tokens.get('refresh_token')):
        return {'synced': False}
    meta = read_auth_meta(name)
    _write_vm2api_cred_file(credential_path, {
        'access_token': tokens.get('access_token') or '',
        'refresh_token': tokens.get('refresh_token') or '',
        'id_token': tokens.get('id_token') or '',
        'chatgpt_account_id': tokens.get('account_id') or meta.get('account_id') or '',
        'email': meta.get('email'),
        'expires_at': meta.get('expires_at') or 0,
        'chatgpt_plan_type': meta.get('plan_type'),
    }, meta)
    return {'synced': True}


def read_auth_meta(name):
    """Return ONLY non-secret metadata about `$CODEX_HOME/auth.json` (never tokens)."""
    need_root()
    check_name(name)
    path = codex_home(name) / 'auth.json'
    if not path.is_file():
        return {'present': False, 'auth_mode': None, 'email': None, 'plan_type': None,
                'account_id': None, 'expires_at': None, 'has_refresh': False}
    doc = load_json(path, {})
    tokens = doc.get('tokens') if isinstance(doc.get('tokens'), dict) else {}
    access = str(tokens.get('access_token') or '')
    id_tok = str(tokens.get('id_token') or '')
    refresh = str(tokens.get('refresh_token') or '')
    email = None
    plan_type = None
    account_id = tokens.get('account_id') or None
    expires_at = None
    for tok in (id_tok, access):
        claims = _decode_jwt_claims(tok)
        if not claims:
            continue
        if not email and isinstance(claims.get('email'), str):
            email = claims['email']
        auth_ns = claims.get('https://api.openai.com/auth') or {}
        if isinstance(auth_ns, dict):
            if not plan_type and auth_ns.get('chatgpt_plan_type'):
                plan_type = str(auth_ns['chatgpt_plan_type'])
            if not account_id and auth_ns.get('chatgpt_account_id'):
                account_id = str(auth_ns['chatgpt_account_id'])
        if tok == access and isinstance(claims.get('exp'), (int, float)):
            expires_at = int(claims['exp']) * 1000
    return {
        'present': bool(access or refresh),
        'auth_mode': doc.get('auth_mode') or ('chatgpt' if (access or refresh) else None),
        'email': email,
        'plan_type': plan_type,
        'account_id': account_id,
        'expires_at': expires_at,
        'has_refresh': bool(refresh),
        'last_refresh': doc.get('last_refresh'),
    }


def remove_auth(name):
    need_root()
    check_name(name)
    path = codex_home(name) / 'auth.json'
    if path.exists():
        path.unlink()
    return {'removed': True}


def control(name, action):
    need_root()
    check_name(name)
    if action in ('restart', 'enable'):
        entry = load_registry()['envs'].get(name)
        if entry is None:
            raise ValueError('no environment named %s' % name)
        if _units_stale(name, entry):
            # Start from the current unit template (new sandbox mounts or limits), not a stale file.
            _ensure_workspace_dir(name)
            _refresh_units(name, entry)
            log('envs', 'environment %s units refreshed from the current template' % name)
    if action == 'restart':
        _run('systemctl', 'restart', egress_unit(name))
        _run('systemctl', 'restart', env_unit(name))
    elif action == 'enable':
        _run('systemctl', 'enable', '--now', egress_unit(name), env_unit(name))
    elif action == 'disable':
        _run('systemctl', 'disable', '--now', env_unit(name), egress_unit(name), check=False)
    else:
        raise ValueError('unknown action: %s' % action)


def listing():
    reg = load_registry()
    rows = []
    for name in sorted(reg['envs']):
        entry = reg['envs'][name]
        rows.append({
            'name': name,
            'uid': entry.get('uid'),
            'hostname': entry.get('hostname'),
            'max_workers': entry.get('max_workers', DEFAULTS['max_workers']),
            'memory_max': entry.get('memory_max', DEFAULTS['memory_max']),
            'cpu_quota': entry.get('cpu_quota', DEFAULTS['cpu_quota']),
            'enabled': entry.get('enabled', True),
            'egress': unit_state(egress_unit(name)),
            'env': unit_state(env_unit(name)),
            'socket': env_sock(name).exists(),
        })
    return rows


def gateway(action):
    need_root()
    cfg_path = ETC / 'gateway.json'
    if action == 'init':
        if not cfg_path.is_file():
            key = 'cgw_' + secrets.token_hex(24)
            cfg = {
                'listen': '127.0.0.1:%d' % GATEWAY_PORT,
                'api_keys': [key],
                'strategy': 'sticky',
                'vm2api': {'enabled': True},
            }
            gw_uid = uid_of(GW_USER)
            gw_gid = gid_of(GW_GROUP)
            atomic_write(cfg_path, json.dumps(cfg, indent=2) + '\n', mode=0o640, uid=0, gid=gw_gid)
            os.chown(VM2API_DIR, gw_uid, gw_gid)
            log('gateway', 'wrote %s with a new API key' % cfg_path)
        _run('systemctl', 'enable', '--now', GATEWAY_UNIT)
    elif action == 'key':
        cfg = load_json(cfg_path, {})
        keys = cfg.get('api_keys') or []
        if not keys:
            raise SystemExit('no API keys in %s' % cfg_path)
        print(keys[0])
    elif action in ('start', 'stop', 'restart'):
        _run('systemctl', action, GATEWAY_UNIT)
    else:
        raise ValueError('unknown gateway action: %s' % action)
