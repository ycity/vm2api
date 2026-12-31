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

from . import common, runtime
from .common import (ADMIN_DIR, ADMIN_SOCK, ENV_UID_MAX, ENV_UID_MIN, ETC, GATEWAY_PORT, GW_GROUP, GW_ID, GW_USER,
                     HOSTADMIN_SERVICE_UNIT, HOSTADMIN_SOCKET_UNIT, IDENTITY_DIR, LAUNCHER, PANEL_TITLE_RE, PYTHON, ROOT,
                     RUNNER, UNIT_DIR, VAR, VM2API_DIR, VM2API_ID_RE, atomic_write, egress_group, egress_sock_dir,
                     egress_user, env_group, env_home, env_sock, env_sock_dir, env_tmp, env_user, env_var_dir, env_work,
                     free_id_pair, gid_of, hosts_file, hostname_file, identity_dir, identity_file, is_valid_name,
                     load_registry, machine_id_file, need_root, now, proxy_file, run, save_registry, unit_names, vm2api_id,
                     write_json)
from .egress import parse_proxy

GATEWAY_UNIT = 'antigravity-gateway.service'

DEFAULTS = {'max_workers': 2, 'memory_max': '5G', 'cpu_quota': '300%'}
LAUNCHER_TEXT = '#!/bin/sh\nexec %s -I -B %s cli "$@"\n' % (PYTHON, RUNNER)
LIMITS = {'max_workers': (re.compile(r'^(?:[1-9]|[1-9]\d|1[01]\d|12[0-8])$'), 'a whole number from 1 to 128'),
          'memory_max': (re.compile(r'^[1-9]\d*(K|M|G)$'), 'a size such as 5G'),
          'cpu_quota': (re.compile(r'^([1-9]\d?|1\d\d|200|300|400)%$'), '10% to 400%')}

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


def create(name, proxy_url, start=True, panel=None, identity=None, **options):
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
    hostname = _random_hostname()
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
        _write_proxy(name, proxy_url, egress_uid)
        for unit, text in zip(unit_names(name), (egress_unit(name), env_unit(name, spec))):
            atomic_write(UNIT_DIR / unit, text.encode())
        registry = load_registry()
        registry['envs'][name] = {'uid': uid, 'egress_uid': egress_uid, 'hostname': hostname, 'created': now(),
                                  'enabled': True, **spec}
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
    entry.update(spec)
    entry['changed'] = now()
    save_registry(registry)
    atomic_write(UNIT_DIR / unit_names(name)[1], env_unit(name, spec).encode())
    run('systemctl', 'daemon-reload')
    if restart and entry.get('enabled', True):
        run('systemctl', 'restart', unit_names(name)[1], timeout=120)
    print('environment %s takes up to %d workers at once' % (name, int(limit)))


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
                     'vm2api': (entry.get('vm2api') or {}).get('id'),
                     'egress': unit_state(egress_service), 'env': unit_state(env_service),
                     'socket': env_sock(name).exists()})
    return rows
