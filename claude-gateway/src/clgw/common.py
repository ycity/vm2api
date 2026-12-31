"""Paths, names, conventions, and helpers shared across every component of claude-gateway.

All paths, UIDs, systemd unit names, and ports are completely disjoint from antigravity-gateway and
codex-gateway so all three gateways run side by side on the same host without conflict."""
import grp
import json
import os
import pwd
import re
import secrets
import sys
from pathlib import Path

INSTALL = Path(os.environ.get('CLGW_INSTALL') or '/opt/claude-gateway')
ETC = Path(os.environ.get('CLGW_ETC') or '/etc/claude-gateway')
VAR = Path(os.environ.get('CLGW_VAR') or '/var/lib/claude-gateway')
RUN = Path(os.environ.get('CLGW_RUN') or '/run/claude-gateway')
SYSTEMD = Path('/etc/systemd/system')
BIN_LINK = Path('/usr/local/bin/clgw')
PYTHON = '/usr/bin/python3'

GW_USER = 'claude-gw'
GW_GROUP = 'claude-gw'
GW_UID = 30200
ENV_UID_FIRST = 33000
ENV_UID_LAST = 33999

GATEWAY_PORT = 8793
RELAY_HTTP_PORT = 18080
RELAY_SOCKS_PORT = 18081

WORKER_IDLE_SECONDS = 1800
WORKER_START_TIMEOUT = 45
MAX_WORKERS_LIMIT = 32

ENV_NAME_RE = re.compile(r'^[a-z][a-z0-9-]{0,23}$')
HOSTNAME_PREFIX = 'dev-'
ADMIN_SOCK = RUN / 'hostadmin.sock'


def log(role, message):
    sys.stderr.write('[%s] %s\n' % (role, message))
    sys.stderr.flush()


def need_root():
    if hasattr(os, 'geteuid') and os.geteuid() != 0:
        raise SystemExit('this command must run as root')


def check_name(name):
    if not isinstance(name, str) or not ENV_NAME_RE.match(name):
        raise ValueError('environment name must match %s (got %r)' % (ENV_NAME_RE.pattern, name))
    return name


def env_user(name):
    return 'clgw-%s' % name


def egress_user(name):
    return 'clgwe-%s' % name


def env_dir(name):
    return VAR / 'envs' / name


def env_home(name):
    return env_dir(name) / 'home'


def claude_home(name):
    return env_home(name) / '.claude'


def env_tmp(name):
    return env_dir(name) / 'tmp'


def env_work(name):
    return env_dir(name) / 'work'


def env_identity_dir(name):
    return env_dir(name) / 'identity'


def env_run_dir(name):
    return RUN / 'envs' / name


def env_sock(name):
    return env_run_dir(name) / 'env.sock'


def egress_sock(name):
    return env_run_dir(name) / 'egress.sock'


def proxy_file(name):
    return ETC / 'proxies' / ('%s.url' % name)


def runtime_dir():
    return INSTALL / 'runtime'


def runtime_current():
    return runtime_dir() / 'current'


def registry_path():
    return ETC / 'registry.json'


def uid_of(user):
    return pwd.getpwnam(user).pw_uid


def gid_of(group):
    return grp.getgrnam(group).gr_gid


def atomic_write(path, content, mode=0o644, uid=-1, gid=-1):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / ('.%s.%s.tmp' % (path.name, secrets.token_hex(6)))
    data = content.encode('utf-8') if isinstance(content, str) else content
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode)
    try:
        os.write(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.chmod(str(tmp), mode)
    if uid != -1 or gid != -1:
        os.chown(str(tmp), uid, gid)
    os.replace(str(tmp), str(path))


def load_json(path, default=None):
    try:
        return json.loads(Path(path).read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return {} if default is None else default


def load_registry():
    data = load_json(registry_path(), {'envs': {}})
    if not isinstance(data, dict) or not isinstance(data.get('envs'), dict):
        return {'envs': {}}
    return data


def save_registry(data):
    atomic_write(registry_path(), json.dumps(data, indent=2, sort_keys=True) + '\n', mode=0o644)
