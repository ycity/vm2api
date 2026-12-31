"""Official unpatched @openai/codex CLI runtime installer and integrity verifier.

Downloads the official platform tarball directly from the npm registry, verifies its SHA-512
integrity digest, extracts the native ELF `codex` binary without patching a single byte, locks it
read-only (0555, root:root), and records its SHA-256 so every environment daemon re-verifies it on
startup."""
import base64
import hashlib
import json
import os
import platform
import re
import secrets
import shutil
import stat
import subprocess
import tarfile
import urllib.request
from pathlib import Path

from .common import atomic_write, log, need_root, runtime_current, runtime_dir

REGISTRY = 'https://registry.npmjs.org'
PKG_ENCODED = '@openai%2fcodex'
SEMVER_RE = re.compile(r'^[0-9]+\.[0-9]+\.[0-9]+(?:-[A-Za-z0-9._-]+)?$')
TIMEOUT = 120


def _platform_key():
    sysname = platform.system().lower()
    machine = platform.machine().lower()
    if sysname != 'linux':
        raise RuntimeError('codex-gateway runtime install supports Linux only (got %s)' % sysname)
    if machine in ('x86_64', 'amd64'):
        return '@openai/codex-linux-x64', 'linux-x64'
    if machine in ('aarch64', 'arm64'):
        return '@openai/codex-linux-arm64', 'linux-arm64'
    raise RuntimeError('unsupported Linux architecture: %s' % machine)


def _fetch_json(url):
    req = urllib.request.Request(url, headers={'Accept': 'application/json', 'User-Agent': 'codex-gateway'})
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read().decode('utf-8'))


def resolve_release(version=None):
    """Query npm registry for the exact official platform tarball URL and SHA-512 integrity."""
    if version:
        version = str(version).strip().lstrip('v')
        if not SEMVER_RE.match(version):
            raise ValueError('invalid version: %r' % version)
        meta_url = '%s/%s/%s' % (REGISTRY, PKG_ENCODED, version)
    else:
        meta_url = '%s/%s/latest' % (REGISTRY, PKG_ENCODED)
    meta = _fetch_json(meta_url)
    resolved_ver = str(meta.get('version') or '').strip()
    if not SEMVER_RE.match(resolved_ver):
        raise RuntimeError('unexpected npm version metadata: %r' % resolved_ver)
    if version and resolved_ver != version:
        raise RuntimeError('npm returned %s instead of requested %s' % (resolved_ver, version))

    dep_name, suffix = _platform_key()
    opt = meta.get('optionalDependencies') or {}
    spec = str(opt.get(dep_name) or '').strip()
    if spec.startswith('npm:@openai/codex@'):
        tag = spec.split('@openai/codex@', 1)[1]
        sub_url = '%s/%s/%s' % (REGISTRY, PKG_ENCODED, tag)
    elif spec:
        enc_dep = dep_name.replace('/', '%2f')
        sub_url = '%s/%s/%s' % (REGISTRY, enc_dep, spec)
    else:
        sub_url = '%s/%s/%s-%s' % (REGISTRY, PKG_ENCODED, resolved_ver, suffix)
    sub = _fetch_json(sub_url)
    dist = sub.get('dist') or {}
    tarball = str(dist.get('tarball') or '').strip()
    integrity = str(dist.get('integrity') or '').strip()
    if not tarball.startswith('https://') or not integrity.startswith('sha512-'):
        raise RuntimeError('npm metadata missing HTTPS tarball or sha512 integrity')
    return {
        'version': resolved_ver,
        'platform': suffix,
        'package': sub.get('name') or dep_name,
        'tarball': tarball,
        'integrity': integrity,
        'shasum': str(dist.get('shasum') or ''),
    }


def _sha256_file(path):
    h = hashlib.sha256()
    with open(path, 'rb') as fh:
        while True:
            chunk = fh.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def _sha512_b64_file(path):
    h = hashlib.sha512()
    with open(path, 'rb') as fh:
        while True:
            chunk = fh.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return 'sha512-' + base64.b64encode(h.digest()).decode('ascii')


def _extract_elf_binary(archive_path, dest_bin, binary_name, required=True):
    """Locate and extract one unpatched ELF binary from the official npm tarball."""
    candidates = []
    with tarfile.open(archive_path, 'r:gz') as tf:
        for member in tf.getmembers():
            if not member.isfile():
                continue
            base = os.path.basename(member.name)
            if base == binary_name:
                candidates.append(member)
        if not candidates:
            if required:
                raise RuntimeError('no %s binary found in official tarball' % binary_name)
            return None
        # Prefer vendor/.../bin/<name> if multiple matches exist.
        chosen = sorted(candidates, key=lambda m: (0 if '/vendor/' in m.name else 1, len(m.name)))[0]
        src = tf.extractfile(chosen)
        if src is None:
            raise RuntimeError('could not read %s from tarball' % chosen.name)
        head = src.read(4)
        if head != b'\x7fELF':
            raise RuntimeError('extracted %s is not an ELF binary' % chosen.name)
        tmp = Path(str(dest_bin) + '.tmp.' + secrets.token_hex(4))
        with open(tmp, 'wb') as out:
            out.write(head)
            shutil.copyfileobj(src, out, 1024 * 1024)
        os.chmod(tmp, 0o555)
        os.replace(tmp, dest_bin)
        return chosen.name


def _extract_codex_binary(archive_path, dest_bin):
    """Locate and extract the single unpatched ELF `codex` binary from the npm tarball."""
    return _extract_elf_binary(archive_path, dest_bin, 'codex', required=True)


def install(version=None):
    need_root()
    release = resolve_release(version)
    ver = release['version']
    root = runtime_dir()
    root.mkdir(parents=True, exist_ok=True)
    os.chmod(root, 0o755)
    stage = root / ('.stage-%s-%s' % (ver, secrets.token_hex(4)))
    target = root / ('codex-%s-%s' % (ver, release['platform']))
    stage.mkdir(parents=True, exist_ok=True)
    archive = stage / ('codex-%s-%s.tgz' % (ver, release['platform']))
    try:
        log('runtime', 'downloading official @openai/codex %s (%s)' % (ver, release['platform']))
        req = urllib.request.Request(release['tarball'], headers={'User-Agent': 'codex-gateway'})
        with urllib.request.urlopen(req, timeout=TIMEOUT) as resp, open(archive, 'wb') as out:
            shutil.copyfileobj(resp, out, 1024 * 1024)
        got_integrity = _sha512_b64_file(archive)
        if got_integrity != release['integrity']:
            raise RuntimeError('tarball SHA-512 integrity mismatch (expected %s, got %s)' % (
                release['integrity'][:24], got_integrity[:24]))
        binary_path = stage / 'codex'
        member_name = _extract_codex_binary(archive, binary_path)
        cm_path = stage / 'codex-code-mode-host'
        cm_member = _extract_elf_binary(archive, cm_path, 'codex-code-mode-host', required=False)
        proc = subprocess.run([str(binary_path), '--version'], capture_output=True, text=True, timeout=15,
                              env={'PATH': '/usr/bin:/bin', 'NO_COLOR': '1'})
        if proc.returncode != 0:
            raise RuntimeError('codex --version failed (%d): %s' % (proc.returncode, (proc.stderr or proc.stdout)[:200]))
        cli_banner = (proc.stdout or '').strip().splitlines()[0] if (proc.stdout or '').strip() else ver
        bin_sha256 = _sha256_file(binary_path)
        manifest = {
            'version': ver,
            'banner': cli_banner,
            'platform': release['platform'],
            'tarball': release['tarball'],
            'integrity': release['integrity'],
            'archive_member': member_name,
            'archive_file': archive.name,
            'binary_sha256': bin_sha256,
        }
        owned_items = [stage, archive, binary_path, stage / 'manifest.json']
        if cm_member:
            manifest['code_mode_host_member'] = cm_member
            manifest['code_mode_host_sha256'] = _sha256_file(cm_path)
            os.chmod(cm_path, 0o555)
            owned_items.append(cm_path)
        atomic_write(stage / 'manifest.json', json.dumps(manifest, indent=2, sort_keys=True) + '\n', mode=0o644)
        os.chmod(archive, 0o444)
        os.chmod(binary_path, 0o555)
        os.chmod(stage, 0o755)
        for item in owned_items:
            os.chown(item, 0, 0)
        if target.exists():
            shutil.rmtree(target)
        os.replace(stage, target)
        link_tmp = root / ('.current.%s' % secrets.token_hex(4))
        os.symlink(target.name, link_tmp)
        os.replace(link_tmp, runtime_current())
        log('runtime', 'installed official %s (sha256=%s...)' % (cli_banner, bin_sha256[:16]))
        return manifest
    except Exception:
        shutil.rmtree(stage, ignore_errors=True)
        raise


def load_manifest():
    current = runtime_current()
    manifest_path = current / 'manifest.json'
    if not manifest_path.is_file():
        raise RuntimeError('codex runtime is not installed (run: cgw runtime install)')
    return json.loads(manifest_path.read_text(encoding='utf-8')), current.resolve()


def verify(full=False):
    """Verify the installed official binary matches its manifest and is not world-writable."""
    override = os.environ.get('CGW_CODEX_BIN')
    manifest_override = os.environ.get('CGW_RUNTIME_MANIFEST')
    if override and not manifest_override:
        return {'version': 'override', 'banner': 'override', 'binary': override, 'verified': True}
    if override and manifest_override:
        manifest = json.loads(Path(manifest_override).read_text(encoding='utf-8'))
        binary_path = Path(override)
        resolved = binary_path.parent
    else:
        manifest, resolved = load_manifest()
        binary_path = resolved / 'codex'
    if not binary_path.is_file():
        raise RuntimeError('codex binary missing: %s' % binary_path)
    st = binary_path.lstat()
    if not stat.S_ISREG(st.st_mode) or (st.st_mode & 0o022):
        raise RuntimeError('codex binary has unsafe permissions: %o' % st.st_mode)
    if os.geteuid() == 0 or st.st_uid == 0:
        if st.st_uid != 0:
            raise RuntimeError('codex binary is not root-owned (uid=%d)' % st.st_uid)
    got_sha = _sha256_file(binary_path)
    if got_sha != manifest.get('binary_sha256'):
        raise RuntimeError('codex binary SHA-256 mismatch (expected %s, got %s)' % (
            manifest.get('binary_sha256'), got_sha))
    cm_expected = manifest.get('code_mode_host_sha256')
    cm_got = None
    if cm_expected:
        cm_override = os.environ.get('CGW_CODE_MODE_HOST_BIN')
        cm_path = Path(cm_override) if cm_override else (resolved / 'codex-code-mode-host')
        if not cm_path.is_file():
            raise RuntimeError('codex-code-mode-host binary missing: %s' % cm_path)
        cm_st = cm_path.lstat()
        if not stat.S_ISREG(cm_st.st_mode) or (cm_st.st_mode & 0o022):
            raise RuntimeError('codex-code-mode-host has unsafe permissions: %o' % cm_st.st_mode)
        if os.geteuid() == 0 or cm_st.st_uid == 0:
            if cm_st.st_uid != 0:
                raise RuntimeError('codex-code-mode-host is not root-owned (uid=%d)' % cm_st.st_uid)
        cm_got = _sha256_file(cm_path)
        if cm_got != cm_expected:
            raise RuntimeError('codex-code-mode-host SHA-256 mismatch (expected %s, got %s)' % (cm_expected, cm_got))
    if full and not manifest_override:
        archive = resolved / str(manifest.get('archive_file') or '')
        if not archive.is_file():
            raise RuntimeError('runtime archive missing for --full check: %s' % archive)
        got_int = _sha512_b64_file(archive)
        if got_int != manifest.get('integrity'):
            raise RuntimeError('runtime archive SHA-512 integrity mismatch')
    out = {
        'version': manifest.get('version'),
        'banner': manifest.get('banner'),
        'platform': manifest.get('platform'),
        'binary': str(binary_path),
        'binary_sha256': got_sha,
        'verified': True,
    }
    if cm_got:
        out['code_mode_host_sha256'] = cm_got
    return out


def binary():
    override = os.environ.get('CGW_CODEX_BIN')
    if override:
        return override
    return str(runtime_current().resolve() / 'codex')


def info():
    manifest, resolved = load_manifest()
    return dict(manifest, path=str(resolved / 'codex'))
