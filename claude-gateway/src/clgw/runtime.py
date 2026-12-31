"""Official unpatched Claude Code CLI runtime installer and integrity verifier.

Downloads the official native ELF `claude` binary directly from Anthropic's release host
(`https://downloads.claude.ai/claude-code-releases`), verifies its SHA-256 checksum and exact byte
size against the official `manifest.json`, locks it read-only (`0555`, `root:root`), and records
its digest so every environment daemon re-verifies it on startup."""
import hashlib
import json
import os
import platform
import re
import secrets
import shutil
import stat
import subprocess
import urllib.request
from pathlib import Path

from .common import atomic_write, log, need_root, runtime_current, runtime_dir

RELEASE_BASE = os.environ.get('CLGW_RELEASE_BASE') or 'https://downloads.claude.ai/claude-code-releases'
SEMVER_RE = re.compile(r'^[0-9]+\.[0-9]+\.[0-9]+(?:-[A-Za-z0-9._-]+)?$')
SHA256_RE = re.compile(r'^[a-f0-9]{64}$')
TIMEOUT = 300


def _is_musl():
    for candidate in ('/lib/libc.musl-x86_64.so.1', '/lib/libc.musl-aarch64.so.1'):
        if os.path.exists(candidate):
            return True
    try:
        proc = subprocess.run(['ldd', '/bin/ls'], capture_output=True, text=True, timeout=5)
        if 'musl' in ((proc.stdout or '') + (proc.stderr or '')).lower():
            return True
    except Exception:
        pass
    return False


def _platform_key():
    sysname = platform.system().lower()
    machine = platform.machine().lower()
    if sysname != 'linux':
        raise RuntimeError('claude-gateway runtime install supports Linux only (got %s)' % sysname)
    if machine in ('x86_64', 'amd64'):
        arch = 'x64'
    elif machine in ('aarch64', 'arm64'):
        arch = 'arm64'
    else:
        raise RuntimeError('unsupported Linux architecture: %s' % machine)
    return 'linux-%s-musl' % arch if _is_musl() else 'linux-%s' % arch


def _fetch_text(url, timeout=30):
    req = urllib.request.Request(url, headers={'User-Agent': 'claude-gateway'})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read().decode('utf-8').strip()


def _fetch_json(url, timeout=30):
    return json.loads(_fetch_text(url, timeout=timeout))


def _sha256_file(path):
    h = hashlib.sha256()
    with open(path, 'rb') as fh:
        while True:
            chunk = fh.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def resolve_release(version=None):
    """Query Anthropic's official release manifest for exact platform binary URL and SHA-256."""
    if version:
        ver = str(version).strip().lstrip('v')
        if ver in ('latest', 'stable'):
            ver = _fetch_text('%s/%s' % (RELEASE_BASE, ver))
    else:
        ver = _fetch_text('%s/latest' % RELEASE_BASE)
    if not SEMVER_RE.match(ver):
        raise RuntimeError('unexpected Claude Code release version: %r' % ver)

    plat = _platform_key()
    manifest = _fetch_json('%s/%s/manifest.json' % (RELEASE_BASE, ver))
    platforms = manifest.get('platforms') or {}
    entry = platforms.get(plat)
    if not isinstance(entry, dict):
        raise RuntimeError('platform %s not found in Claude Code %s manifest' % (plat, ver))
    checksum = str(entry.get('checksum') or '').strip().lower()
    size = int(entry.get('size') or 0)
    binary_name = str(entry.get('binary') or 'claude').strip()
    if not SHA256_RE.match(checksum) or size <= 0 or '/' in binary_name:
        raise RuntimeError('invalid manifest metadata for %s %s' % (ver, plat))

    zst_checksum = ''
    zst_url = ''
    if shutil.which('zstd'):
        try:
            zst_manifest = _fetch_json('%s/%s/manifest.zst.json' % (RELEASE_BASE, ver))
            zentry = (zst_manifest.get('platforms') or {}).get(plat)
            if isinstance(zentry, dict):
                zc = str(zentry.get('checksum') or '').strip().lower()
                if SHA256_RE.match(zc):
                    zst_checksum = zc
                    zst_url = '%s/%s/%s/%s.zst' % (RELEASE_BASE, ver, plat, binary_name)
        except Exception:
            pass

    return {
        'version': ver,
        'platform': plat,
        'binary_name': binary_name,
        'url': '%s/%s/%s/%s' % (RELEASE_BASE, ver, plat, binary_name),
        'checksum': checksum,
        'size': size,
        'commit': str(manifest.get('commit') or ''),
        'build_date': str(manifest.get('buildDate') or ''),
        'zst_url': zst_url,
        'zst_checksum': zst_checksum,
    }


def _download_to(url, dest):
    req = urllib.request.Request(url, headers={'User-Agent': 'claude-gateway'})
    with urllib.request.urlopen(req, timeout=TIMEOUT) as resp, open(dest, 'wb') as out:
        shutil.copyfileobj(resp, out, 1024 * 1024)


def install(version=None):
    need_root()
    release = resolve_release(version)
    ver = release['version']
    plat = release['platform']
    root = runtime_dir()
    root.mkdir(parents=True, exist_ok=True)
    os.chmod(root, 0o755)
    stage = root / ('.stage-%s-%s' % (ver, secrets.token_hex(4)))
    target = root / ('claude-%s-%s' % (ver, plat))
    stage.mkdir(parents=True, exist_ok=True)
    binary_path = stage / 'claude'
    try:
        downloaded = False
        if release.get('zst_url') and release.get('zst_checksum') and shutil.which('zstd'):
            zst_path = stage / 'claude.zst'
            try:
                log('runtime', 'downloading official Claude Code %s (%s, zstd)' % (ver, plat))
                _download_to(release['zst_url'], zst_path)
                if _sha256_file(zst_path) == release['zst_checksum']:
                    proc = subprocess.run(['zstd', '-d', '-q', '-f', '-o', str(binary_path), str(zst_path)],
                                          capture_output=True, text=True, timeout=180)
                    if proc.returncode == 0 and binary_path.is_file():
                        downloaded = True
            except Exception as err:
                log('runtime', 'zstd download/decompress failed (%s); falling back to raw binary' % err)
            finally:
                if zst_path.exists():
                    zst_path.unlink()

        if not downloaded:
            log('runtime', 'downloading official Claude Code %s (%s)' % (ver, plat))
            _download_to(release['url'], binary_path)

        got_size = binary_path.stat().st_size
        if got_size != release['size']:
            raise RuntimeError('binary size mismatch (expected %d, got %d)' % (release['size'], got_size))
        with open(binary_path, 'rb') as fh:
            if fh.read(4) != b'\x7fELF':
                raise RuntimeError('downloaded claude binary is not an ELF executable')
        got_sha = _sha256_file(binary_path)
        if got_sha != release['checksum']:
            raise RuntimeError('binary SHA-256 mismatch (expected %s, got %s)' % (
                release['checksum'][:24], got_sha[:24]))

        os.chmod(binary_path, 0o555)
        proc = subprocess.run([str(binary_path), '--version'], capture_output=True, text=True, timeout=20,
                              env={'PATH': '/usr/bin:/bin', 'NO_COLOR': '1', 'DISABLE_AUTOUPDATER': '1'})
        if proc.returncode != 0:
            raise RuntimeError('claude --version failed (%d): %s' % (
                proc.returncode, (proc.stderr or proc.stdout)[:200]))
        banner = (proc.stdout or '').strip().splitlines()[0] if (proc.stdout or '').strip() else ver
        manifest = {
            'version': ver,
            'banner': banner,
            'platform': plat,
            'url': release['url'],
            'size': got_size,
            'binary_sha256': got_sha,
            'commit': release['commit'],
            'build_date': release['build_date'],
        }
        atomic_write(stage / 'manifest.json', json.dumps(manifest, indent=2, sort_keys=True) + '\n', mode=0o644)
        os.chmod(stage, 0o755)
        for item in (stage, binary_path, stage / 'manifest.json'):
            os.chown(item, 0, 0)
        if target.exists():
            shutil.rmtree(target)
        os.replace(stage, target)
        link_tmp = root / ('.current.%s' % secrets.token_hex(4))
        os.symlink(target.name, link_tmp)
        os.replace(link_tmp, runtime_current())
        log('runtime', 'installed official Claude Code %s (sha256=%s...)' % (banner, got_sha[:16]))
        return manifest
    except Exception:
        shutil.rmtree(stage, ignore_errors=True)
        raise


def load_manifest():
    current = runtime_current()
    manifest_path = current / 'manifest.json'
    if not manifest_path.is_file():
        raise RuntimeError('claude runtime is not installed (run: clgw runtime install)')
    return json.loads(manifest_path.read_text(encoding='utf-8')), current.resolve()


def verify(full=False):
    """Verify the installed official binary matches its manifest and is not world-writable."""
    override = os.environ.get('CLGW_CLAUDE_BIN')
    manifest_override = os.environ.get('CLGW_RUNTIME_MANIFEST')
    if override and not manifest_override:
        return {'version': 'override', 'banner': 'override', 'binary': override, 'verified': True}
    if override and manifest_override:
        manifest = json.loads(Path(manifest_override).read_text(encoding='utf-8'))
        binary_path = Path(override)
    else:
        manifest, resolved = load_manifest()
        binary_path = resolved / 'claude'
    if not binary_path.is_file():
        raise RuntimeError('claude binary missing: %s' % binary_path)
    st = binary_path.lstat()
    if not stat.S_ISREG(st.st_mode) or (st.st_mode & 0o022):
        raise RuntimeError('claude binary has unsafe permissions: %o' % st.st_mode)
    if os.geteuid() == 0 or st.st_uid == 0:
        if st.st_uid != 0:
            raise RuntimeError('claude binary is not root-owned (uid=%d)' % st.st_uid)
    got_sha = _sha256_file(binary_path)
    if got_sha != manifest.get('binary_sha256'):
        raise RuntimeError('claude binary SHA-256 mismatch (expected %s, got %s)' % (
            manifest.get('binary_sha256'), got_sha))
    out = {
        'version': manifest.get('version'),
        'banner': manifest.get('banner'),
        'platform': manifest.get('platform'),
        'binary': str(binary_path),
        'binary_sha256': got_sha,
        'verified': True,
    }
    if full:
        proc = subprocess.run([str(binary_path), '--version'], capture_output=True, text=True, timeout=20,
                              env={'PATH': '/usr/bin:/bin', 'NO_COLOR': '1', 'DISABLE_AUTOUPDATER': '1'})
        if proc.returncode != 0:
            raise RuntimeError('claude --version failed during --full verify (%d)' % proc.returncode)
        out['live_version'] = (proc.stdout or '').strip().splitlines()[0]
    return out


def binary():
    override = os.environ.get('CLGW_CLAUDE_BIN')
    if override:
        return override
    return str(runtime_current().resolve() / 'claude')


def info():
    manifest, resolved = load_manifest()
    return dict(manifest, path=str(resolved / 'claude'))
