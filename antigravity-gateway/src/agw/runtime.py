"""Installing and verifying the official Antigravity CLI runtime.

The same discipline T3 Code applies: the release comes from Google's own manifest, the download URL
must sit under the official bucket, the archive is checked against the manifest's SHA-512, and the
installed binary is locked read-only so the CLI's self-updater cannot replace it. The gateway never
patches the binary; every service start re-checks it against what was installed."""
import hashlib
import json
import os
import platform
import stat
import tarfile
import urllib.request
from pathlib import Path

from .common import HEX512_RE, RELEASE_RE, RUNTIME, VERSION_RE, MANIFEST_BASE, atomic_write, digest_file, log, now


def _manifest_name(machine=None):
    arch = (machine if machine is not None else platform.machine()).lower()
    if arch in ('aarch64', 'arm64'):
        return 'linux_arm64.json'
    if arch in ('x86_64', 'amd64'):
        return 'linux_amd64.json'
    raise RuntimeProblem('unsupported Linux architecture: %s' % arch)


def manifest_url(machine=None):
    return MANIFEST_BASE + '/' + _manifest_name(machine)


MANIFEST = MANIFEST_BASE + '/' + (
    'linux_arm64.json' if platform.machine().lower() in ('aarch64', 'arm64') else 'linux_amd64.json'
)
ACTIVE = RUNTIME / 'active.json'
EXECUTABLE = 'antigravity'
MAX_ARCHIVE = 512 * 1024 * 1024
MAX_EXECUTABLE = 1024 * 1024 * 1024


class RuntimeProblem(Exception):
    pass


def validate_manifest(manifest):
    version = str(manifest.get('version', ''))
    url = str(manifest.get('url', ''))
    sha512 = str(manifest.get('sha512', '')).lower()
    if not (VERSION_RE.match(version) and RELEASE_RE.match(url) and HEX512_RE.match(sha512)):
        raise RuntimeProblem('manifest is not an official linux release')
    return {'version': version, 'url': url, 'sha512': sha512}


def fetch_manifest(timeout=60):
    request = urllib.request.Request(MANIFEST, headers={'User-Agent': 'antigravity-gateway', 'Accept': 'application/json'})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return validate_manifest(json.load(response))


def download(url, sha512, dest):
    """Stream the archive to dest, hashing on the way; the file only appears under its name if the hash matches."""
    dest = Path(dest)
    dest.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
    part = dest.with_name(dest.name + '.part')
    digest = hashlib.sha512()
    size = 0
    request = urllib.request.Request(url, headers={'User-Agent': 'antigravity-gateway'})
    try:
        with urllib.request.urlopen(request, timeout=120) as response, open(part, 'wb') as handle:
            while True:
                chunk = response.read(4 * 1024 * 1024)
                if not chunk:
                    break
                size += len(chunk)
                if size > MAX_ARCHIVE:
                    raise RuntimeProblem('archive is larger than %d bytes' % MAX_ARCHIVE)
                digest.update(chunk)
                handle.write(chunk)
            handle.flush()
            os.fsync(handle.fileno())
        if digest.hexdigest() != sha512:
            raise RuntimeProblem('archive failed its SHA-512 check; nothing was installed')
        os.replace(part, dest)
    except BaseException:
        part.unlink(missing_ok=True)
        raise
    return size


def executable_member(archive):
    """The official archive holds exactly one runnable file; refuse anything else."""
    members = [member for member in archive.getmembers() if member.isfile()]
    runnable = [member for member in members if member.mode & 0o111 and Path(member.name).name == EXECUTABLE]
    if len(members) != 1 or len(runnable) != 1:
        raise RuntimeProblem('archive does not hold exactly one executable named %s' % EXECUTABLE)
    member = runnable[0]
    if not 0 < member.size <= MAX_EXECUTABLE:
        raise RuntimeProblem('executable has an unexpected size')
    return member


def install(pinned_version=None, timeout=900):
    manifest = fetch_manifest()
    if pinned_version and manifest['version'] != pinned_version:
        raise RuntimeProblem('official manifest is %s, pinned version is %s' % (manifest['version'], pinned_version))
    tag = manifest['sha512'][:16]
    directory = RUNTIME / 'versions' / tag
    archive_path = RUNTIME / 'downloads' / (tag + '.tar.gz')
    print('release %s (%s)' % (manifest['version'], manifest['url']), flush=True)
    if not archive_path.exists():
        print('downloading and verifying archive', flush=True)
        download(manifest['url'], manifest['sha512'], archive_path)
    elif digest_file(archive_path, 'sha512') != manifest['sha512']:
        raise RuntimeProblem('cached archive does not match the official SHA-512')
    if directory.exists():
        raise RuntimeProblem('version directory %s already exists; remove it first' % directory)
    directory.mkdir(mode=0o755, parents=True)
    with tarfile.open(archive_path, 'r:gz') as archive:
        member = executable_member(archive)
        source = archive.extractfile(member)
        target = directory / EXECUTABLE
        with source, open(target, 'wb') as handle:
            digest = hashlib.sha256()
            while True:
                chunk = source.read(4 * 1024 * 1024)
                if not chunk:
                    break
                digest.update(chunk)
                handle.write(chunk)
            handle.flush()
            os.fsync(handle.fileno())
        size = target.stat().st_size
        sha256 = digest.hexdigest()
    os.chmod(target, 0o555)
    os.chmod(directory, 0o555)
    record = {'version': manifest['version'], 'url': manifest['url'], 'sha512': manifest['sha512'], 'sha256': sha256,
              'size': size, 'path': str(target), 'installed_at': now()}
    atomic_write(RUNTIME / 'versions' / (tag + '.json'), (json.dumps(record, indent=1, sort_keys=True) + '\n').encode(), mode=0o444)
    atomic_write(ACTIVE, (json.dumps(record, indent=1, sort_keys=True) + '\n').encode(), mode=0o444)
    _update_current_link(directory)
    print('installed %s version %s sha256 %s' % (target, record['version'], sha256[:16]), flush=True)
    return record


def _update_current_link(version_dir):
    link = RUNTIME / 'current'
    rel = os.path.relpath(str(version_dir), str(RUNTIME))
    tmp = RUNTIME / ('.current.%d' % os.getpid())
    try:
        if tmp.is_symlink() or tmp.exists():
            tmp.unlink()
        os.symlink(rel, tmp)
        os.replace(tmp, link)
    except OSError:
        try:
            tmp.unlink()
        except OSError:
            pass
        raise


def ensure_current_link():
    """Ensure `RUNTIME/current` points to the active version directory for stable Docker bind mounts."""
    record = verify()
    version_dir = Path(record['path']).parent
    link = RUNTIME / 'current'
    try:
        if link.is_symlink() and link.resolve() == version_dir.resolve():
            return link
    except OSError:
        pass
    _update_current_link(version_dir)
    return link


def verify(full=False):
    """Check the active runtime. Raises RuntimeProblem unless the binary is exactly what was installed."""
    active_override = os.environ.get('AGW_RUNTIME_ACTIVE')
    bin_override = os.environ.get('AGW_BINARY')
    active_path = Path(active_override) if active_override else ACTIVE
    try:
        record = json.loads(active_path.read_text())
    except (OSError, ValueError):
        raise RuntimeProblem('no runtime is installed')
    path = Path(bin_override) if bin_override else Path(record['path'])
    try:
        info = path.lstat()
    except OSError:
        raise RuntimeProblem('runtime binary is missing')
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
        raise RuntimeProblem('runtime binary is not a regular file')
    if info.st_uid != 0 or info.st_mode & 0o222:
        raise RuntimeProblem('runtime binary must be root-owned and not writable')
    if info.st_size != record['size'] or digest_file(path) != record['sha256']:
        raise RuntimeProblem('runtime binary differs from the verified install')
    if not RELEASE_RE.match(record['url']) or not HEX512_RE.match(record['sha512']):
        raise RuntimeProblem('install record does not describe an official release')
    if full and not active_override:
        archive_path = RUNTIME / 'downloads' / (record['sha512'][:16] + '.tar.gz')
        if not archive_path.exists() or digest_file(archive_path, 'sha512') != record['sha512']:
            raise RuntimeProblem('archive is missing or differs from the official SHA-512')
        with tarfile.open(archive_path, 'r:gz') as archive:
            source = archive.extractfile(executable_member(archive))
            digest = hashlib.sha256()
            while True:
                chunk = source.read(4 * 1024 * 1024)
                if not chunk:
                    break
                digest.update(chunk)
        if digest.hexdigest() != record['sha256']:
            raise RuntimeProblem('installed binary differs from the official archive')
    if bin_override:
        out = dict(record)
        out['path'] = str(path)
        return out
    return record


def binary_path():
    return verify()['path']
