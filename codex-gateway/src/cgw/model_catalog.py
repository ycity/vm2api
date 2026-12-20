"""Direct tool calling for client tools, via a gateway-managed model catalog.

The model catalog the ChatGPT backend serves to the account switches on parts of the official
CLI's own tool surface. `tool_mode` (`code_mode_only` at the time of writing) outranks the
`features.code_mode*` flags: the CLI registers its code-mode `exec` handler ahead of any client
tool and exposes client tools only as nested JavaScript functions of that `exec`. A model's `exec`
call is then evaluated inside the sandbox instead of being forwarded to the client, which for a
real Codex CLI client can never work: the nested tools its `exec` advertises (`exec_command`,
`apply_patch`, `write_stdin`, ...) exist only on the client machine. `multi_agent_version`,
`apply_patch_tool_type` and `experimental_supported_tools` likewise add built-in collaboration,
file-edit, clock and user-messaging tools.

The CLI accepts a static catalog file (`model_catalog_json`) that replaces the backend catalog
altogether. The gateway derives that file from the account catalog the official CLI itself caches
in `$CODEX_HOME/models_cache.json`, with those fields removed, so tool mode falls back to the
feature flags (off) and only client-supplied tools exist. Workers get the file with `-c` on their
command line, which leaves `$CODEX_HOME/config.toml` untouched and lets a short-lived app-server
started without it refresh the cache."""
import calendar
import json
import re
from pathlib import Path

from .common import atomic_write

CATALOG_FILE = 'gateway-model-catalog.json'
CACHE_FILE = 'models_cache.json'
# The freshness window the official CLI applies to its own catalog cache.
CACHE_TTL_SECONDS = 300
# Lower bound between two refresh attempts in one daemon lifetime, e.g. while the backend is down.
RETRY_SECONDS = 60

REMOVED_FIELDS = ('tool_mode', 'multi_agent_version', 'apply_patch_tool_type')
EMPTIED_FIELDS = ('experimental_supported_tools',)
_FETCHED_RE = re.compile(r'^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.\d+)?Z$')


def catalog_path(codex_dir):
    return Path(codex_dir) / CATALOG_FILE


def cache_path(codex_dir):
    return Path(codex_dir) / CACHE_FILE


def override_args(codex_dir):
    """`-c` arguments that make an app-server use the gateway catalog instead of the backend's."""
    return ['-c', 'model_catalog_json=%s' % json.dumps(str(catalog_path(codex_dir)))]


def tool_surface_left(catalog):
    """`(slug, field)` pairs of a catalog document that still enable the official CLI's tools."""
    left = []
    for model in (catalog.get('models') if isinstance(catalog, dict) else None) or []:
        if not isinstance(model, dict):
            continue
        left += [(model.get('slug'), field) for field in REMOVED_FIELDS if field in model]
        left += [(model.get('slug'), field) for field in EMPTIED_FIELDS if model.get(field)]
    return left


def derive(cached):
    """The cached backend catalog without the fields that enable the official CLI's own tools;
    None when the cache carries no model."""
    models = []
    for model in (cached.get('models') if isinstance(cached, dict) else None) or []:
        if not isinstance(model, dict) or not model.get('slug'):
            continue
        model = {key: value for key, value in model.items() if key not in REMOVED_FIELDS}
        for field in EMPTIED_FIELDS:
            model[field] = []
        models.append(model)
    return {'models': models} if models else None


def read_cache(codex_dir):
    """The account catalog as the official CLI cached it, or None when it is missing or unreadable."""
    try:
        cached = json.loads(cache_path(codex_dir).read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return None
    return cached if isinstance(cached, dict) else None


def fetched_at(cached):
    """Unix seconds of the cache's `fetched_at`, or None when it is missing or unreadable."""
    match = _FETCHED_RE.match(str(cached.get('fetched_at') or '')) if isinstance(cached, dict) else None
    return calendar.timegm(tuple(int(part) for part in match.groups())) if match else None


def sync(codex_dir):
    """Bring the gateway catalog in line with the cache.

    Returns the state to report: `models` is how many the file serves, `source` is `refreshed`
    (file rewritten), `current` (file already matched), `kept` (cache unusable, previous file
    kept) or `missing` (nothing served), and `fetched_at` is the cache's fetch time, if known."""
    cached = read_cache(codex_dir)
    path = catalog_path(codex_dir)
    try:
        existing = path.read_text(encoding='utf-8')
    except OSError:
        existing = None
    derived = derive(cached)
    if derived is None:
        try:
            kept = json.loads(existing) if existing is not None else None
        except ValueError:
            kept = None
        count = len(kept.get('models') or []) if isinstance(kept, dict) else 0
        return {'models': count, 'source': 'kept' if count else 'missing', 'fetched_at': None}
    text = json.dumps(derived, ensure_ascii=False)
    if text != existing:
        atomic_write(path, text, mode=0o644)
        source = 'refreshed'
    else:
        source = 'current'
    return {'models': len(derived['models']), 'source': source, 'fetched_at': fetched_at(cached)}
