"""Shared API primitives: errors, SSE formatting, IDs, and token accounting helpers."""
import json
import secrets
import time


class ApiError(Exception):
    def __init__(self, status, message, kind='api_error', param=None, headers=None):
        super().__init__(message)
        self.status = int(status)
        self.message = str(message)
        self.kind = str(kind)
        self.param = param
        self.headers = dict(headers or {})


def new_id(prefix='id'):
    return '%s_%s' % (prefix, secrets.token_hex(12))


def now():
    return int(time.time())


def sse(event, payload):
    data = payload if isinstance(payload, str) else json.dumps(payload, ensure_ascii=False, separators=(',', ':'))
    if event:
        return ('event: %s\ndata: %s\n\n' % (event, data)).encode('utf-8')
    return ('data: %s\n\n' % data).encode('utf-8')


def estimate_tokens(text):
    if not text:
        return 0
    return max(1, (len(str(text).encode('utf-8', 'ignore')) + 3) // 4)


def token_counts(usage, fallback_in=0, fallback_out=0):
    """Normalize Anthropic/Claude usage dict into consistent counts.

    Anthropic's `input_tokens` excludes `cache_read_input_tokens` and
    `cache_creation_input_tokens`, whereas OpenAI's `input_tokens` / `prompt_tokens`
    includes cached tokens. This helper returns both views explicitly."""
    if isinstance(usage, dict):
        raw_in = int(usage.get('input_tokens') or 0)
        cache_read = int(usage.get('cache_read_input_tokens') or usage.get('cached_tokens') or 0)
        cache_create = int(usage.get('cache_creation_input_tokens') or usage.get('cache_write_tokens') or 0)
        out = int(usage.get('output_tokens') or 0)
        reasoning = int(usage.get('reasoning_tokens') or 0)
        total_in = raw_in + cache_read + cache_create
        return {
            'uncached_input_tokens': raw_in,
            'cache_read_input_tokens': cache_read,
            'cache_creation_input_tokens': cache_create,
            'input_tokens': total_in,
            'output_tokens': out,
            'reasoning_tokens': reasoning,
            'total_tokens': total_in + out,
        }
    fi = int(fallback_in)
    fo = int(fallback_out)
    return {
        'uncached_input_tokens': fi,
        'cache_read_input_tokens': 0,
        'cache_creation_input_tokens': 0,
        'input_tokens': fi,
        'output_tokens': fo,
        'reasoning_tokens': 0,
        'total_tokens': fi + fo,
    }
