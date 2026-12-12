"""Shared API primitives: errors, replies, SSE formatting, and token helpers."""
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


class Reply:
    """Normalized model turn result returned by a gateway call."""

    def __init__(self, model='', text='', reasoning='', reasoning_summary='', tool_calls=None,
                 stop_reason='end_turn', usage=None, response_id=None, rate_limits=None,
                 incomplete_reason=None, service_tier=None):
        self.model = model
        self.text = text
        self.reasoning = reasoning
        self.reasoning_summary = reasoning_summary
        self.tool_calls = list(tool_calls or [])
        self.stop_reason = stop_reason
        self.usage = dict(usage) if isinstance(usage, dict) else None
        self.response_id = response_id or new_id('resp')
        self.rate_limits = rate_limits
        self.incomplete_reason = incomplete_reason
        self.service_tier = service_tier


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
    if isinstance(usage, dict):
        inp = int(usage.get('input_tokens') or usage.get('prompt') or 0)
        out = int(usage.get('output_tokens') or usage.get('completion') or 0)
        cached = int(usage.get('cached_tokens') or usage.get('cached') or 0)
        reasoning = int(usage.get('reasoning_tokens') or usage.get('reasoning') or 0)
        cache_write = int(usage.get('cache_write_tokens') or 0)
        return {
            'input_tokens': inp,
            'output_tokens': out,
            'cached_tokens': cached,
            'reasoning_tokens': reasoning,
            'cache_write_tokens': cache_write,
            'total_tokens': int(usage.get('total_tokens') or (inp + out)),
        }
    return {
        'input_tokens': int(fallback_in),
        'output_tokens': int(fallback_out),
        'cached_tokens': 0,
        'reasoning_tokens': 0,
        'cache_write_tokens': 0,
        'total_tokens': int(fallback_in) + int(fallback_out),
    }
