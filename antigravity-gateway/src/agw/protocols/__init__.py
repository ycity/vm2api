"""Inbound model APIs. Each module turns one wire format into the canonical request and back.

The canonical request is what the emulation layer renders:
    model          the model id the caller asked for
    system_messages, messages    lists of {role, name?, tool_calls?, content: [text | image parts]}
    tools          [{name, description, parameters}]
    tool_choice    'auto' | 'none' | 'required' | {'name': …}
    effort         'low' | 'medium' | 'high' | None
    sticky         a string identifying the conversation, for keeping it on one environment
"""
import re

from ..api import ApiError
from . import anthropic, gemini, openai_chat, openai_responses

ROUTES = [
    ('POST', '/v1/chat/completions', openai_chat),
    ('POST', '/v1/responses', openai_responses),
    ('POST', '/v1/messages/count_tokens', anthropic, 'count'),
    ('POST', '/v1/messages', anthropic),
    ('GET', '/v1beta/models', gemini, 'models'),
]
GEMINI = re.compile(r'^/v1beta/models/([^/:]+):(generateContent|streamGenerateContent|countTokens)$')


def image_part(source):
    """A canonical image part from a base64 payload; the gateway cannot fetch anything."""
    if isinstance(source, dict) and source.get('type') == 'base64':
        return {'type': 'image', 'data': source.get('data') or '', 'mime': source.get('media_type') or 'image/png'}
    raise ApiError(400, 'only base64 image payloads are supported; this gateway fetches no URLs', param='image')


def data_url(url):
    if isinstance(url, str) and url.startswith('data:') and ';base64,' in url:
        header, data = url[5:].split(';base64,', 1)
        return {'type': 'image', 'data': data, 'mime': header.split(';')[0] or 'image/png'}
    raise ApiError(400, 'only base64 data URLs are supported for images; this gateway fetches no URLs', param='image_url')
