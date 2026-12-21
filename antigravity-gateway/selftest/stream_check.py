"""Real streamed answers from the real agent in every protocol, and a caller that hangs up half way.

Usage on the host, as root:   python3 -I -B /opt/antigravity-gateway/selftest/stream_check.py
The API key is read from the gateway's own configuration and never printed. Nine real model calls, one of
which is cut off on purpose."""
import http.client
import json
import socket
import sys
import time
import urllib.error
import urllib.request
from urllib.parse import urlsplit

BASE = 'http://127.0.0.1:8791'
KEY = json.load(open('/etc/antigravity-gateway/gateway.json'))['api_keys'][0]
MODEL = 'gemini-4-neon'
SCHEMA = {'type': 'object', 'properties': {'city': {'type': 'string'}}, 'required': ['city']}
COUNT = 'Count from 1 to 6, one number per line, nothing else.'
WEATHER = "What's the weather in Tokyo right now? Use the tool."
failures = []


def call(path, body, style='bearer', timeout=240):
    """(status, content type, raw bytes, seconds) of one call."""
    head = {'Content-Type': 'application/json', 'Accept': 'text/event-stream'}
    if style == 'x-api-key':
        head.update({'x-api-key': KEY, 'anthropic-version': '2023-06-01'})
    elif style == 'x-goog-api-key':
        head['x-goog-api-key'] = KEY
    else:
        head['Authorization'] = 'Bearer ' + KEY
    request = urllib.request.Request(BASE + path, method='POST', data=json.dumps(body).encode(), headers=head)
    started = time.time()
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, response.headers.get('Content-Type'), response.read(), time.time() - started
    except urllib.error.HTTPError as problem:
        return problem.code, problem.headers.get('Content-Type'), problem.read(), time.time() - started


def sse(raw):
    return [json.loads(line[6:]) for line in raw.decode('utf-8').split('\n') if line.startswith('data: ') and line[6:].strip() != '[DONE]']


def gemini_text(chunks):
    return ''.join(part.get('text', '') for chunk in chunks for candidate in chunk.get('candidates') or []
                   for part in (candidate.get('content') or {}).get('parts') or [])


def check(label, condition, detail=''):
    print('%-4s %s%s' % ('ok' if condition else 'FAIL', label, '' if condition else '   <- ' + str(detail)[:420].replace('\n', ' ')), flush=True)
    if not condition:
        failures.append(label)


def complete(text):
    return all(str(number) in text for number in range(1, 7))


def main():
    # ---- Gemini, as server-sent events and as a streamed JSON array
    body = {'contents': [{'role': 'user', 'parts': [{'text': COUNT}]}], 'generationConfig': {'thinkingConfig': {'thinkingLevel': 'LOW'}}}
    status, kind, raw, seconds = call('/v1beta/models/%s:streamGenerateContent?alt=sse' % MODEL, body, 'x-goog-api-key')
    chunks = sse(raw) if status == 200 else []
    text = gemini_text(chunks)
    check('gemini stream (sse): a complete count (%.1fs)' % seconds, status == 200 and 'text/event-stream' in str(kind) and complete(text), (status, kind, raw[:300]))
    # With the tool-less gateway agent a cold start costs about 800 tokens (measured 2026-12-16: 814).
    check('gemini stream (sse): ends with a reason and usage', bool(chunks) and chunks[-1].get('candidates', [{}])[-1].get('finishReason') == 'STOP'
          and (chunks[-1].get('usageMetadata') or {}).get('promptTokenCount', 0) > 500, chunks[-1] if chunks else None)
    status, kind, raw, seconds = call('/v1beta/models/%s:streamGenerateContent' % MODEL, body, 'x-goog-api-key')
    try:
        array = json.loads(raw) if status == 200 else []
    except ValueError:
        array = []
    check('gemini stream (json array): a complete count (%.1fs)' % seconds, status == 200 and isinstance(array, list) and len(array) >= 2 and complete(gemini_text(array)),
          (status, kind, raw[:300]))
    check('gemini stream (json array): the last element carries the reason', bool(array) and array[-1].get('candidates', [{}])[-1].get('finishReason') == 'STOP', array[-1] if array else None)

    body = {'contents': [{'role': 'user', 'parts': [{'text': WEATHER}]}],
            'tools': [{'functionDeclarations': [{'name': 'get_weather', 'description': 'Get the current weather of a city.', 'parameters': SCHEMA}]}]}
    status, kind, raw, seconds = call('/v1beta/models/%s:streamGenerateContent?alt=sse' % MODEL, body, 'x-goog-api-key')
    calls = [part.get('functionCall') for chunk in sse(raw) if status == 200 for candidate in chunk.get('candidates') or []
             for part in (candidate.get('content') or {}).get('parts') or [] if part.get('functionCall')]
    check('gemini stream: a functionCall arrives whole (%.1fs)' % seconds, status == 200 and len(calls) == 1 and calls[0].get('name') == 'get_weather'
          and 'tokyo' in str((calls[0].get('args') or {}).get('city', '')).lower(), (status, calls, raw[:300]))

    # ---- OpenAI Responses
    status, kind, raw, seconds = call('/v1/responses', {'model': MODEL, 'input': COUNT, 'stream': True, 'reasoning': {'effort': 'low'}})
    events = sse(raw) if status == 200 else []
    text = ''.join(event.get('delta', '') for event in events if event.get('type') == 'response.output_text.delta')
    kinds = [event.get('type') for event in events]
    check('responses stream: a complete count ending in response.completed (%.1fs)' % seconds,
          status == 200 and complete(text) and kinds and kinds[-1] == 'response.completed', (status, kinds[:12], text[:120]))

    # ---- Anthropic Messages
    status, kind, raw, seconds = call('/v1/messages', {'model': MODEL, 'max_tokens': 1024, 'stream': True, 'messages': [{'role': 'user', 'content': COUNT}]}, 'x-api-key')
    events = sse(raw) if status == 200 else []
    kinds = [event.get('type') for event in events]
    text = ''.join(event.get('delta', {}).get('text', '') for event in events if event.get('type') == 'content_block_delta')
    check('anthropic stream: starts, streams and ends with message_stop (%.1fs)' % seconds,
          status == 200 and kinds[:1] == ['message_start'] and kinds[-1:] == ['message_stop'] and 'content_block_delta' in kinds and complete(text), (status, kinds[:12], text[:120]))

    # ---- OpenAI chat: a tool call arrives in pieces
    function = {'type': 'function', 'function': {'name': 'get_weather', 'description': 'Get the current weather of a city.', 'parameters': SCHEMA}}
    status, kind, raw, seconds = call('/v1/chat/completions', {'model': MODEL, 'stream': True, 'messages': [{'role': 'user', 'content': WEATHER}], 'tools': [function]})
    assembled = {}
    for event in sse(raw) if status == 200 else []:
        for choice in event.get('choices') or []:
            for piece in (choice.get('delta') or {}).get('tool_calls') or []:
                whole = assembled.setdefault(piece.get('index', 0), {'name': '', 'arguments': ''})
                whole['name'] += (piece.get('function') or {}).get('name') or ''
                whole['arguments'] += (piece.get('function') or {}).get('arguments') or ''
    parsed = [json.loads(whole['arguments']) if whole['arguments'] else {} for whole in assembled.values()]
    check('openai chat stream: tool call pieces add up to one call (%.1fs)' % seconds, status == 200 and len(assembled) == 1
          and next(iter(assembled.values()))['name'] == 'get_weather' and 'tokyo' in str(parsed[0].get('city', '')).lower(), (status, assembled))

    hangup('text')
    return verdict('STREAM CHECKS')


def admin_status():
    request = urllib.request.Request(BASE + '/admin/status', headers={'Authorization': 'Bearer ' + KEY})
    with urllib.request.urlopen(request, timeout=30) as reply:
        return json.loads(reply.read())


def hangup(mode='text'):
    """A caller that hangs up: after the first real text (`text`), or as soon as the answer began (`early`).
    The environment must not stay busy and must answer the next caller."""
    head = {'Authorization': 'Bearer ' + KEY, 'Content-Type': 'application/json', 'Accept': 'text/event-stream'}
    failures_before = [env.get('failed') for env in admin_status()['environments']]
    connection = http.client.HTTPConnection(urlsplit(BASE).hostname, urlsplit(BASE).port, timeout=120)
    sent = time.time()
    connection.request('POST', '/v1/chat/completions', body=json.dumps({
        'model': MODEL, 'stream': True, 'messages': [{'role': 'user', 'content': 'Write the numbers 1 to 80, one per line, nothing else.'}]}).encode(), headers=head)
    response = connection.getresponse()
    arrived, left = None, time.time()
    if mode == 'text':
        # The first chunk only names the role; wait for one that carries words.
        while True:
            line = response.readline()
            if not line:
                break
            if not line.startswith(b'data: ') or line[6:].strip() == b'[DONE]':
                continue
            try:
                event = json.loads(line[6:])
            except ValueError:
                continue
            if any((choice.get('delta') or {}).get('content') for choice in event.get('choices') or []):
                arrived, left = time.time(), time.time()
                break
    # The server said it will close, so the connection object handed its socket to the response.
    response.close()
    connection.close()
    check('hang-up (%s): %s' % (mode, 'the first text had arrived, %.1fs into the answer' % (arrived - sent) if arrived else 'the caller left at once'),
          arrived is not None or mode == 'early')
    settled = None
    while time.time() - left < 60:
        state = admin_status()
        if all(env.get('in_flight') == 0 for env in state['environments']):
            settled = time.time() - left
            break
        time.sleep(1)
    check('hang-up (%s): the environment is idle again (%.1fs after the caller left)' % (mode, settled if settled is not None else -1),
          settled is not None, [(env['name'], env['in_flight']) for env in state['environments']])
    check('hang-up (%s): the abandoned request is not counted against the environment' % mode,
          [env.get('failed') for env in state['environments']] == failures_before
          and all(env.get('state') == 'idle' for env in state['environments']),
          ([(env['name'], env['state'], env['failed']) for env in state['environments']], failures_before))
    status, kind, raw, seconds = call('/v1/chat/completions', {'model': MODEL, 'messages': [{'role': 'user', 'content': 'Reply with the single word PINEAPPLE.'}]})
    check('hang-up (%s): the next request is answered normally (%.1fs)' % (mode, seconds),
          status == 200 and 'pineapple' in raw.decode('utf-8', 'replace').lower(), (status, raw[:300]))
    print('gateway since it started: %s served, %s failed' % (state.get('requests_served'), state.get('requests_failed')))


def verdict(title):
    print('\n%s' % (title + ' PASSED' if not failures else title + ' FAILED: %s' % failures))
    return 0 if not failures else 1


if __name__ == '__main__':
    if len(sys.argv) > 1 and sys.argv[1] == 'hangup':
        hangup(sys.argv[2] if len(sys.argv) > 2 else 'text')
        raise SystemExit(verdict('HANG-UP CHECKS'))
    raise SystemExit(main())
