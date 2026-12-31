"""End-to-end tests of the gateway against two fake environments.

Host only (needs Unix sockets), needing neither root nor a deployment:
    python3 -I -B test_gateway.py            (or: AGW_SRC=<directory holding run.py> python3 -I -B test_gateway.py)
Starts two fake environment daemons and a real gateway process on a free loopback port, then drives
the four inbound protocols over HTTP. Everything stays in a temporary directory."""
import http.client
import hashlib
import json
import os
import pathlib
import shutil
import socket
import subprocess
import sys
import tempfile
import time

HERE = pathlib.Path(__file__).resolve().parent
SRC = os.environ.get('AGW_SRC') or str(HERE.parent / 'src')
sys.path.insert(0, SRC)
from agw import gateway as agw_gateway  # noqa: E402  - only for the wait it gives the agent

NATIVE_WAIT = agw_gateway.NATIVE_WAIT
failures = []


def check(label, condition, detail=''):
    print('%-4s %s %s' % ('ok' if condition else 'FAIL', label, '' if condition else str(detail)[:300]), flush=True)
    if not condition:
        failures.append(label)


def free_port():
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        return probe.getsockname()[1]


def call(port, method, path, body=None, key='test-key', headers=None, timeout=120):
    connection = http.client.HTTPConnection('127.0.0.1', port, timeout=timeout)
    head = {'Content-Type': 'application/json'}
    if key:
        head['Authorization'] = 'Bearer ' + key
    head.update(headers or {})
    connection.request(method, path, body=json.dumps(body).encode() if body is not None else None, headers=head)
    response = connection.getresponse()
    raw = response.read()
    connection.close()
    return response.status, raw


def frames(raw):
    """Every JSON payload of a server-sent-event stream, in order."""
    out = []
    for block in raw.decode().split('\n\n'):
        for line in block.splitlines():
            if line.startswith('data: ') and line[6:] != '[DONE]':
                out.append(json.loads(line[6:]))
    return out


def chat(messages, **extra):
    return dict({'model': 'fake-pro', 'messages': messages}, **extra)


def main():
    root = pathlib.Path(tempfile.mkdtemp(prefix='agw-gwtest-'))
    names = ['alpha', 'beta']
    replies = {name: root / (name + '.txt') for name in names}
    records = {name: root / (name + '.log') for name in names}
    for name in names:
        replies[name].write_text('Hello from %s.' % name)
    daemons, logs = {}, []

    def spawn(name):
        log = open(root / (name + '.out'), 'w')
        logs.append(log)
        daemons[name] = subprocess.Popen(
            [sys.executable, '-I', '-B', str(HERE / 'fake_envd.py'), str(root / (name + '.sock')), str(replies[name]), str(records[name])],
            env=dict(os.environ, AGW_SRC=SRC), stdout=log, stderr=subprocess.STDOUT, cwd=str(root))

    def stop_env(name):
        daemons[name].terminate()
        daemons[name].wait(10)

    def restart_env(name):
        """What systemd does: the daemon comes back on the same socket; a request follows once it listens."""
        stop_env(name)
        spawn(name)
        deadline = time.time() + 20
        while time.time() < deadline:
            try:
                with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
                    probe.connect(str(root / (name + '.sock')))
                return
            except OSError:
                time.sleep(0.1)
        raise RuntimeError('the fake daemon %s did not come back' % name)

    for name in names:
        spawn(name)
    port = free_port()
    config = {'listen': '127.0.0.1:%d' % port, 'api_keys': ['test-key'], 'strategy': 'sticky', 'queue_seconds': 4,
              'request_seconds': 30, 'cooldown_seconds': 2, 'offline_seconds': 2, 'failure_limit': 2, 'sticky_wait': 1,
              'probe_seconds': 2, 'vm2api': False,     # the host adapter has its own tests and the host's socket directory
              'environments': {name: {'socket': str(root / (name + '.sock')), 'max_workers': 2} for name in names}}
    config_path = root / 'gateway.json'
    registry_path = root / 'envs.json'                 # empty: real environments on the host must not leak into the test
    registry_path.write_text('{"envs": {}}')

    def configure(**changes):
        config.update(changes)
        config_path.write_text(json.dumps(config))
        future = time.time() + 5
        os.utime(config_path, (future, future))     # force a different stamp on coarse filesystems

    configure()
    gateway_log = open(root / 'gateway.out', 'w')
    logs.append(gateway_log)
    gateway = subprocess.Popen([sys.executable, '-I', '-B', os.path.join(SRC, 'run.py'), 'gateway'],
                               env=dict(os.environ, AGW_GATEWAY_CONFIG=str(config_path), AGW_ENVS_REGISTRY=str(registry_path)),
                               stdout=gateway_log, stderr=subprocess.STDOUT, cwd=str(root))
    try:
        run_tests(port, names, replies, records, configure, config, root, gateway, stop_env, restart_env)
    finally:
        processes = [*daemons.values(), gateway]
        for process in processes:
            process.terminate()
        for process in processes:
            try:
                process.wait(10)
            except subprocess.TimeoutExpired:
                process.kill()
        for log in logs:
            log.close()
    if failures:
        print('\nFAILED: %s (files under %s)' % (failures, root))
        sys.exit(1)
    shutil.rmtree(root, ignore_errors=True)      # the files are kept only when something failed, to look at
    print('\nALL PASSED')
    sys.exit(0)


def run_tests(port, names, replies, records, configure, config, root, gateway, stop_env, restart_env):
    def hits(name):
        path = records[name]
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    def all_hits():
        # Records of every environment, oldest first.
        return sorted([hit for name in names for hit in hits(name)], key=lambda hit: hit.get('at', 0))

    def cancels():
        return len([hit for hit in all_hits() if hit.get('op') == 'cancel'])

    def admin():
        return json.loads(call(port, 'GET', '/admin/status')[1])

    def said(text):
        for name in names:
            replies[name].write_text(text)

    def enabled(**flags):
        configure(environments={name: {'socket': str(root / (name + '.sock')), 'max_workers': 2, 'enabled': flags.get(name, True)}
                                for name in names})

    started = time.time()
    while True:
        try:
            if call(port, 'GET', '/healthz', key=None, timeout=5)[0] == 200:
                break
        except OSError:
            pass
        if gateway.poll() is not None or time.time() - started > 30:
            check('gateway starts', False, (root / 'gateway.out').read_text()[-800:])
            return
        time.sleep(0.2)
    check('gateway starts and answers /healthz without a key', True)
    time.sleep(1.5)                                   # let the first refresh pick both environments up

    # ---- authentication and basics
    check('chat: no key is refused', call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'hi'}]), key=None)[0] == 401)
    check('chat: wrong key is refused', call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'hi'}]), key='nope')[0] == 401)
    status, raw = call(port, 'POST', '/v1/chat/completions',
                       chat([{'role': 'system', 'content': 'Be terse.'}, {'role': 'user', 'content': 'Greet me, basics test.'}]))
    body = json.loads(raw)
    message = body['choices'][0]['message']
    check('chat: plain answer', status == 200 and (message['content'] or '').startswith('Hello from'), raw[:300])
    check('chat: finish reason and measured usage',
          body['choices'][0]['finish_reason'] == 'stop' and body['usage']['prompt_tokens'] == 120 and body['usage']['completion_tokens'] == 34, body.get('usage'))
    last = all_hits()[-1]
    prompt = last['blocks'][0]['text']
    appendix_text = last.get('system_append') or ''
    check('prompt: carries system_context, user, and no-tools choice in prompt while rules stay in system_append',
          'Be terse.' in prompt and 'Be terse.' not in appendix_text
          and 'Greet me, basics test.' in prompt and '<tool_choice>none</tool_choice>' in prompt,
          (appendix_text[:120], prompt[:200]))
    check('prompt: rules and disable_built_in_tools sent at session creation',
          last['appendix'] is True and last.get('disable_built_in_tools') is True, last)
    # The count the agent states with the result of the turn is preferred to what its context notices suggest.
    # ACP reports uncached inputTokens separately from cachedReadTokens (321 + 7 = 328 total prompt);
    # OpenAI and Gemini include cached tokens in prompt/input counts, while Anthropic keeps them separate.
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'COUNTED please'}]))
    counted = json.loads(raw).get('usage') or {}
    check('chat: the usage stated with the result of the turn', status == 200 and
          (counted.get('prompt_tokens'), counted.get('completion_tokens'), counted.get('total_tokens')) == (328, 12, 340), counted)
    check('chat: with its details', (counted.get('prompt_tokens_details') or {}).get('cached_tokens') == 7
          and (counted.get('completion_tokens_details') or {}).get('reasoning_tokens') == 5, counted)
    status, raw = call(port, 'POST', '/v1/chat/completions',
                       chat([{'role': 'user', 'content': 'COUNTED stream'}], stream=True, stream_options={'include_usage': True}))
    check('chat stream: the usage frame carries it too', status == 200
          and any((event.get('usage') or {}).get('prompt_tokens') == 328 for event in frames(raw)), raw[-240:])
    status, raw = call(port, 'POST', '/v1/messages',
                       {'model': 'fake-pro', 'max_tokens': 64, 'messages': [{'role': 'user', 'content': 'COUNTED anthropic'}]})
    acount = json.loads(raw).get('usage') or {}
    check('anthropic: keeps uncached input_tokens separate from cache_read_input_tokens', status == 200
          and (acount.get('input_tokens'), acount.get('cache_read_input_tokens'), acount.get('output_tokens')) == (321, 7, 12), acount)
    status, raw = call(port, 'POST', '/v1/responses', {'model': 'fake-pro', 'input': 'COUNTED responses'})
    rcount = json.loads(raw).get('usage') or {}
    check('responses: input_tokens includes cached_tokens', status == 200
          and (rcount.get('input_tokens'), (rcount.get('input_tokens_details') or {}).get('cached_tokens'),
               rcount.get('output_tokens'), rcount.get('total_tokens')) == (328, 7, 12, 340), rcount)
    status, raw = call(port, 'POST', '/v1beta/models/fake-pro:generateContent',
                       {'contents': [{'role': 'user', 'parts': [{'text': 'COUNTED gemini'}]}]})
    gcount = json.loads(raw).get('usageMetadata') or {}
    check('gemini: promptTokenCount includes cached and candidatesTokenCount excludes thoughts', status == 200
          and (gcount.get('promptTokenCount'), gcount.get('cachedContentTokenCount'),
               gcount.get('candidatesTokenCount'), gcount.get('thoughtsTokenCount'), gcount.get('totalTokenCount'))
          == (328, 7, 7, 5, 340), gcount)
    status, raw = call(port, 'POST', '/v1/chat/completions',
                       chat([{'role': 'user', 'content': 'streaming please'}], stream=True, stream_options={'include_usage': True}))
    events = frames(raw)
    text = ''.join(event['choices'][0]['delta'].get('content', '') for event in events if event.get('choices'))
    finishes = [event['choices'][0]['finish_reason'] for event in events if event.get('choices')]
    check('chat stream: text arrives in deltas and ends with [DONE]',
          status == 200 and raw.endswith(b'data: [DONE]\n\n') and text.startswith('Hello from') and finishes[-1] == 'stop', raw[:200])
    check('chat stream: usage frame when asked for', any(event.get('usage', {}).get('total_tokens') == 154 for event in events), events[-2:])

    # ---- notices and compaction updates: taken as the client said it would, and no part of the answer
    said('NOTICE\nHello from alpha.')
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'notice test'}]))
    body = json.loads(raw) if status == 200 else {}
    check('notices: a session notice and compaction updates before the answer are not part of it',
          status == 200 and body['choices'][0]['message']['content'] == 'Hello from alpha.'
          and body['choices'][0]['finish_reason'] == 'stop' and 'Context low' not in raw.decode(), raw[:300])
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'notice test'}], stream=True))
    events = frames(raw)
    check('notices: nor of the stream',
          status == 200 and ''.join((event['choices'][0]['delta'].get('content') or '') for event in events if event.get('choices'))
          == 'Hello from alpha.' and 'Context low' not in raw.decode(), raw[:300])

    # ---- thinking stream passthrough across all four wire protocols (and immune to <tool_calls> inside thoughts)
    said('THOUGHT Planning <tool_calls>[{"name":"fake","arguments":{}}]</tool_calls> carefully.\nFinal answer.')
    status, raw = call(port, 'POST', '/v1beta/models/fake-pro:streamGenerateContent?alt=sse',
                       {'contents': [{'role': 'user', 'parts': [{'text': 'think stream'}]}]})
    gframes = frames(raw)
    gparts = [p for f in gframes for p in (f.get('candidates') or [{}])[0].get('content', {}).get('parts', [])]
    gthought = ''.join(p['text'] for p in gparts if p.get('thought') is True)
    gtext = ''.join(p['text'] for p in gparts if 'text' in p and not p.get('thought'))
    gcalls = [p for p in gparts if 'functionCall' in p]
    check('thought gemini sse: streams thought:true parts separately and ignores <tool_calls> in thought',
          status == 200 and 'Planning ' in gthought and '<tool_calls>' in gthought
          and gtext == 'Final answer.' and not gcalls, (gthought, gtext, gcalls))
    status, raw = call(port, 'POST', '/v1beta/models/fake-pro:generateContent',
                       {'contents': [{'role': 'user', 'parts': [{'text': 'think off'}]}],
                        'generationConfig': {'thinkingConfig': {'includeThoughts': False}}})
    gbody = json.loads(raw)
    check('thought gemini: includeThoughts=false suppresses thought parts',
          status == 200 and all(not p.get('thought') for p in gbody['candidates'][0]['content']['parts']), gbody)
    status, raw = call(port, 'POST', '/v1/responses', {'model': 'fake-pro', 'input': 'think responses', 'stream': True})
    revents = frames(raw)
    rkinds = [e['type'] for e in revents]
    rthought = ''.join(e['delta'] for e in revents if e['type'] == 'response.reasoning_summary_text.delta')
    rtext = ''.join(e['delta'] for e in revents if e['type'] == 'response.output_text.delta')
    check('thought responses sse: emits reasoning summary deltas before output_text',
          status == 200 and 'Planning ' in rthought and rtext == 'Final answer.'
          and rkinds.index('response.reasoning_summary_text.delta') < rkinds.index('response.output_text.delta')
          and 'response.reasoning_summary_text.done' in rkinds, (rkinds, rthought, rtext))
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'think chat'}], stream=True))
    cevents = frames(raw)
    cthought = ''.join(e['choices'][0]['delta'].get('reasoning_content') or '' for e in cevents if e.get('choices'))
    ctext = ''.join(e['choices'][0]['delta'].get('content') or '' for e in cevents if e.get('choices'))
    check('thought chat sse: emits reasoning_content deltas separately from content',
          status == 200 and 'Planning ' in cthought and ctext == 'Final answer.', (cthought, ctext))
    status, raw = call(port, 'POST', '/v1/messages', {'model': 'fake-pro', 'max_tokens': 64, 'stream': True,
                                                      'messages': [{'role': 'user', 'content': 'think anthropic'}]})
    aevents = frames(raw)
    athought = ''.join(e['delta'].get('thinking') or '' for e in aevents if e.get('delta', {}).get('type') == 'thinking_delta')
    atext = ''.join(e['delta'].get('text') or '' for e in aevents if e.get('delta', {}).get('type') == 'text_delta')
    check('thought anthropic sse: emits thinking_delta before text_delta',
          status == 200 and 'Planning ' in athought and atext == 'Final answer.', (athought, atext))
    for name in names:
        replies[name].write_text('Hello from %s.' % name)

    # ---- tool calls
    said('<tool_calls>[{"name": "get_weather", "arguments": {"city": "Paris"}}]</tool_calls>')
    tools = [{'type': 'function', 'function': {'name': 'get_weather', 'description': 'Weather by city',
                                                'parameters': {'type': 'object', 'properties': {'city': {'type': 'string'}}}}}]
    status, raw = call(port, 'POST', '/v1/chat/completions',
                       chat([{'role': 'user', 'content': 'Weather in Paris?'}], tools=tools))
    body = json.loads(raw)
    calls = body['choices'][0]['message'].get('tool_calls') or []
    check('chat tool call: name, arguments, finish reason',
          status == 200 and body['choices'][0]['message']['content'] is None and calls and calls[0]['function']['name'] == 'get_weather'
          and json.loads(calls[0]['function']['arguments']) == {'city': 'Paris'} and body['choices'][0]['finish_reason'] == 'tool_calls', raw[:300])
    turn1_hit = all_hits()[-1]
    check('prompt: tools listed in system_append and tool choice auto in prompt',
          '"get_weather"' in (turn1_hit.get('system_append') or '') and '<tool_choice>auto</tool_choice>' in turn1_hit['blocks'][0]['text'])
    said('It is 18 degrees.')
    history = [{'role': 'user', 'content': 'Weather in Paris?'},
               {'role': 'assistant', 'content': None, 'tool_calls': [{'id': 'call_abc', 'type': 'function', 'function': {'name': 'get_weather', 'arguments': '{"city": "Paris"}'}}]},
               {'role': 'tool', 'tool_call_id': 'call_abc', 'name': 'get_weather', 'content': '{"temp": 18}'}]
    status, raw = call(port, 'POST', '/v1/chat/completions', chat(history, tools=tools))
    turn2_hit = all_hits()[-1]
    check('chat tool round trip: the tool result reaches the next prompt',
          status == 200 and 'role="tool"' in turn2_hit['blocks'][0]['text'] and '{"temp": 18}' in turn2_hit['blocks'][0]['text']
          and 'get_weather' in turn2_hit['blocks'][0]['text'], turn2_hit['blocks'][0]['text'][-300:])
    check('chat tool round trip: reuses the open ACP session and sends only the delta',
          turn2_hit.get('reused') is True and turn2_hit.get('session_id') == turn1_hit.get('session_id')
          and 'Weather in Paris?' not in turn2_hit['blocks'][0]['text'], turn2_hit)
    said('<tool_calls>[{"name": "get_weather", "arguments": {"city": "Rome"}}]</tool_calls>')
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'Rome?'}], tools=tools, stream=True))
    events = frames(raw)
    streamed = [call['function']['name'] for event in events if event.get('choices') for call in event['choices'][0]['delta'].get('tool_calls', [])]
    check('chat stream: tool call arrives as deltas with a tool_calls finish',
          status == 200 and streamed == ['get_weather'] and [event['choices'][0]['finish_reason'] for event in events if event.get('choices')][-1] == 'tool_calls', raw[:300])
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'Rome?'}], tools=tools, tool_choice='none'))
    check('chat: tool_choice none is passed to the prompt', '<tool_choice>none</tool_choice>' in all_hits()[-1]['blocks'][0]['text'])
    for name in names:
        replies[name].write_text('Hello from %s.' % name)

    # ---- images
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': [
        {'type': 'text', 'text': 'What is in this picture?'},
        {'type': 'image_url', 'image_url': {'url': 'data:image/png;base64,iVBORw0KGgo='}}]}]))
    blocks = all_hits()[-1]['blocks']
    check('image: base64 data URL becomes an image block after the text',
          status == 200 and len(blocks) == 2 and blocks[1]['type'] == 'image' and blocks[1]['data'] == 12 and '[image attached]' in blocks[0]['text'], blocks[0]['text'][-120:])
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': [
        {'type': 'image_url', 'image_url': {'url': 'https://example.com/x.png'}}]}]))
    check('image: a URL is refused (the gateway fetches nothing)', status == 400 and 'fetches no URLs' in raw.decode(), raw[:200])

    # ---- OpenAI Responses
    status, raw = call(port, 'POST', '/v1/responses', {'model': 'fake-pro', 'input': 'Greet me, responses test.', 'instructions': 'Be terse.'})
    body = json.loads(raw)
    check('responses: text answer',
          status == 200 and body['object'] == 'response' and body['status'] == 'completed'
          and body['output'][0]['content'][0]['text'].startswith('Hello from') and body['usage']['total_tokens'] == 154, raw[:300])
    said('<tool_calls>[{"name": "get_weather", "arguments": {"city": "Oslo"}}]</tool_calls>')
    status, raw = call(port, 'POST', '/v1/responses', {'model': 'fake-pro', 'input': 'Oslo?', 'tools': [
        {'type': 'function', 'name': 'get_weather', 'description': 'Weather', 'parameters': {'type': 'object'}}, ]})
    body = json.loads(raw)
    call_item = [item for item in body['output'] if item['type'] == 'function_call']
    check('responses: tool call item',
          call_item and call_item[0]['name'] == 'get_weather' and json.loads(call_item[0]['arguments']) == {'city': 'Oslo'} and call_item[0]['call_id'], raw[:300])
    for name in names:
        replies[name].write_text('Hello from %s.' % name)
    status, raw = call(port, 'POST', '/v1/responses', {'model': 'fake-pro', 'input': [
        {'role': 'user', 'content': 'Oslo?'},
        {'type': 'function_call', 'call_id': 'call_x', 'name': 'get_weather', 'arguments': '{"city": "Oslo"}'},
        {'type': 'function_call_output', 'call_id': 'call_x', 'output': 'cold'}], 'stream': True})
    events = frames(raw)
    kinds = [event['type'] for event in events]
    check('responses stream: created, text deltas, completed with the full response',
          kinds[0] == 'response.created' and 'response.output_text.delta' in kinds and kinds[-1] == 'response.completed'
          and events[-1]['response']['output'][0]['content'][0]['text'].startswith('Hello from'), kinds)
    check('responses: function call history is accepted and reaches the prompt', 'cold' in all_hits()[-1]['blocks'][0]['text'])
    said('<tool_calls>[{"name": "get_weather", "arguments": {"city": "Oslo"}}]</tool_calls>')
    status, raw = call(port, 'POST', '/v1/responses', {'model': 'fake-pro', 'input': 'Oslo?', 'stream': True})
    events = frames(raw)
    kinds = [event['type'] for event in events]
    items = events[-1]['response']['output'] if events else []
    check('responses stream: a tool call becomes function_call events',
          'response.function_call_arguments.done' in kinds and items and items[0]['type'] == 'function_call'
          and items[0]['name'] == 'get_weather' and json.loads(items[0]['arguments']) == {'city': 'Oslo'}, kinds)
    for name in names:
        replies[name].write_text('Hello from %s.' % name)

    # ---- Anthropic Messages
    status, raw = call(port, 'POST', '/v1/messages', {'model': 'fake-pro', 'max_tokens': 100, 'system': 'Be terse.',
                                                      'messages': [{'role': 'user', 'content': 'Greet me, anthropic test.'}]})
    body = json.loads(raw)
    check('anthropic: text answer',
          status == 200 and body['type'] == 'message' and body['stop_reason'] == 'end_turn'
          and body['content'][0]['text'].startswith('Hello from') and body['usage']['input_tokens'] == 120, raw[:300])
    status, raw = call(port, 'POST', '/v1/messages', {'model': 'fake-pro', 'max_tokens': 100, 'stream': True,
                                                      'messages': [{'role': 'user', 'content': 'hi'}]})
    events = frames(raw)
    types = [event['type'] for event in events]
    text = ''.join(event['delta']['text'] for event in events if event['type'] == 'content_block_delta')
    check('anthropic stream: start, text deltas, stop reason, message_stop',
          types[0] == 'message_start' and types[-1] == 'message_stop' and text.startswith('Hello from')
          and [event for event in events if event['type'] == 'message_delta'][0]['delta']['stop_reason'] == 'end_turn', types)
    said('<tool_calls>[{"name": "get_weather", "arguments": {"city": "Lima"}}]</tool_calls>')
    status, raw = call(port, 'POST', '/v1/messages', {'model': 'fake-pro', 'max_tokens': 100, 'messages': [{'role': 'user', 'content': 'Lima?'}],
                                                      'tools': [{'name': 'get_weather', 'description': 'Weather', 'input_schema': {'type': 'object'}}]})
    body = json.loads(raw)
    uses = [block for block in body['content'] if block['type'] == 'tool_use']
    check('anthropic: tool_use block with parsed input and stop reason tool_use',
          uses and uses[0]['name'] == 'get_weather' and uses[0]['input'] == {'city': 'Lima'} and body['stop_reason'] == 'tool_use', raw[:300])
    status, raw = call(port, 'POST', '/v1/messages', {'model': 'fake-pro', 'max_tokens': 100, 'stream': True,
                                                      'messages': [{'role': 'user', 'content': [{'type': 'tool_result', 'tool_use_id': uses[0]['id'], 'content': 'sunny'}]}]})
    events = frames(raw)
    check('anthropic stream: tool_result history is accepted and tool_use deltas are framed',
          status == 200 and any(event['type'] == 'content_block_start' and event['content_block']['type'] == 'tool_use' for event in events)
          and any(event['delta']['type'] == 'input_json_delta' for event in events if event['type'] == 'content_block_delta'), raw[:300])
    check('anthropic: tool_result text reaches the prompt', 'sunny' in all_hits()[-1]['blocks'][0]['text'])
    status, raw = call(port, 'POST', '/v1/messages/count_tokens', {'model': 'fake-pro', 'messages': [{'role': 'user', 'content': 'hello'}]})
    check('anthropic: count_tokens', status == 200 and json.loads(raw)['input_tokens'] > 0, raw[:200])
    for name in names:
        replies[name].write_text('Hello from %s.' % name)

    # ---- Gemini
    status, raw = call(port, 'POST', '/v1beta/models/fake-pro:generateContent', {'contents': [{'role': 'user', 'parts': [{'text': 'Greet me, gemini test.'}]}]},
                       key=None)
    body = json.loads(raw)
    check('gemini: unauthenticated without a key', status == 401, raw[:200])
    status, raw = call(port, 'POST', '/v1beta/models/fake-pro:generateContent', {'contents': [{'role': 'user', 'parts': [{'text': 'hi'}]}]})
    body = json.loads(raw)
    check('gemini: text answer',
          status == 200 and body['candidates'][0]['content']['parts'][0]['text'].startswith('Hello from')
          and body['candidates'][0]['finishReason'] == 'STOP' and body['usageMetadata']['totalTokenCount'] == 154, raw[:300])
    status, raw = call(port, 'POST', '/v1beta/models/fake-pro:streamGenerateContent?alt=sse', {'contents': [{'role': 'user', 'parts': [{'text': 'hi'}]}]})
    events = frames(raw)
    text = ''.join(event['candidates'][0]['content']['parts'][0]['text'] for event in events if event.get('candidates') and event['candidates'][0]['content']['parts'])
    check('gemini stream (sse): text chunks then a finish chunk',
          text.startswith('Hello from') and events[-1]['candidates'][0]['finishReason'] == 'STOP', raw[:200])
    status, raw = call(port, 'POST', '/v1beta/models/fake-pro:streamGenerateContent', {'contents': [{'role': 'user', 'parts': [{'text': 'hi'}]}]})
    chunks = json.loads(raw)
    check('gemini stream (json array): a complete array is delivered', status == 200 and isinstance(chunks, list) and chunks[-1]['candidates'][0]['finishReason'] == 'STOP', raw[:200])
    said('<tool_calls>[{"name": "get_weather", "arguments": {"city": "Kyiv"}}]</tool_calls>')
    status, raw = call(port, 'POST', '/v1beta/models/fake-pro:generateContent', {'contents': [{'role': 'user', 'parts': [{'text': 'Kyiv?'}]}],
                                                                               'tools': [{'functionDeclarations': [{'name': 'get_weather', 'description': 'Weather', 'parameters': {'type': 'object'}}]}]})
    body = json.loads(raw)
    functions = [part['functionCall'] for part in body['candidates'][0]['content']['parts'] if 'functionCall' in part]
    check('gemini: functionCall part', functions and functions[0]['name'] == 'get_weather' and functions[0]['args'] == {'city': 'Kyiv'}, raw[:300])
    status, raw = call(port, 'POST', '/v1beta/models/fake-pro:generateContent', {'contents': [
        {'role': 'user', 'parts': [{'text': 'Kyiv?'}]},
        {'role': 'model', 'parts': [{'functionCall': {'name': 'get_weather', 'args': {'city': 'Kyiv'}}}]},
        {'role': 'user', 'parts': [{'functionResponse': {'name': 'get_weather', 'response': {'temp': 9}}}]}]})
    check('gemini: function call history and response reach the prompt', status == 200 and '"temp": 9' in all_hits()[-1]['blocks'][0]['text'], raw[:200])
    for name in names:
        replies[name].write_text('Hello from %s.' % name)
    status, raw = call(port, 'POST', '/v1beta/models/fake-pro:generateContent', {'contents': [
        {'role': 'user', 'parts': [{'text': 'Compare screenshots.'}]},
        {'role': 'model', 'parts': [
            {'functionCall': {'name': 'snap_a', 'args': {}}},
            {'functionCall': {'name': 'snap_b', 'args': {}}},
        ]},
        {'role': 'user', 'parts': [
            {'functionResponse': {'name': 'snap_a', 'response': {'ok': True},
                                  'parts': [{'inlineData': {'mimeType': 'image/png', 'data': 'iVBORw0KGgo='}}]}},
            {'inlineData': {'mimeType': 'image/png', 'data': 'iVBORw0KGgo='}},
            {'functionResponse': {'name': 'snap_b', 'response': {'ok': True},
                                  'parts': [{'inlineData': {'mimeType': 'image/png', 'data': 'iVBORw0KGgo='}}]}},
        ]}]})
    multi_blocks = all_hits()[-1]['blocks']
    check('gemini: multi-screenshot tool responses attach all image blocks',
          status == 200 and len(multi_blocks) == 4 and all(b['type'] == 'image' for b in multi_blocks[1:])
          and multi_blocks[0]['text'].count('[image attached]') == 3, multi_blocks)
    status, raw = call(port, 'POST', '/v1beta/models/fake-pro:countTokens', {'contents': [{'role': 'user', 'parts': [{'text': 'hello'}]}]})
    check('gemini: countTokens', status == 200 and json.loads(raw)['totalTokens'] > 0, raw[:200])

    # ---- model lists and admin
    listing = json.loads(call(port, 'GET', '/v1/models')[1])
    check('openai model list: selectable models and the combinations the agent offers',
          [item['id'] for item in listing['data']] == ['fake-pro', 'fake-pro-low', 'fake-pro-medium', 'fake-pro-high'], listing)
    # ---- models and effort, as the official CLI reports them
    runs = len(all_hits())
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'no such model'}], model='no-such-model'))
    check('model: a name the agent does not offer is a 404 that no environment is asked',
          status == 404 and json.loads(raw)['error']['code'] == 'model_not_found' and json.loads(raw)['error']['type'] == 'invalid_request_error'
          and len(all_hits()) == runs, (raw[:200], len(all_hits()) - runs))
    check('model: no environment is blamed for it', {env['state'] for env in admin()['environments']} == {'idle'}, admin()['environments'])
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'level in the name'}], model='fake-pro-high'))
    check('model: a level in the name selects it', status == 200 and all_hits()[-1]['model'] == 'fake-pro' and all_hits()[-1]['thought'] == 'high',
          all_hits()[-1])
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'effort in the request'}], reasoning_effort='low'))
    check('model: the requested effort selects the level', status == 200 and all_hits()[-1]['thought'] == 'low', all_hits()[-1])
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'effort not offered'}], reasoning_effort='xhigh'))
    check('model: an effort the model lacks becomes the nearest one it has', status == 200 and all_hits()[-1]['thought'] == 'high', all_hits()[-1])
    configure(models={'alias-pro': {'id': 'fake-pro', 'effort': 'medium'}})
    status, raw = call(port, 'POST', '/v1/chat/completions', {'model': 'alias-pro', 'messages': [{'role': 'user', 'content': 'through an alias'}]})
    check('model: a configured alias names the model and the level',
          status == 200 and all_hits()[-1]['model'] == 'fake-pro' and all_hits()[-1]['thought'] == 'medium', all_hits()[-1])
    configure(models={})

    # ---- size limits: total context ceiling vs per-prompt overflow via systemPrompt.append
    configure(context_limit=1500)
    runs = len(all_hits())
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'word ' * 150}]))
    body = json.loads(raw)
    check('size: a conversation over context_limit is refused before any environment is asked',
          status == 400 and body['error']['code'] == 'context_length_exceeded' and body['error']['type'] == 'invalid_request_error'
          and 'prompt is too long' in body['error']['message'] and len(all_hits()) == runs, (raw[:300], len(all_hits()) - runs))
    check('size: no environment is blamed for it', {env['state'] for env in admin()['environments']} == {'idle'}, admin()['environments'])
    configure(context_limit=4 * 1024 * 1024, prompt_limit=1500)
    big_msg = 'OVERFLOW_HEAD ' + ('word ' * 600) + ' OVERFLOW_TAIL'
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': big_msg}]))
    overflow_hit = all_hits()[-1]
    check('size: single message over prompt_limit succeeds via systemPrompt.append while prompt stays under limit',
          status == 200 and len(overflow_hit['blocks'][0]['text'].encode('utf-8')) <= 1500
          and 'OVERFLOW_HEAD' in (overflow_hit.get('system_append') or '')
          and 'OVERFLOW_TAIL' in (overflow_hit.get('system_append') or ''), (status, len(overflow_hit['blocks'][0]['text'])))

    # ---- stateful Codex Responses reuse, mid-session effort update, giant delta, edit divergence, and session-miss recovery
    codex_tools = [
        {'type': 'custom', 'name': 'apply_patch', 'description': 'Patch files',
         'format': {'type': 'grammar', 'syntax': 'lark', 'definition': 'start: /.+/'}},
    ]
    said('<tool_calls>[{"name": "apply_patch", "arguments": {"input": "*** Begin Patch\\n*** End Patch"}}]</tool_calls>')
    status, raw = call(port, 'POST', '/v1/responses', {
        'model': 'fake-pro', 'instructions': 'You are Codex.', 'prompt_cache_key': 'codex-thread-1',
        'reasoning': {'effort': 'low'}, 'tools': codex_tools,
        'input': [{'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'Patch foo.py'}]}],
    })
    c1_hit = all_hits()[-1]
    c1_body = json.loads(raw)
    c1_call = [item for item in c1_body['output'] if item['type'] == 'custom_tool_call'][0]
    check('stateful codex turn 1: cold start opens reusable session and keeps instructions in prompt under limit',
          status == 200 and c1_hit.get('reused') is False and c1_hit.get('session_id')
          and 'You are Codex.' in c1_hit['blocks'][0]['text']
          and 'You are Codex.' not in (c1_hit.get('system_append') or ''), c1_hit)

    said('Patch verified.')
    codex_t2_input = [
        {'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'Patch foo.py'}]},
        {'type': 'custom_tool_call', 'call_id': c1_call['call_id'], 'name': 'apply_patch', 'input': c1_call['input']},
        {'type': 'custom_tool_call_output', 'call_id': c1_call['call_id'], 'output': 'Success. Updated foo.py'},
    ]
    status, raw = call(port, 'POST', '/v1/responses', {
        'model': 'fake-pro', 'instructions': 'You are Codex.', 'prompt_cache_key': 'codex-thread-1',
        'reasoning': {'effort': 'high'}, 'tools': codex_tools, 'input': codex_t2_input,
    })
    c2_hit = all_hits()[-1]
    check('stateful codex turn 2: custom_tool_call replay hits warm session and updates effort',
          status == 200 and c2_hit.get('reused') is True and c2_hit.get('session_id') == c1_hit.get('session_id')
          and c2_hit.get('thought') == 'high' and 'Success. Updated foo.py' in c2_hit['blocks'][0]['text']
          and 'Patch foo.py' not in c2_hit['blocks'][0]['text'], c2_hit)

    # Giant delta (> prompt_limit=1500) closes old warm session and cold-starts cleanly via system_append.
    said('Read huge output.')
    codex_t3_input = codex_t2_input + [
        {'type': 'message', 'role': 'assistant', 'content': [{'type': 'output_text', 'text': 'Patch verified.'}]},
        {'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'BIG_DELTA ' + ('x' * 2000)}]},
    ]
    status, raw = call(port, 'POST', '/v1/responses', {
        'model': 'fake-pro', 'instructions': 'You are Codex.', 'prompt_cache_key': 'codex-thread-1',
        'reasoning': {'effort': 'high'}, 'tools': codex_tools, 'input': codex_t3_input,
    })
    c3_hit = all_hits()[-1]
    check('stateful codex turn 3: giant delta over prompt_limit closes warm session and overflows via system_append',
          status == 200 and c3_hit.get('reused') is False and c3_hit.get('closed_session_id') == c1_hit.get('session_id')
          and len(c3_hit['blocks'][0]['text'].encode('utf-8')) <= 1500
          and 'BIG_DELTA' in (c3_hit.get('system_append') or ''), (c3_hit.get('reused'), c3_hit.get('closed_session_id'), len(c3_hit['blocks'][0]['text'])))

    # Simulate worker retiring/losing sessions between turns -> transparent session-miss cold recovery.
    for name in names:
        (root / (name + '.log.drop_sessions')).write_text('1')
    said('Recovered seamlessly.')
    codex_t4_input = codex_t3_input + [
        {'type': 'message', 'role': 'assistant', 'content': [{'type': 'output_text', 'text': 'Read huge output.'}]},
        {'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'Still there?'}]},
    ]
    status, raw = call(port, 'POST', '/v1/responses', {
        'model': 'fake-pro', 'instructions': 'You are Codex.', 'prompt_cache_key': 'codex-thread-1',
        'reasoning': {'effort': 'high'}, 'tools': codex_tools, 'input': codex_t4_input,
    })
    c4_hit = all_hits()[-1]
    check('stateful codex turn 4: session-miss recovers transparently via cold start',
          status == 200 and c4_hit.get('reused') is False and 'Still there?' in c4_hit['blocks'][0]['text']
          and 'BIG_DELTA' in (c4_hit.get('system_append') or ''), (status, c4_hit.get('reused')))

    # History edit / compaction under same prompt_cache_key closes old session and cold-starts cleanly.
    said('Fresh after edit.')
    status, raw = call(port, 'POST', '/v1/responses', {
        'model': 'fake-pro', 'instructions': 'You are Codex.', 'prompt_cache_key': 'codex-thread-1',
        'reasoning': {'effort': 'high'}, 'tools': codex_tools,
        'input': [{'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'Edited opener.'}]}],
    })
    c5_hit = all_hits()[-1]
    check('stateful codex turn 5: history divergence closes previous session and opens fresh one',
          status == 200 and c5_hit.get('reused') is False and c5_hit.get('closed_session_id') == c4_hit.get('session_id')
          and c5_hit.get('session_id') != c4_hit.get('session_id'), c5_hit)

    # ---- multi-branch guardian:* reuse under a shared prompt_cache_key (no sibling overwrite or premature close)
    configure(prompt_limit=191588, context_limit=4 * 1024 * 1024, max_skey_branches=3)
    said('{"outcome":"allow"}')
    g_prefix = [
        {'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'Guardian parent turn 0'}]},
        {'type': 'message', 'role': 'assistant', 'content': [{'type': 'output_text', 'text': '{"outcome":"allow"}'}]},
    ]
    g_key = 'guardian:parent-thread-42'
    g_sids = []
    g_hits = []
    for label in ('action A', 'action B', 'action C'):
        status, raw = call(port, 'POST', '/v1/responses', {
            'model': 'fake-pro', 'instructions': 'You are Guardian.', 'prompt_cache_key': g_key,
            'input': g_prefix + [{'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'Review ' + label}]}],
        })
        hit = all_hits()[-1]
        g_hits.append(hit)
        g_sids.append(hit.get('session_id'))
        check('guardian sibling %s: succeeds without closing prior siblings' % label,
              status == 200 and hit.get('reused') is False and not hit.get('closed_session_id'), hit)
    check('guardian sibling wave 1: 2nd and 3rd siblings set prefer_dedicated=False to avoid worker explosion',
          g_hits[0].get('prefer_dedicated') is None
          and g_hits[1].get('prefer_dedicated') is False
          and g_hits[2].get('prefer_dedicated') is False,
          [h.get('prefer_dedicated') for h in g_hits])

    # Next wave continues from sibling A (NOT the most-recently-saved sibling C) -> MUST hit warm session A!
    status, raw = call(port, 'POST', '/v1/responses', {
        'model': 'fake-pro', 'instructions': 'You are Guardian.', 'prompt_cache_key': g_key,
        'input': g_prefix + [
            {'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'Review action A'}]},
            {'type': 'message', 'role': 'assistant', 'content': [{'type': 'output_text', 'text': '{"outcome":"allow"}'}]},
            {'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'Review action D'}]},
        ],
    })
    g_wave2 = all_hits()[-1]
    check('guardian wave 2: matches earlier sibling A instead of being overwritten by sibling C',
          status == 200 and g_wave2.get('reused') is True and g_wave2.get('session_id') == g_sids[0]
          and 'Review action D' in g_wave2['blocks'][0]['text']
          and 'Review action A' not in g_wave2['blocks'][0]['text'], (g_sids, g_wave2))

    # Opening a 4th sibling past max_skey_branches=3 evicts and closes the oldest idle branch (sibling B).
    status, raw = call(port, 'POST', '/v1/responses', {
        'model': 'fake-pro', 'instructions': 'You are Guardian.', 'prompt_cache_key': g_key,
        'input': g_prefix + [{'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'Review action E'}]}],
    })
    g_evict = all_hits()[-1]
    check('guardian branch cap: 4th sibling evicts oldest idle branch B cleanly',
          status == 200 and g_evict.get('reused') is False and g_evict.get('closed_session_id') == g_sids[1]
          and g_evict.get('prefer_dedicated') is False, (g_sids, g_evict))
    configure(max_skey_branches=8)

    for name in names:
        replies[name].write_text('Hello from %s.' % name)
        (root / (name + '.log.drop_sessions')).unlink(missing_ok=True)
    configure(prompt_limit=191588, context_limit=4 * 1024 * 1024)
    listing = json.loads(call(port, 'GET', '/v1/models', headers={'Authorization': '', 'x-api-key': 'test-key'})[1])
    check('anthropic model list', listing['data'][0]['type'] == 'model' and listing['data'][0]['id'] == 'fake-pro', listing)
    listing = json.loads(call(port, 'GET', '/v1beta/models')[1])
    check('gemini model list', listing['models'][0]['name'] == 'models/fake-pro', listing)
    state = admin()
    check('admin status: both environments idle', {env['name']: env['state'] for env in state['environments']} == {'alpha': 'idle', 'beta': 'idle'}
          and state['requests_served'] > 10, state['environments'])

    # ---- pooling
    homes, spread = {}, set()
    for index in range(12):
        opener = 'conversation number %d' % index
        first = json.loads(call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': opener}]))[1])
        second = json.loads(call(port, 'POST', '/v1/chat/completions', chat(
            [{'role': 'user', 'content': opener}, {'role': 'assistant', 'content': first['choices'][0]['message']['content']},
             {'role': 'user', 'content': 'and one more thing'}]))[1])
        homes[opener] = first['choices'][0]['message']['content']
        spread.add(homes[opener])
        check('sticky: second turn of conversation %d stays on its environment' % index,
              second['choices'][0]['message']['content'] == homes[opener], (homes[opener], second['choices'][0]['message']['content']))
    check('sticky: conversations spread over every environment', spread == {'Hello from alpha.', 'Hello from beta.'}, spread)
    before = len(all_hits())
    enabled(alpha=False)
    time.sleep(0.5)
    answers = {json.loads(call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'disabled test %d' % index}]))[1])['choices'][0]['message']['content']
               for index in range(6)}
    check('pool: a disabled environment gets no traffic', answers == {'Hello from beta.'}, answers)
    enabled(alpha=False, beta=False)
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'nobody home'}]))
    check('pool: nothing available is a 503 that names the reason',
          status == 503 and json.loads(raw)['error']['type'] == 'no_environment_available' and 'disabled' in json.loads(raw)['error']['message'], raw[:300])
    enabled()

    # ---- sign-in lost, then restored
    enabled(beta=False)
    said('AUTH_FAIL')
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'auth test'}]))
    check('auth lost: the failure is reported as such', status == 503 and json.loads(raw)['error']['type'] == 'environment_needs_login'
          and 'Authentication required' in json.loads(raw)['error']['message'], raw[:300])
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'auth test again'}]))
    check('auth lost: the environment is taken out of service', status == 503 and 'no environment can serve' in json.loads(raw)['error']['message'], raw[:300])
    check('auth lost: shown in admin status', admin()['environments'][0]['state'] == 'needs_login', admin()['environments'])
    said('Hello from alpha.')
    time.sleep(6)
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'auth test recovered'}]))
    check('auth restored: the environment is back in service by itself',
          status == 200 and json.loads(raw)['choices'][0]['message']['content'] == 'Hello from alpha.'
          and admin()['environments'][0]['state'] == 'idle', raw[:200])
    for name in names:
        replies[name].write_text('Hello from %s.' % name)

    # ---- quota
    enabled(beta=False)
    said('QUOTA_FAIL')
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'quota test'}]))
    check('quota exhausted: reported as 429 and the environment cools down',
          status == 429 and json.loads(raw)['error']['type'] == 'quota_exhausted' and admin()['environments'][0]['state'] == 'cooldown', raw[:300])
    said('Hello from alpha.')
    time.sleep(3)
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'quota test recovered'}]))
    check('quota: the environment returns after the cooldown', status == 200, raw[:200])
    enabled()

    # ---- one environment gives out: the other one answers, and the caller does not see it
    def home_of(text):
        """The environment a new conversation would stick to, by the gateway's own rule."""
        key = hashlib.blake2b(text.encode(), digest_size=16).hexdigest()
        return max(names, key=lambda name: hashlib.blake2b(('%s\0%s' % (key, name)).encode(), digest_size=16).digest())

    def states_of():
        return {env['name']: env['state'] for env in admin()['environments']}

    def tries_since(before):
        return {name: len(hits(name)) - before[name] for name in names}

    def settles(**states):
        deadline = time.time() + 12
        while time.time() < deadline:
            if states_of() == states:
                return True
            time.sleep(0.3)
        return False

    def openers_for(name, count, label):
        found, index = [], 0
        while len(found) < count:
            index += 1
            if home_of('%s %d' % (label, index)) == name:
                found.append('%s %d' % (label, index))
        return found

    def answer_of(raw):
        return json.loads(raw)['choices'][0]['message']['content']

    first = openers_for('beta', 3, 'failover beta')
    said('QUOTA_FAIL')
    before = {name: len(hits(name)) for name in names}
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'everybody is out of quota'}]))
    check('failover: when every environment refuses, each is tried once and the refusal is reported',
          status == 429 and json.loads(raw)['error']['type'] == 'quota_exhausted' and tries_since(before) == {'alpha': 1, 'beta': 1},
          (raw[:300], tries_since(before)))
    time.sleep(2.5)                                   # the cooldown is 2 seconds
    replies['alpha'].write_text('Hello from alpha.')
    before = {name: len(hits(name)) for name in names}
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': first[1]}]))
    check('failover: an environment out of quota is skipped without the caller noticing',
          status == 200 and answer_of(raw) == 'Hello from alpha.' and tries_since(before) == {'alpha': 1, 'beta': 1}
          and states_of()['beta'] == 'cooldown', (raw[:200], tries_since(before), states_of()))
    time.sleep(2.5)
    replies['beta'].write_text('PARTIAL_FAIL')
    before = {name: len(hits(name)) for name in names}
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': first[2]}]))
    check('failover: an environment that dies mid-answer is replaced for a request that is not streamed',
          status == 200 and answer_of(raw) == 'Hello from alpha.' and tries_since(before) == {'alpha': 1, 'beta': 1}, (raw[:200], tries_since(before)))
    time.sleep(2.5)                                   # the second failure in a row takes the environment offline for 2 seconds
    before = {name: len(hits(name)) for name in names}
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': first[0]}], stream=True))
    events = frames(raw)
    text = ''.join(event['choices'][0]['delta'].get('content', '') for event in events if event.get('choices'))
    errors = [event['error']['type'] for event in events if event.get('error')]
    check('failover: once part of a streamed answer went out, it ends with an error and no other environment is tried',
          status == 200 and text == 'Partial answer. ' and errors == ['environment_failed'] and tries_since(before) == {'alpha': 0, 'beta': 1},
          (text, errors, tries_since(before)))
    time.sleep(2.5)
    # From here the background probe would put a signed-out environment back in service after 2 seconds.
    configure(probe_seconds=3600)
    time.sleep(2.5)
    said('Hello from alpha.')
    replies['beta'].write_text('AUTH_FAIL')
    before = {name: len(hits(name)) for name in names}
    answers = [call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': text}])) for text in first]
    follow = call(port, 'POST', '/v1/chat/completions', chat(
        [{'role': 'user', 'content': first[0]}, {'role': 'assistant', 'content': answer_of(answers[0][1])},
         {'role': 'user', 'content': 'and again'}]))
    check('failover: conversations that belong to a signed-out environment are still answered',
          [code for code, _ in answers] == [200] * 3 and [answer_of(body) for _, body in answers] == ['Hello from alpha.'] * 3
          and follow[0] == 200 and answer_of(follow[1]) == 'Hello from alpha.', [(code, body[:120]) for code, body in answers] + [follow[:1]])
    check('failover: the signed-out environment was tried once and then set aside',
          tries_since(before) == {'alpha': 4, 'beta': 1} and states_of() == {'alpha': 'idle', 'beta': 'needs_login'},
          (tries_since(before), states_of()))
    configure(probe_seconds=2)
    for name in names:
        replies[name].write_text('Hello from %s.' % name)
    check('failover: both environments are back in service', settles(alpha='idle', beta='idle'), states_of())

    # ---- an agent that uses tools of its own
    said('TOOLUSE')
    before = cancels()
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'tool misuse test'}]), timeout=90)
    time.sleep(0.5)
    check('agent tool use: refused as an error and the run is cancelled',
          status == 502 and json.loads(raw)['error']['type'] == 'agent_tool_use' and cancels() == before + 1, (raw[:200], cancels(), before))
    gw_out = (root / 'gateway.out').read_text(errors='replace')
    check('agent tool use: logs native tool call details',
          "cancelled turn due to native tool_call (id='t1', kind='read', title='Reading file')" in gw_out, gw_out[-400:])
    check('agent tool use: the environment is not blamed', {env['state'] for env in admin()['environments']} == {'idle'})
    for name in names:
        replies[name].write_text('Hello from %s.' % name)

    # ---- the model asks for one of the caller's tools as a function call of the agent's own
    shell = [{'type': 'function', 'function': {'name': 'exec_command', 'description': 'Runs a shell command.',
                                                'parameters': {'type': 'object', 'properties': {'cmd': {'type': 'string'}}, 'required': ['cmd']}}}]
    ask = chat([{'role': 'user', 'content': 'list the files'}], tools=shell)
    said('NATIVECALL exec_command')
    before = cancels()
    status, raw = call(port, 'POST', '/v1/chat/completions', ask, timeout=90)
    time.sleep(0.5)
    body = json.loads(raw) if status == 200 else {'choices': [{}]}
    calls = body['choices'][0].get('message', {}).get('tool_calls') or []
    check('native call to a caller tool: handed over as that tool call, and the run is stopped',
          status == 200 and len(calls) == 1 and calls[0]['function']['name'] == 'exec_command'
          and json.loads(calls[0]['function']['arguments']) == {'cmd': 'echo hi'}
          and body['choices'][0]['finish_reason'] == 'tool_calls' and cancels() == before + 1, (raw[:300], cancels(), before))
    gw_out = (root / 'gateway.out').read_text(errors='replace')
    check('native call to a caller tool: logged with what the agent said of it',
          "native tool_call_update named after the caller's tool 'exec_command' (id='t9', kind='other'): status='failed': "
          'Error invalid tool call: unknown tool' in gw_out
          and "handed the native call over as a 'exec_command' tool call" in gw_out, gw_out[-700:])
    check('native call to a caller tool: the environment is not blamed', {env['state'] for env in admin()['environments']} == {'idle'})
    said('NATIVECALL run_command')
    before = cancels()
    status, raw = call(port, 'POST', '/v1/chat/completions', ask, timeout=90)
    time.sleep(0.5)
    check('native call to a tool the caller did not offer: refused as agent tool use',
          status == 502 and json.loads(raw)['error']['type'] == 'agent_tool_use' and cancels() == before + 1, (raw[:200], cancels(), before))
    said('NATIVECALL exec_command RAN')
    status, raw = call(port, 'POST', '/v1/chat/completions', ask, timeout=90)
    time.sleep(0.5)
    check('a tool of that name that ran after all: refused as agent tool use',
          status == 502 and json.loads(raw)['error']['type'] == 'agent_tool_use', raw[:200])
    said('NATIVECALL exec_command HANG')
    before = cancels()
    started = time.time()
    status, raw = call(port, 'POST', '/v1/chat/completions', ask, timeout=90)
    waited = time.time() - started
    time.sleep(0.5)
    body = json.loads(raw) if status == 200 else {'choices': [{}]}
    calls = body['choices'][0].get('message', {}).get('tool_calls') or []
    check('native call the agent never rules on: taken as it stands after the wait, and the run is stopped',
          status == 200 and len(calls) == 1 and calls[0]['function']['name'] == 'exec_command'
          and json.loads(calls[0]['function']['arguments']) == {'cmd': 'echo hi'}
          and NATIVE_WAIT <= waited < NATIVE_WAIT + 20 and cancels() == before + 1, (raw[:300], round(waited, 1), cancels(), before))
    said('NATIVECALL exec_command TEXT\nThe sun is out.')
    before = cancels()
    status, raw = call(port, 'POST', '/v1/chat/completions', ask, timeout=90)
    check('a native call with no verdict, then an answer: the answer is returned and nothing is stopped',
          status == 200 and answer_of(raw) == 'The sun is out.'
          and not json.loads(raw)['choices'][0]['message'].get('tool_calls') and cancels() == before, (raw[:300], cancels(), before))

    # ---- leaked runtime built-in tool (`manage_task`): auto-retry once with corrective reminder
    def run_hits(name):
        return [hit for hit in hits(name) if hit.get('op') == 'run']

    enabled(beta=False)
    said('LEAKED_ONCE manage_task | Recovered after manage_task.')
    before_c = cancels()
    before_h = len(run_hits('alpha'))
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'check background status'}]), timeout=90)
    time.sleep(0.3)
    h_after = run_hits('alpha')
    retry_prompt = h_after[-1]['blocks'][0]['text'] if h_after else ''
    check('leaked manage_task (non-stream): cancelled and retried once with corrective reminder',
          status == 200 and answer_of(raw) == 'Recovered after manage_task.'
          and cancels() == before_c + 1 and len(h_after) == before_h + 2
          and 'Your previous attempt was cancelled' in retry_prompt and 'manage_task' in retry_prompt,
          (status, raw[:200], cancels() - before_c, len(h_after) - before_h))

    # Exact production pattern: thoughts already streamed in SSE, THEN leaked `manage_task` fires before any answer text!
    said('LEAKED_ONCE THOUGHT manage_task | Streamed answer after thought retry.')
    before_c = cancels()
    before_h = len(run_hits('alpha'))
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'stream thought then manage_task'}], stream=True), timeout=90)
    time.sleep(0.3)
    evts = frames(raw)
    r_text = ''.join(e['choices'][0]['delta'].get('reasoning_content', '') for e in evts if e.get('choices'))
    c_text = ''.join(e['choices'][0]['delta'].get('content', '') for e in evts if e.get('choices'))
    errs = [e.get('error') for e in evts if e.get('error')]
    check('leaked manage_task (stream after thought): recovers cleanly in-stream without error',
          status == 200 and not errs and c_text == 'Streamed answer after thought retry.'
          and 'Initial thought before leaked call.' in r_text and 'Retry thought without leaked tool.' in r_text
          and '\n\n' in r_text and cancels() == before_c + 1 and len(run_hits('alpha')) == before_h + 2,
          (status, errs, c_text, r_text, cancels() - before_c, len(run_hits('alpha')) - before_h))

    # Once visible answer text has already streamed live, do NOT retry (would duplicate/corrupt output).
    said('LEAKED_ONCE TEXT manage_task | Should never appear.')
    before_c = cancels()
    before_h = len(run_hits('alpha'))
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'stream text then manage_task'}], stream=True), timeout=90)
    time.sleep(0.3)
    evts = frames(raw)
    errs = [e['error']['type'] for e in evts if e.get('error')]
    check('leaked manage_task (stream after answer text): does NOT retry once answer text is shown',
          status == 200 and errs == ['agent_tool_use'] and cancels() == before_c + 1 and len(run_hits('alpha')) == before_h + 1,
          (errs, cancels() - before_c, len(run_hits('alpha')) - before_h))

    # Retry cap: if both attempt 1 and attempt 2 call `manage_task`, stop after 1 retry and return 502.
    said('NATIVECALL manage_task')
    before_c = cancels()
    before_h = len(run_hits('alpha'))
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'stubborn manage_task'}]), timeout=90)
    time.sleep(0.3)
    check('leaked manage_task (persistent): caps at 1 retry and returns 502 agent_tool_use',
          status == 502 and json.loads(raw)['error']['type'] == 'agent_tool_use'
          and cancels() == before_c + 2 and len(run_hits('alpha')) == before_h + 2,
          (status, raw[:200], cancels() - before_c, len(run_hits('alpha')) - before_h))

    # ---- commentary text before <tool_calls> across Responses (phase=commentary) and Chat Completions
    said('Checking repository status first.<tool_calls>[{"name":"exec_command","arguments":{"cmd":"git status"}}]</tool_calls>')
    status, raw = call(port, 'POST', '/v1/responses', {
        'model': 'fake-pro', 'stream': True,
        'tools': [{'type': 'function', 'name': 'exec_command', 'description': 'Run cmd', 'parameters': {'type': 'object'}}],
        'input': [{'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'Check git status'}]}],
    }, timeout=90)
    evts = frames(raw)
    msg_dones = [e for e in evts if e.get('type') == 'response.output_item.done' and e['item']['type'] == 'message']
    fc_dones = [e for e in evts if e.get('type') == 'response.output_item.done' and e['item']['type'] == 'function_call']
    comp = [e for e in evts if e.get('type') == 'response.completed']
    check('commentary before tool_calls (responses stream): message tagged phase=commentary alongside function_call',
          status == 200 and len(msg_dones) == 1 and msg_dones[0]['item'].get('phase') == 'commentary'
          and msg_dones[0]['item']['content'][0]['text'] == 'Checking repository status first.'
          and len(fc_dones) == 1 and fc_dones[0]['item']['name'] == 'exec_command'
          and len(comp) == 1 and comp[0]['response']['output'][0].get('phase') == 'commentary',
          (status, msg_dones, fc_dones))
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'Check git status'}], tools=shell), timeout=90)
    body = json.loads(raw) if status == 200 else {}
    msg = (body.get('choices') or [{}])[0].get('message') or {}
    check('commentary before tool_calls (chat completions): preserves both content and tool_calls',
          status == 200 and msg.get('content') == 'Checking repository status first.'
          and len(msg.get('tool_calls') or []) == 1 and msg['tool_calls'][0]['function']['name'] == 'exec_command',
          body)

    # ---- streaming recovery when model emits \x27 hex escape or trailing text inside <tool_calls>
    said(r'进度更新，马上核对。<tool_calls>[{"name":"exec_command","arguments":{"cmd":"python3 -c \"print(m[\x27Name\x27])\""}},{"name":"exec_command","arguments":{"cmd":"ls"}}]</tool_calls>')
    status, raw = call(port, 'POST', '/v1/responses', {
        'model': 'fake-pro', 'stream': True,
        'tools': [{'type': 'function', 'name': 'exec_command', 'description': 'Run cmd', 'parameters': {'type': 'object'}}],
        'input': [{'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'verify certs'}]}],
    }, timeout=90)
    rec_evts = frames(raw)
    rec_calls = [e['item'] for e in rec_evts if e.get('type') == 'response.output_item.done' and e['item']['type'] == 'function_call']
    rec_msgs = [e['item'] for e in rec_evts if e.get('type') == 'response.output_item.done' and e['item']['type'] == 'message']
    check('responses stream: recovers \\x27 escaped <tool_calls> without dropping calls or commentary',
          status == 200 and len(rec_calls) == 2
          and json.loads(rec_calls[0]['arguments']) == {'cmd': 'python3 -c "print(m[\'Name\'])"'}
          and json.loads(rec_calls[1]['arguments']) == {'cmd': 'ls'}
          and len(rec_msgs) == 1 and rec_msgs[0].get('phase') == 'commentary',
          (status, rec_calls, rec_msgs))

    said('Checking.<tool_calls>[{"name":"exec_command","arguments":{"cmd":"pwd"}}] extra</tool_calls>')
    status, raw = call(port, 'POST', '/v1/responses', {
        'model': 'fake-pro', 'stream': True,
        'tools': [{'type': 'function', 'name': 'exec_command', 'description': 'Run cmd', 'parameters': {'type': 'object'}}],
        'input': [{'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'where am i'}]}],
    }, timeout=90)
    ext_evts = frames(raw)
    ext_calls = [e['item'] for e in ext_evts if e.get('type') == 'response.output_item.done' and e['item']['type'] == 'function_call']
    check('responses stream: recovers <tool_calls> with trailing garbage after JSON array',
          status == 200 and len(ext_calls) == 1 and json.loads(ext_calls[0]['arguments']) == {'cmd': 'pwd'},
          (status, ext_calls))

    # Option A: unescaped double quotes inside JSON string arguments are repaired directly on attempt 1 (zero retries).
    said(r"""<tool_calls>[{"name":"exec_command","arguments":{"cmd":"node - <<'EOF'\n// V3 ("跃流归径" — Route)\nconst s = `<svg id=\"u1\"/>`;\nEOF"}}]</tool_calls>""")
    before_h = len(run_hits('alpha'))
    status, raw = call(port, 'POST', '/v1/responses', {
        'model': 'fake-pro', 'stream': True,
        'tools': [{'type': 'function', 'name': 'exec_command', 'description': 'Run cmd',
                   'parameters': {'type': 'object', 'properties': {'cmd': {'type': 'string'}}}}],
        'input': [{'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'render svg'}]}],
    }, timeout=90)
    uq_evts = frames(raw)
    uq_calls = [e['item'] for e in uq_evts if e.get('type') == 'response.output_item.done' and e['item']['type'] == 'function_call']
    uq_msgs = [e['item'] for e in uq_evts if e.get('type') == 'response.output_item.done' and e['item']['type'] == 'message']
    check('responses stream: repairs unescaped quotes in <tool_calls> directly with zero retries',
          status == 200 and len(uq_calls) == 1 and len(uq_msgs) == 0 and len(run_hits('alpha')) == before_h + 1
          and 'V3 ("跃流归径" — Route)' in json.loads(uq_calls[0]['arguments'])['cmd']
          and 'id="u1"' in json.loads(uq_calls[0]['arguments'])['cmd'],
          (status, uq_calls, uq_msgs, len(run_hits('alpha')) - before_h))

    # Option B: unrecoverable malformed <tool_calls> before answer text silently retries once (including after streamed thoughts).
    said('UNPARSED_ONCE THOUGHT <tool_calls>[{"name":"exec_command","arguments":{"cmd":"trunc</tool_calls> ||| <tool_calls>[{"name":"exec_command","arguments":{"cmd":"echo recovered"}}]</tool_calls>')
    before_h = len(run_hits('alpha'))
    status, raw = call(port, 'POST', '/v1/responses', {
        'model': 'fake-pro', 'stream': True,
        'tools': [{'type': 'function', 'name': 'exec_command', 'description': 'Run cmd', 'parameters': {'type': 'object'}}],
        'input': [{'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'retry unparsed stream'}]}],
    }, timeout=90)
    ur_evts = frames(raw)
    ur_calls = [e['item'] for e in ur_evts if e.get('type') == 'response.output_item.done' and e['item']['type'] == 'function_call']
    ur_msgs = [e['item'] for e in ur_evts if e.get('type') == 'response.output_item.done' and e['item']['type'] == 'message']
    ur_thought = ''.join(e['delta'] for e in ur_evts if e.get('type') == 'response.reasoning_summary_text.delta')
    h_ur = run_hits('alpha')
    check('unparsed <tool_calls> (stream after thought): silently retries once and recovers valid function_call',
          status == 200 and len(ur_calls) == 1 and len(ur_msgs) == 0
          and json.loads(ur_calls[0]['arguments']) == {'cmd': 'echo recovered'}
          and 'Initial thought before malformed block.' in ur_thought and 'Retry thought with valid JSON.' in ur_thought
          and len(h_ur) == before_h + 2
          and 'malformed <tool_calls> JSON block' in h_ur[-1]['blocks'][0]['text'],
          (status, ur_calls, ur_msgs, len(h_ur) - before_h))

    # Option B on warm session: malformed <tool_calls> closes the dirty warm session and cold-retries cleanly.
    said('Warm turn 1 ok.')
    status, raw = call(port, 'POST', '/v1/responses', {
        'model': 'fake-pro', 'prompt_cache_key': 'unparsed-warm-thread',
        'tools': [{'type': 'function', 'name': 'exec_command', 'description': 'Run cmd', 'parameters': {'type': 'object'}}],
        'input': [{'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'warm step 1'}]}],
    }, timeout=90)
    uw1_sid = run_hits('alpha')[-1].get('session_id')
    said('UNPARSED_ONCE <tool_calls>[{"name":"exec_command","arguments":{"cmd":"trunc ||| <tool_calls>[{"name":"exec_command","arguments":{"cmd":"pwd"}}]</tool_calls>')
    before_h = len(run_hits('alpha'))
    status, raw = call(port, 'POST', '/v1/responses', {
        'model': 'fake-pro', 'prompt_cache_key': 'unparsed-warm-thread',
        'tools': [{'type': 'function', 'name': 'exec_command', 'description': 'Run cmd', 'parameters': {'type': 'object'}}],
        'input': [
            {'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'warm step 1'}]},
            {'type': 'message', 'role': 'assistant', 'content': [{'type': 'output_text', 'text': 'Warm turn 1 ok.'}]},
            {'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'warm step 2'}]},
        ],
    }, timeout=90)
    uw_body = json.loads(raw) if status == 200 else {}
    uw_calls = [item for item in (uw_body.get('output') or []) if item['type'] == 'function_call']
    h_uw = run_hits('alpha')
    check('unparsed <tool_calls> (warm session): closes dirty warm session and recovers via cold retry',
          status == 200 and len(uw_calls) == 1 and json.loads(uw_calls[0]['arguments']) == {'cmd': 'pwd'}
          and len(h_uw) == before_h + 2 and h_uw[-2].get('reused') is True
          and h_uw[-1].get('reused') is False and h_uw[-1].get('closed_session_id') == uw1_sid,
          (status, uw_calls, h_uw[-2:] if len(h_uw) >= 2 else h_uw))

    # Option B: once visible answer text has already streamed live, do NOT retry (no duplicate text).
    said('UNPARSED_ONCE TEXT <tool_calls>broken_after_text</tool_calls> ||| <tool_calls>[{"name":"exec_command","arguments":{"cmd":"nope"}}]</tool_calls>')
    before_h = len(run_hits('alpha'))
    status, raw = call(port, 'POST', '/v1/responses', {
        'model': 'fake-pro', 'stream': True,
        'tools': [{'type': 'function', 'name': 'exec_command', 'description': 'Run cmd', 'parameters': {'type': 'object'}}],
        'input': [{'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'unparsed after text'}]}],
    }, timeout=90)
    uat_evts = frames(raw)
    uat_msgs = [e['item'] for e in uat_evts if e.get('type') == 'response.output_item.done' and e['item']['type'] == 'message']
    uat_calls = [e['item'] for e in uat_evts if e.get('type') == 'response.output_item.done' and e['item']['type'] == 'function_call']
    check('unparsed <tool_calls> (stream after answer text): does NOT retry once answer text is shown',
          status == 200 and len(uat_calls) == 0 and len(uat_msgs) == 1
          and 'Already streamed prefix.' in uat_msgs[0]['content'][0]['text']
          and 'broken_after_text' in uat_msgs[0]['content'][0]['text']
          and len(run_hits('alpha')) == before_h + 1,
          (status, uat_msgs, uat_calls, len(run_hits('alpha')) - before_h))

    # Truly unparseable <tool_calls> in streaming mode caps at 1 retry, falls back to text consistently
    # (never silently drops), and never leaks raw block secrets into the gateway log.
    said('<tool_calls>not valid json secret_pw_98765</tool_calls>')
    before_h = len(run_hits('alpha'))
    status, raw = call(port, 'POST', '/v1/responses', {
        'model': 'fake-pro', 'stream': True,
        'tools': [{'type': 'function', 'name': 'exec_command', 'description': 'Run cmd', 'parameters': {'type': 'object'}}],
        'input': [{'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'broken tool call'}]}],
    }, timeout=90)
    unp_evts = frames(raw)
    unp_msgs = [e['item'] for e in unp_evts if e.get('type') == 'response.output_item.done' and e['item']['type'] == 'message']
    unp_calls = [e['item'] for e in unp_evts if e.get('type') == 'response.output_item.done' and e['item']['type'] == 'function_call']
    check('responses stream: persistent unparsed <tool_calls> caps at 1 retry and falls back to text',
          status == 200 and len(unp_calls) == 0 and len(unp_msgs) == 1
          and 'not valid json secret_pw_98765' in unp_msgs[0]['content'][0]['text']
          and len(run_hits('alpha')) == before_h + 2,
          (status, unp_msgs, unp_calls, len(run_hits('alpha')) - before_h))
    gw_log_text = (root / 'gateway.out').read_text(encoding='utf-8', errors='replace') if (root / 'gateway.out').exists() else ''
    check('gateway log: unparsed diagnostic logs byte count/reason without leaking raw block content',
          'unparsed <tool_calls> block' in gw_log_text and 'secret_pw_98765' not in gw_log_text,
          gw_log_text[-400:])

    # Empty [] inside <tool_calls> is rejected as unparsed rather than emitting empty tool_calls.
    said('Thinking done.<tool_calls>[]</tool_calls>')
    status, raw = call(port, 'POST', '/v1/responses', {
        'model': 'fake-pro', 'stream': True,
        'tools': [{'type': 'function', 'name': 'exec_command', 'description': 'Run cmd', 'parameters': {'type': 'object'}}],
        'input': [{'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'empty list'}]}],
    }, timeout=90)
    emp_evts = frames(raw)
    emp_msgs = [e['item'] for e in emp_evts if e.get('type') == 'response.output_item.done' and e['item']['type'] == 'message']
    emp_calls = [e['item'] for e in emp_evts if e.get('type') == 'response.output_item.done' and e['item']['type'] == 'function_call']
    check('responses stream: rejects empty <tool_calls>[]</tool_calls> without false commentary phase',
          status == 200 and len(emp_calls) == 0 and len(emp_msgs) == 1
          and emp_msgs[0].get('phase') == 'final_answer',
          (status, emp_msgs, emp_calls))

    enabled()
    for name in names:
        replies[name].write_text('Hello from %s.' % name)

    # ---- caller disconnects mid-answer
    said('HANG please')
    before = cancels()
    client = socket.create_connection(('127.0.0.1', port), timeout=20)
    payload = json.dumps(chat([{'role': 'user', 'content': 'hang test'}], stream=True)).encode()
    client.sendall(b'POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer test-key\r\nContent-Type: application/json\r\n'
                   b'Content-Length: ' + str(len(payload)).encode() + b'\r\n\r\n' + payload)
    head = b''
    while b'\r\n\r\n' not in head:
        chunk = client.recv(4096)
        if not chunk:
            break
        head += chunk
    time.sleep(0.5)
    client.close()
    deadline = time.time() + 15
    while cancels() == before and time.time() < deadline:
        time.sleep(0.2)
    check('disconnect: the environment is told to stop', cancels() == before + 1, (cancels(), before))
    for name in names:
        replies[name].write_text('Hello from %s.' % name)

    # ---- synthetic agent executor error interception & session eviction
    budget_err = '⚠ agent executor error: generating and executing: serializing trajectory: no messages fit within the context token budget'
    said('Initial warm answer.')
    status, raw = call(port, 'POST', '/v1/responses', {
        'model': 'fake-pro', 'prompt_cache_key': 'budget-evict-thread',
        'input': [{'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'turn 1'}]}],
    })
    ev1_sid = all_hits()[-1].get('session_id')
    check('executor budget test turn 1 opens reusable session', status == 200 and bool(ev1_sid), (status, ev1_sid))
    said(budget_err)
    status, raw = call(port, 'POST', '/v1/responses', {
        'model': 'fake-pro', 'prompt_cache_key': 'budget-evict-thread',
        'input': [
            {'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'turn 1'}]},
            {'type': 'message', 'role': 'assistant', 'content': [{'type': 'output_text', 'text': 'Initial warm answer.'}]},
            {'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'turn 2 huge'}]},
        ],
    })
    ev2_body = json.loads(raw)
    check('executor context-budget error on warm turn: returns 400 context_length_exceeded and keeps env idle',
          status == 400 and ev2_body['error']['code'] == 'context_length_exceeded'
          and ev2_body['error']['type'] == 'invalid_request_error'
          and {env['state'] for env in admin()['environments']} == {'idle'}, (status, raw[:300]))
    said('Recovered after compact.')
    status, raw = call(port, 'POST', '/v1/responses', {
        'model': 'fake-pro', 'prompt_cache_key': 'budget-evict-thread',
        'input': [
            {'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'turn 1'}]},
            {'type': 'message', 'role': 'assistant', 'content': [{'type': 'output_text', 'text': 'Initial warm answer.'}]},
            {'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'turn 2 huge'}]},
            {'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'turn 3 retry'}]},
        ],
    })
    ev3_hit = all_hits()[-1]
    check('executor context-budget error evicted poisoned warm session (next turn cold-starts)',
          status == 200 and ev3_hit.get('reused') is False and ev3_hit.get('session_id') != ev1_sid, ev3_hit)

    said(budget_err)
    status, raw = call(port, 'POST', '/v1/responses', {
        'model': 'fake-pro', 'prompt_cache_key': 'budget-cold-thread',
        'input': [{'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'cold huge'}]}],
    })
    ev_cold_sid = all_hits()[-1].get('session_id')
    check('executor context-budget error on cold start: returns 400 context_length_exceeded',
          status == 400 and json.loads(raw)['error']['code'] == 'context_length_exceeded', (status, raw[:300]))
    said('Fresh after cold failure.')
    status, raw = call(port, 'POST', '/v1/responses', {
        'model': 'fake-pro', 'prompt_cache_key': 'budget-cold-thread',
        'input': [
            {'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'cold huge'}]},
            {'type': 'message', 'role': 'assistant', 'content': [{'type': 'output_text', 'text': budget_err}]},
            {'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'next turn'}]},
        ],
    })
    ev_cold2_hit = all_hits()[-1]
    check('executor context-budget error on cold start did not cache dead session',
          status == 200 and ev_cold2_hit.get('reused') is False and ev_cold2_hit.get('session_id') != ev_cold_sid, ev_cold2_hit)
    for name in replies:
        replies[name].write_text('Hello from %s.' % name)

    # ---- malformed requests
    check('unknown endpoint is 404', call(port, 'POST', '/v1/nothing', {})[0] == 404)
    status, raw = call(port, 'POST', '/v1/chat/completions', {})
    check('empty chat request is 400', status == 400 and 'messages' in json.loads(raw)['error']['message'], raw[:200])
    status, raw = call(port, 'POST', '/v1/chat/completions', {'model': 'x', 'messages': [{'role': 'bogus', 'content': 'x'}]})
    check('unknown role is 400', status == 400, raw[:200])
    status, raw = call(port, 'POST', '/v1/chat/completions', dict(chat([{'role': 'user', 'content': 'x'}]), stream='maybe'))
    check('stream flag of the wrong type is handled', status in (200, 400), raw[:200])
    status, raw = call(port, 'POST', '/v1/responses', {'model': 'x', 'tools': [{'type': 'web_search'}]})
    check('unsupported tool type is 400', status == 400, raw[:200])
    status, raw = call(port, 'POST', '/v1/messages', {'model': 'x', 'messages': [{'role': 'user', 'content': 'x'}], 'tool_choice': {'type': 'bogus'}})
    check('unsupported tool choice is 400', status == 400, raw[:200])
    status, raw = call(port, 'POST', '/v1beta/models/fake-pro:generateContent', {'contents': [{'role': 'parrot', 'parts': [{'text': 'x'}]}]})
    check('unknown gemini role is 400', status == 400, raw[:200])
    connection = http.client.HTTPConnection('127.0.0.1', port, timeout=30)
    connection.request('POST', '/v1/chat/completions', body=b'{not json', headers={'Authorization': 'Bearer test-key', 'Content-Type': 'application/json'})
    response = connection.getresponse()
    check('invalid JSON is 400', response.status == 400)
    response.read()
    connection.close()

    # ---- an environment daemon that restarts, and one that is down
    def state_of(name):
        return next(env for env in admin()['environments'] if env['name'] == name)

    enabled(alpha=False)                                     # one environment: the answer can only come from it
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'before the restart'}]))
    before = state_of('beta')
    restart_env('beta')
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'after the restart'}]))
    check('a request right after the daemon restarted is answered, not refused with 502',
          status == 200 and b'Hello from beta' in raw, (status, raw[:200]))
    after = state_of('beta')
    check('the restart leaves no failure behind', after['failed'] == before['failed'] and after['state'] == 'idle', (before, after))
    stop_env('beta')
    down = state_of('beta')['failed']
    for attempt in range(3):
        status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'daemon down %d' % attempt}]))
    check('a daemon that is down is 503 environment_unreachable, not an internal error',
          status == 503 and b'environment_unreachable' in raw, (status, raw[:200]))
    check('a daemon that is down fails fast and does not put its environment on hold',
          state_of('beta')['state'] == 'idle' and state_of('beta')['failed'] == down + 3, state_of('beta'))
    restart_env('beta')
    status, raw = call(port, 'POST', '/v1/chat/completions', chat([{'role': 'user', 'content': 'daemon back'}]))
    check('once the daemon is back, requests are answered again at once',
          status == 200 and b'Hello from beta' in raw, (status, raw[:200]))
    enabled()

    check('gateway still healthy at the end', call(port, 'GET', '/healthz', key=None)[0] == 200 and gateway.poll() is None)

    # ---- the admin's login command, against the fake daemon
    program = ("import sys, types; sys.path.insert(0, %r); from agw import cli; cli.env_sock = lambda name: %r; "
               "cli._do_login(types.SimpleNamespace(name='alpha'))" % (SRC, str(root / 'alpha.sock')))
    login = subprocess.Popen([sys.executable, '-I', '-B', '-c', program], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                             stderr=subprocess.STDOUT, cwd=str(root))
    login.stdin.write(b'4/ab-pasted-code\n')
    login.stdin.flush()                                      # stdin stays open, as on a terminal
    try:
        login.wait(20)
        hung = False
    except subprocess.TimeoutExpired:
        hung = True
        login.kill()
        login.wait(10)
    login.stdin.close()
    out = login.stdout.read().decode(errors='replace')
    login.stdout.close()
    check('login command returns while the terminal is still open', not hung)
    check('login command shows the whole link, not a redacted one',
          'https://accounts.google.com/o/oauth2/auth?' + 'x' * 500 in out, out[:300])
    check('login command passes the pasted code to the environment',
          [hit.get('input') for hit in hits('alpha') if hit.get('op') == 'login'] == ['4/ab-pasted-code\n'])
    check('login command does not repeat the pasted code', 'ab-pasted-code' not in out, out[-300:])
    check('login command reports success', login.returncode == 0 and 'sign-in state: signed in' in out, (login.returncode, out[-300:]))


if __name__ == '__main__':
    main()
