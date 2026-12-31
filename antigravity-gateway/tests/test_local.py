"""Local checks that need neither root nor systemd: run with `python -I -B tests/test_local.py`."""
import asyncio
import json
import os
import pathlib
import socket
import ssl
import subprocess
import sys
import time
import types

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, os.environ.get('AGW_SRC') or str(HERE.parent / 'src'))

from agw import acp, gateway, streams  # noqa: E402

failures = []


def check(label, condition, detail=''):
    print('%-4s %s %s' % ('ok' if condition else 'FAIL', label, detail if not condition else ''))
    if not condition:
        failures.append(label)


async def client(on_stderr=None):
    return acp.AcpClient([sys.executable, '-I', '-B', str(HERE / 'fake_agent.py')], dict(os.environ), str(HERE), on_stderr)


async def test_plain():
    heard = []
    agent = await client(heard.append)
    await agent.start(timeout=20)
    check('start: agent name', agent.agent_info.get('name') == acp.AGENT_NAME, agent.agent_info)
    # The reply can be read before the stderr lines that echo what the handshake carried.
    for _ in range(100):
        if any(line.startswith('fake agent: initialize capabilities ') for line in heard):
            break
        await asyncio.sleep(0.02)
    said = [json.loads(line.split('initialize client ', 1)[1]) for line in heard if line.startswith('fake agent: initialize client ')]
    check('start: client identity on the wire', said == [acp.CLIENT_INFO] == [
        {'name': 't3-code', 'title': 'T3 Code', 'version': '0.1.15'}], heard)
    offered = [json.loads(line.split('initialize capabilities ', 1)[1]) for line in heard
               if line.startswith('fake agent: initialize capabilities ')]
    check('start: capabilities on the wire, as T3 Code declares them', offered == [acp.CLIENT_CAPABILITIES] == [
        {'fs': {'readTextFile': False, 'writeTextFile': False}, 'terminal': False, 'session': {'notices': {}, 'compaction': {}}}], heard)
    check('start: system prompt append advertised', agent.supports_system_prompt_append())
    shaped = acp.AcpClient.__new__(acp.AcpClient)
    shaped.agent_capabilities = {'_meta': {'antigravity': {'systemPrompt': {'append': True}}}}
    check('start: append advertised under the official CLI key', shaped.supports_system_prompt_append())
    shaped.agent_capabilities = {'_meta': {'antigravity': {'autoReview': True}}}
    check('start: no advertisement, no appendix', not shaped.supports_system_prompt_append())
    session = acp.Session(agent)
    await session.new(str(HERE), 'APPENDIX')
    check('new: session id', session.session_id == 's1')
    check('new: appendix accepted', session.system_append_accepted)
    check('new: thought option found', session.option_values('thought_level')['id'] == 'thought_level')
    await session.set_model('m1')
    check('new: set thought', await session.set_thought('high') is True)
    seen = []
    result = await session.run([{'type': 'text', 'text': 'hello'}], seen.append, timeout=20)
    kinds = [(item.get('sessionUpdate'), item.get('content', {}).get('text') or item.get('usage')) for item in seen]
    check('run: stop reason', result == {'stopReason': 'end_turn'}, result)
    check('run: updates in order, usage last', kinds[-1] == ('usage_update', {'inputTokens': 10, 'outputTokens': 3}), kinds)
    check('run: six chunks before usage', len(kinds) == 7 and kinds[0][1] == 'thinking 0' and kinds[5][1] == 'chunk2 ', kinds)
    seen = []
    await session.run([{'type': 'text', 'text': 'ASK please'}], seen.append, timeout=20)
    answers = [item['content']['text'] for item in seen if item['content'].get('text', '').startswith('ANSWER=')]
    check('permission request answered with rejection', answers == ['ANSWER={"outcome": {"outcome": "selected", "optionId": "reject"}}'], answers)
    try:
        await agent.request('authenticate', {'methodId': 'oauth-personal'}, timeout=20)
        check('error: authenticate raises', False)
    except acp.AcpError as problem:
        check('error: code kept, token scrubbed', problem.code == -32000 and 'AAAA' not in str(problem) and '<redacted>' in str(problem), str(problem))
    await session.close()
    await agent.close()
    check('close: process ended', agent.process.returncode == 0, agent.process.returncode)


async def test_appendix_refused():
    os.environ['FAKE_REJECT_META'] = '1'
    try:
        agent = await client()
        await agent.start(timeout=20)
        session = acp.Session(agent)
        await session.new(str(HERE), 'APPENDIX', disable_built_in_tools=True)
        check('new: appendix refused by agent is survived',
              session.session_id == 's1' and not session.system_append_accepted and not session.built_in_tools_disabled)
        await agent.close()
    finally:
        del os.environ['FAKE_REJECT_META']
    os.environ['FAKE_REJECT_DISABLE_TOOLS'] = '1'
    try:
        agent = await client()
        await agent.start(timeout=20)
        session = acp.Session(agent)
        await session.new(str(HERE), 'APPENDIX', disable_built_in_tools=True)
        check('new: disable_built_in_tools refused falls back to systemPrompt.append alone',
              session.session_id == 's1' and session.system_append_accepted and not session.built_in_tools_disabled)
        await agent.close()
    finally:
        del os.environ['FAKE_REJECT_DISABLE_TOOLS']


async def test_cancel():
    agent = await client()
    await agent.start(timeout=20)
    session = acp.Session(agent)
    await session.new(str(HERE))
    seen = []
    task = asyncio.ensure_future(session.run([{'type': 'text', 'text': 'HANG around'}], seen.append, timeout=60))
    await asyncio.sleep(0.5)
    task.cancel()
    try:
        await task
        check('cancel: run raises CancelledError', False)
    except asyncio.CancelledError:
        pass
    await asyncio.sleep(0.3)
    check('cancel: marked interrupted', session.interrupted is True)
    await session.close()
    await agent.close()


async def test_timeout():
    agent = await client()
    await agent.start(timeout=20)
    session = acp.Session(agent)
    await session.new(str(HERE))
    try:
        await session.run([{'type': 'text', 'text': 'HANG around'}], lambda item: None, timeout=0.5)
        check('timeout: run raises TimeoutError', False)
    except asyncio.TimeoutError:
        check('timeout: run raises TimeoutError', True)
    check('timeout: marked interrupted', session.interrupted is True)
    await session.close()
    await agent.close()


async def test_crash():
    agent = await client()
    await agent.start(timeout=20)
    session = acp.Session(agent)
    await session.new(str(HERE))
    try:
        await session.run([{'type': 'text', 'text': 'CRASH now'}], lambda item: None, timeout=20)
        check('crash: run raises AcpError', False)
    except acp.AcpError as problem:
        check('crash: run raises AcpError', problem.code == 'agent-exited', str(problem))
    check('crash: client no longer alive', not agent.alive)
    await agent.close()


async def test_bridge():
    async def echo(reader, writer):
        try:
            while True:
                data = await reader.read(65536)
                if not data:
                    break
                writer.write(data)
                await writer.drain()
            if writer.can_write_eof():
                writer.write_eof()
        finally:
            writer.close()

    async def relay(reader, writer):
        upstream_reader, upstream = await asyncio.open_connection('127.0.0.1', echo_port)
        await streams.bridge((upstream_reader, upstream), (reader, writer))

    echo_server = await asyncio.start_server(echo, '127.0.0.1', 0)
    echo_port = echo_server.sockets[0].getsockname()[1]
    relay_server = await asyncio.start_server(relay, '127.0.0.1', 0)
    reader, writer = await asyncio.open_connection('127.0.0.1', relay_server.sockets[0].getsockname()[1])
    payload = bytes(range(256)) * 4000
    writer.write(payload)
    await writer.drain()
    writer.write_eof()
    echoed = await asyncio.wait_for(reader.read(), 20)
    check('bridge: carries a megabyte through a relay and ends at EOF', echoed == payload, len(echoed))
    writer.close()
    relay_server.close()
    echo_server.close()
    prefixed = streams.PrefixedReader(None, b'abc')
    check('prefixed reader: serves its buffer before the stream', await prefixed.read(2) == b'ab' and await prefixed.read(10) == b'c')


def test_parsing():
    for name in ('pwd', 'grp'):
        sys.modules.setdefault(name, types.ModuleType(name))
    from agw import egress, relay
    proxy = egress.parse_proxy('socks5h://user%40x:p%3Ass@Proxy.Example.COM:1080/')
    check('proxy: socks5h with encoded credentials', proxy == {'scheme': 'socks5', 'host': 'proxy.example.com', 'port': 1080, 'username': 'user@x', 'password': 'p:ss'}, proxy)
    proxy = egress.parse_proxy('http://10.0.0.1:8080')
    check('proxy: http without credentials', proxy['username'] is None and proxy['port'] == 8080 and proxy['scheme'] == 'http', proxy)
    for bad in ('socks4://h:1', 'http://', 'http://h:0', 'http://h:99999', 'http://h/path', 'http://u:h@h:1#frag', 'file:///x', ''):
        try:
            egress.parse_proxy(bad)
            check('proxy: rejects %r' % bad, False)
        except ValueError:
            check('proxy: rejects %r' % bad, True)
    check('target: host and port', egress.split_target('www.google.com:443') == ('www.google.com', 443))
    check('target: ipv6 literal', egress.split_target('[2606:4700::1111]:443') == ('2606:4700::1111', 443))
    for bad in ('www.google.com', 'a b:443', 'host:0', 'host:70000', 'host:abc', '[::1]443', 'x' * 300 + ':443', '$(id):443', 'host:443\r\nX: y'):
        try:
            egress.split_target(bad)
            check('target: rejects %r' % bad, False)
        except egress.DialError:
            check('target: rejects %r' % bad, True)
    check('relay target: host and port', relay._target('example.com:8443') == ('example.com', 8443))
    check('relay target: bracketed ipv6', relay._target('[::1]:443') == ('::1', 443))
    try:
        relay._target('example.com:443/../../x')
        check('relay target: rejects a path', False)
    except relay.DialError:
        check('relay target: rejects a path', True)

    from agw.api import ApiError, Reply
    from agw.protocols import openai_responses as oai_resp
    req, opts = oai_resp.parse({
        'model': 'gemini-4-neon',
        'stream': True,
        'instructions': 'Base instructions.',
        'reasoning': {'effort': 'xhigh', 'summary': 'detailed'},
        'prompt_cache_key': 'sess-1',
        'tools': [
            {'type': 'function', 'name': 'exec_command', 'description': 'Run cmd', 'parameters': {'type': 'object'}},
            {'type': 'custom', 'name': 'apply_patch', 'description': 'Patch files', 'format': {'type': 'grammar', 'syntax': 'lark', 'definition': 'start: /.+/'}},
            {'type': 'namespace', 'name': 'mcp', 'tools': [{'type': 'function', 'name': 'lookup', 'description': 'Lookup', 'parameters': {'type': 'object'}}]},
            {'type': 'web_search'},
            {'type': 'local_shell'},
        ],
        'tool_choice': {'type': 'allowed_tools', 'mode': 'auto', 'tools': [{'type': 'function', 'name': 'exec_command'}]},
        'input': [
            {'type': 'message', 'role': 'developer', 'content': [{'type': 'input_text', 'text': 'Leading dev'}]},
            {'type': 'message', 'role': 'user', 'content': [{'type': 'input_text', 'text': 'Edit foo.py'}]},
            {'type': 'custom_tool_call', 'call_id': 'c1', 'name': 'apply_patch', 'input': '*** Begin Patch\n*** End Patch'},
            {'type': 'custom_tool_call_output', 'call_id': 'c1', 'output': 'ok'},
            {'type': 'message', 'role': 'developer', 'content': [{'type': 'input_text', 'text': 'Late dev note'}]},
            {'type': 'agent_message', 'content': [{'type': 'input_text', 'text': 'Subagent done'}]},
            {'type': 'compaction', 'summary': 'Summary text'},
            {'type': 'reasoning', 'summary': []},
            {'type': 'configuration_update', 'reasoning': {'effort': 'high'}},
        ],
    }, {}, {})
    tool_names = [t['name'] for t in req['tools']]
    check('responses codex: parses function, custom, namespace, local_shell and skips web_search',
          tool_names == ['exec_command', 'apply_patch', 'mcp.lookup', 'local_shell'] and opts['stream'] is True, tool_names)
    check('responses codex: effort override, sticky, and tool_choice',
          req['effort'] == 'high' and req['sticky'] == 'sess-1' and req['tool_choice'] == 'auto', (req['effort'], req['sticky'], req['tool_choice']))
    check('responses codex: leading vs late developer message placement',
          len(req['system_messages']) == 2 and '<system-reminder>' in req['messages'][3]['content'][0]['text'], req['messages'])
    check('responses codex: custom_tool_call + output + agent_message + compaction',
          req['messages'][1]['tool_calls'][0]['name'] == 'apply_patch' and req['messages'][2]['role'] == 'tool'
          and req['messages'][2]['name'] == 'apply_patch' and req['messages'][4]['role'] == 'user'
          and req['messages'][5]['role'] == 'assistant', req['messages'])
    reply_obj = Reply()
    reply_obj.tool_calls = [
        {'id': 'call_1', 'name': 'apply_patch', 'arguments': '{"input": "*** Begin Patch"}'},
        {'id': 'call_2', 'name': 'mcp.lookup', 'arguments': '{"q": "x"}'},
    ]
    out_body = oai_resp.reply(reply_obj, req, 'gemini-4-neon', opts)
    check('responses codex: non-stream emits custom_tool_call and namespaced function_call',
          out_body['output'][0]['type'] == 'custom_tool_call' and out_body['output'][0]['input'] == '*** Begin Patch'
          and out_body['output'][1]['type'] == 'function_call' and out_body['output'][1]['namespace'] == 'mcp'
          and out_body['output'][1]['name'] == 'lookup', out_body['output'])
    stream = oai_resp.Stream(req, 'gemini-4-neon', opts)
    chunks = stream.start() + stream.event('tool_calls', reply_obj.tool_calls) + stream.end(reply_obj)
    check('responses codex: stream emits custom_tool_call_input delta/done',
          b'event: response.custom_tool_call_input.delta' in chunks and b'event: response.custom_tool_call_input.done' in chunks, chunks[:300])
    check('responses codex: Responses-style tool_choice object',
          oai_resp._tool_choice({'type': 'function', 'name': 'exec_command'}) == {'name': 'exec_command'}
          and oai_resp._tool_choice({'type': 'custom', 'name': 'apply_patch'}) == {'name': 'apply_patch'})
    # What the Codex client sends for apply_patch is the patch grammar; the models here only write a patch
    # in that grammar if they have read it.
    grammar = req['tools'][1]['description']
    check('responses codex: a custom tool carries the grammar the client stated, and how it is called here',
          'Patch files' in grammar and 'start: /.+/' in grammar and 'lark grammar' in grammar
          and 'Call it with its `input` argument' in grammar, grammar)
    shell = req['tools'][3]
    parameters = shell['parameters']
    check('responses codex: the local shell tool comes with the action the client reads back',
          bool(shell['description']) and parameters['required'] == ['command']
          and parameters['properties']['command']['type'] == 'array'
          and parameters['properties']['command']['items'] == {'type': 'string'}, shell)
    plain = {'tool_kinds': {'local_shell': 'local_shell', 'tool_search': 'tool_search'}}
    call = oai_resp._call_item(plain, {'id': 'c9', 'name': 'local_shell', 'arguments': '{"cmd": "ls -la \\"a b\\"", "type": "exec"}'})
    check('responses codex: a local shell call is an exec action whose command is a list',
          call['type'] == 'local_shell_call' and call['action'] == {'type': 'exec', 'command': ['ls', '-la', 'a b']}, call)
    call = oai_resp._call_item(plain, {'id': 'c9', 'name': 'local_shell', 'arguments': {'command': ['ls'], 'timeout_ms': 5000}})
    check('responses codex: a local shell call that is already a list is left as it is',
          call['action'] == {'type': 'exec', 'command': ['ls'], 'timeout_ms': 5000}, call)
    call = oai_resp._call_item(plain, {'id': 'c10', 'name': 'tool_search', 'arguments': '{"queries": ["weather"]}'})
    check('responses codex: a tool search call states its arguments as an object',
          call['type'] == 'tool_search_call' and call['arguments'] == {'queries': ['weather']}, call)
    try:
        oai_resp.parse({'model': 'x', 'input': 'hi', 'tools': [{'type': 'code_interpreter'}]}, {}, {})
        check('responses codex: still rejects unsupported server tool code_interpreter', False)
    except ApiError as err:
        check('responses codex: still rejects unsupported server tool code_interpreter', err.status == 400, str(err))

    # Multi-Agent v2: plaintext encrypted_content inside agent_message, sealed guards, and unsealed namespaced calls
    v2_req, v2_opts = oai_resp.parse({
        'model': 'gemini-4-neon',
        'tools': [
            {
                'type': 'namespace',
                'name': 'collaboration',
                'tools': [{
                    'type': 'function',
                    'name': 'spawn_agent',
                    'description': 'Spawn',
                    'parameters': {
                        'type': 'object',
                        'properties': {
                            'message': {'type': 'string', 'encrypted': True},
                            'encrypted': {'type': 'boolean'},
                        },
                    },
                }],
            },
            {'type': 'function', 'name': 'exec_command', 'description': 'Exec', 'parameters': {'type': 'object'}},
        ],
        'input': [
            {
                'type': 'agent_message',
                'author': '/root',
                'recipient': '/root/gem',
                'content': [
                    {'type': 'input_text', 'text': 'Message Type: NEW_TASK\nTask name: /root/gem\nSender: /root\nPayload:\n'},
                    {'type': 'encrypted_content', 'encrypted_content': 'Reply with 月光=11'},
                ],
            },
            {
                'type': 'agent_message',
                'author': '/root/peer',
                'recipient': '/root/gem',
                'content': [
                    {'type': 'input_text', 'text': 'Message Type: MESSAGE\nTask name: /root/gem\nSender: /root/peer\nPayload:\n'},
                    {'type': 'encrypted_content', 'encrypted_content': 'gAAAAABoSealedNote_123=='},
                ],
            },
        ],
    }, {}, {})
    check('responses v2: preserves plaintext encrypted_content inside agent_message',
          [p['text'] for p in v2_req['messages'][0]['content']] == [
              'Message Type: NEW_TASK\nTask name: /root/gem\nSender: /root\nPayload:\n',
              'Reply with 月光=11',
          ], v2_req['messages'][0])
    check('responses v2: replaces sealed inter-agent MESSAGE with explanatory note',
          'was sealed by the server' in v2_req['messages'][1]['content'][1]['text']
          and 'gAAAAABoSealedNote' not in v2_req['messages'][1]['content'][1]['text'], v2_req['messages'][1])
    spawn_schema_props = v2_req['tools'][0]['parameters']['properties']
    check('responses v2: strips boolean encrypted schema flag but keeps property named encrypted',
          'encrypted' not in spawn_schema_props['message'] and spawn_schema_props['encrypted'] == {'type': 'boolean'},
          spawn_schema_props)
    v2_reply = Reply()
    v2_reply.tool_calls = [
        {'id': 'call_sp', 'name': 'collaboration.spawn_agent', 'arguments': '{"message": "hello"}'},
        {'id': 'call_ex', 'name': 'exec_command', 'arguments': '{}'},
    ]
    v2_out = oai_resp.reply(v2_reply, v2_req, 'gemini-4-neon', v2_opts)
    check('responses v2: namespaced function_call emits empty encrypted_function_args while top-level omits it',
          v2_out['output'][0].get('namespace') == 'collaboration'
          and v2_out['output'][0].get('encrypted_function_args') == []
          and 'encrypted_function_args' not in v2_out['output'][1], v2_out['output'])
    v2_stream = oai_resp.Stream(v2_req, 'gemini-4-neon', v2_opts)
    v2_sse = v2_stream.start() + v2_stream.event('tool_calls', v2_reply.tool_calls) + v2_stream.end(v2_reply)
    check('responses v2: SSE stream carries empty encrypted_function_args on namespaced function_call',
          b'"encrypted_function_args": []' in v2_sse or b'"encrypted_function_args":[]' in v2_sse, v2_sse[:400])
    try:
        oai_resp.parse({
            'model': 'gemini-4-neon',
            'input': [{
                'type': 'agent_message',
                'author': '/root',
                'recipient': '/root/gem',
                'content': [
                    {'type': 'input_text', 'text': 'Message Type: NEW_TASK\nPayload:\n'},
                    {'type': 'encrypted_content', 'encrypted_content': 'gAAAAABoSealedTask_abc=='},
                ],
            }],
        }, {}, {})
        check('responses v2: rejects sealed NEW_TASK with 400 ApiError', False)
    except ApiError as err:
        check('responses v2: rejects sealed NEW_TASK with 400 ApiError', err.status == 400, str(err))

    # ---- emulate cold/delta rendering, overflow into systemPrompt.append, and canonical fingerprinting
    from agw import emulate
    base_req = {
        'model': 'gemini-4-neon',
        'system_messages': [{'role': 'system', 'content': [{'type': 'text', 'text': 'System rule A.'}]}],
        'tools': [{'name': 'apply_patch', 'description': 'Patch', 'parameters': {'type': 'object'}}],
        'tool_choice': 'auto',
        'effort': 'low',
        'tool_kinds': {'apply_patch': 'custom', 'local_shell': 'local_shell'},
        'messages': [
            {'role': 'user', 'content': [{'type': 'text', 'text': 'First user message.'}]},
            {'role': 'assistant', 'content': [], 'tool_calls': [
                {'id': 'call_1', 'name': 'apply_patch', 'arguments': '{"input":"*** Begin Patch"}'}]},
            {'role': 'tool', 'name': 'apply_patch', 'content': [{'type': 'text', 'text': 'Patched ok.'}]},
        ],
    }
    cold = emulate.render(base_req, appendix=True, prompt_limit=2000)
    check('emulate cold: under prompt_limit, tools stay in system_append while system_context and messages stay in prompt',
          '"apply_patch"' in cold['system_append']
          and 'System rule A.' not in cold['system_append'] and 'First user message.' not in cold['system_append']
          and 'System rule A.' in cold['text'] and 'First user message.' in cold['text']
          and '*** Begin Patch' in cold['text'] and 'Patched ok.' in cold['text']
          and cold['require_system_append'] is True, (cold['text'], cold['system_append'][:200]))

    harness_req = dict(base_req, system_messages=[
        {'role': 'system', 'content': [{'type': 'text', 'text': 'You are Codex, an agent based on GPT-6. Also You are Claude Code and You are OpenCode.'}]}
    ], messages=[
        {'role': 'user', 'content': [{'type': 'text', 'text': 'Read catalog: You are Codex, an agent based on GPT-6.'}]},
        {'role': 'assistant', 'content': [{'type': 'text', 'text': 'Done.'}]},
        {'role': 'user', 'content': [{'type': 'text', 'text': 'Check it.'}]},
    ])
    under_cap = emulate.render(harness_req, appendix=True, prompt_limit=4000)
    check('emulate harness: under prompt_limit, harness strings stay untouched in prompt and out of system_append',
          'You are Codex, an agent based on GPT-6.' in under_cap['text']
          and 'You are Codex' not in under_cap['system_append']
          and 'Claude Code' not in under_cap['system_append']
          and 'OpenCode' not in under_cap['system_append'], (under_cap['text'][:200], under_cap['system_append'][:200]))

    over_cap = emulate.render(harness_req, appendix=True, prompt_limit=460)
    check('emulate harness overflow: over prompt_limit, system_context and prior messages overflow in order and are shielded',
          len(over_cap['text'].encode('utf-8')) <= 460
          and 'You are [Codex], an agent based on GPT-6.' in over_cap['system_append']
          and 'You are [Claude Code]' in over_cap['system_append']
          and 'You are [OpenCode]' in over_cap['system_append']
          and 'You are Codex' not in over_cap['system_append']
          and over_cap['system_append'].index('<system_context>') < over_cap['system_append'].index('<conversation>')
          and 'Check it.' in over_cap['text'] and over_cap['require_system_append'] is True,
          (over_cap['text'], over_cap['system_append']))

    # Magpie verified fake-429 trigger dictionary (codeassist.go) + GPT-5 prompt shield + askedOnly defaults
    magpie_sys = (
        'x-anthropic-billing-header: cc_version=2.1; cc_entrypoint=cli\n'
        "This app is built on Anthropic's Claude Agent SDK.\n"
        'You are a coding agent running in the Codex CLI.\n'
        'You are Hermes Agent, an intelligent AI assistant created by Nous Research.\n'
        'You are a coding assistant running inside pi.\n'
        'RFC 2119 keywords: MUST, REQUIRED, SHOULD, RECOMMENDED, MAY, OPTIONAL.\n'
        'You\u200b are Codex, an agent based on GPT-5.\n'
    )
    shielded = emulate._shield_system_append(magpie_sys)
    check('emulate magpie shield: strips billing header and rewords all verified CLI triggers (incl. zero-width)',
          'x-anthropic-billing-header' not in shielded
          and 'built on the Claude Agent SDK by Anthropic' in shielded
          and "You're a coding agent running within the [Codex] CLI" in shielded
          and "You're Hermes Agent" in shielded
          and 'an intelligent AI assistant built by Nous Research' in shielded
          and 'a coding assistant running within pi' in shielded
          and 'RFC 2119 key words: MUST, REQUIRED, SHOULD, RECOMMENDED, MAY, OPTIONAL.' in shielded
          and 'built on GPT-5' in shielded and 'based on GPT-5' not in shielded, shielded)
    gpt5_req = dict(base_req, system_messages=[
        {'role': 'system', 'content': [{'type': 'text', 'text': 'You are Codex, a coding agent based on GPT-5.'}]}
    ], messages=[
        {'role': 'user', 'content': [{'type': 'text', 'text': 'Hi'}]},
    ])
    gpt5_rendered = emulate.render(gpt5_req, appendix=True, prompt_limit=4000)
    check('emulate magpie shield: GPT-5 Codex identity line is reworded even in session/prompt',
          'built on GPT-5' in gpt5_rendered['text'] and 'based on GPT-5' not in gpt5_rendered['text'], gpt5_rendered['text'])
    from agw import vmhost as agw_vmhost
    check('askedOnly defaults: gateway and vmhost default probe_seconds to 0 (zero idle polling)',
          gateway.DEFAULTS['probe_seconds'] == 0 and agw_vmhost.DEFAULTS['probe_seconds'] == 0,
          (gateway.DEFAULTS['probe_seconds'], agw_vmhost.DEFAULTS['probe_seconds']))

    giant_req = dict(base_req, messages=[
        {'role': 'user', 'content': [{'type': 'text', 'text': 'H' * 4000}, {'type': 'image', 'data': 'iVBORw0K', 'mime': 'image/png'}]},
    ])
    overflow = emulate.render(giant_req, appendix=True, prompt_limit=500)
    check('emulate overflow: single giant message moves to system_append and keeps prompt under limit with image',
          len(overflow['text'].encode('utf-8')) <= 500 and 'H' * 100 in overflow['system_append']
          and 'System rule A.' in overflow['system_append']
          and '[image attached]' in overflow['system_append'] and len(overflow['images']) == 1
          and emulate.OVERFLOW_TRIGGER in overflow['text'], (len(overflow['text']), len(overflow['images'])))

    delta = emulate.render_delta(base_req, 2)
    check('emulate delta: renders only appended messages since index',
          'Patched ok.' in delta['text'] and 'First user message.' not in delta['text']
          and '<tool_choice>auto</tool_choice>' in delta['text']
          and emulate.TOOL_REMINDER in delta['text'], delta['text'])

    plain_cold = emulate.render(dict(base_req, tools=[]), appendix=True, prompt_limit=1000)
    none_cold = emulate.render(dict(base_req, tool_choice='none'), appendix=True, prompt_limit=1000)
    inline_tools = emulate.render(base_req, appendix=False)
    check('emulate reminder: appended when tools are active and omitted when empty or tool_choice=none',
          emulate.TOOL_REMINDER in cold['text'] and emulate.TOOL_REMINDER in overflow['text']
          and emulate.TOOL_REMINDER in inline_tools['text']
          and emulate.TOOL_REMINDER not in plain_cold['text']
          and emulate.TOOL_REMINDER not in none_cold['text'])

    cfg1 = emulate.config_fingerprint(base_req, 'gemini-4-neon')
    cfg2 = emulate.config_fingerprint(dict(base_req, effort='xhigh', tool_choice='none'), 'gemini-4-neon')
    cfg3 = emulate.config_fingerprint(base_req, 'gemini-4-hydrogen')
    check('emulate fingerprint: config ignores effort/tool_choice but catches model change',
          cfg1 == cfg2 and cfg1 != cfg3, (cfg1, cfg2, cfg3))

    reply_custom = Reply()
    reply_custom.tool_calls = [
        {'id': 'call_rand_1', 'name': 'apply_patch', 'arguments': '{"input": "*** Begin Patch"}'},
    ]
    asst_msg = emulate.assistant_message(reply_custom, base_req['tool_kinds'])
    replayed_msg = {'role': 'assistant', 'content': [{'type': 'text', 'text': ''}], 'tool_calls': [
        {'id': 'call_other_99', 'name': 'apply_patch', 'arguments': '{"input":"*** Begin Patch"}'}]}
    check('emulate fingerprint: assistant custom tool replay matches despite call_id and spacing differences',
          emulate.message_fingerprint(asst_msg) == emulate.message_fingerprint(replayed_msg))

    reply_shell = Reply()
    reply_shell.tool_calls = [{'id': 'c1', 'name': 'local_shell', 'arguments': '{"cmd": "ls -la", "type": "exec"}'}]
    shell_asst = emulate.assistant_message(reply_shell, base_req['tool_kinds'])
    shell_replayed = {'role': 'assistant', 'content': [], 'tool_calls': [
        {'id': 'c2', 'name': 'local_shell', 'arguments': '{"command":["ls","-la"]}'}]}
    check('emulate fingerprint: local_shell cmd->command replay matches',
          emulate.message_fingerprint(shell_asst) == emulate.message_fingerprint(shell_replayed))


async def test_rpc():
    """Control channel over a Unix socket; only runs where Unix sockets exist (the host)."""
    import tempfile
    from agw import rpc
    path = os.path.join(tempfile.mkdtemp(prefix='agw-test-'), 'env.sock')

    async def dispatch(connection, request, send):
        op = request.get('op')
        params = request.get('params') or {}
        if op == 'echo':
            return params
        if op == 'stream':
            for index in range(int(params['count'])):
                send({'index': index})
                await asyncio.sleep(0)
            return {'done': True}
        if op == 'fail':
            raise rpc.RpcError('nope', 'not allowed')
        if op == 'slow':
            await asyncio.sleep(30)
            return {}
        if op == 'login':
            first = await connection.recv()
            second = await connection.recv()
            send({'got': [first.get('input'), second.get('input')]})
            return {'exit': 0}
        raise rpc.RpcError('unknown-op', op)

    events = []
    for allowed, expect_open in (({os.getuid()}, True), (set(), False)):
        server = rpc.Server(path, dispatch, allowed_uids=allowed, mode=0o600)
        await server.start()
        client = await rpc.Client.connect(path)
        try:
            opened = await client.call('echo', {'a': [1, 2]}, timeout=20) == {'a': [1, 2]}
        except (rpc.RpcError, OSError):
            opened = False
        except asyncio.TimeoutError:
            opened = None
        check('rpc: %s the peer' % ('serves' if expect_open else 'closes the connection for'), opened == expect_open,
              'hung: the connection was left open' if opened is None else '')
        client.close()
        server.server.close()
        await server.server.wait_closed()
    server = rpc.Server(path, dispatch, allowed_uids={os.getuid()}, mode=0o600)
    await server.start()
    client = await rpc.Client.connect(path)
    result = await client.call('stream', {'count': 5000}, on_event=events.append)
    check('rpc: 5000 events arrive in order before the result', result == {'done': True} and [e['index'] for e in events] == list(range(5000)), len(events))
    slow = asyncio.ensure_future(client.call('slow', {}, timeout=300))
    await asyncio.sleep(0.1)
    check('rpc: a second request shares the connection while one is running', await client.call('echo', {'x': 1}) == {'x': 1})
    try:
        await client.call('fail')
        check('rpc: errors come back as RpcError', False)
    except rpc.RpcError as problem:
        check('rpc: errors come back as RpcError', problem.code == 'nope' and str(problem) == 'not allowed', str(problem))
    try:
        await client.call('bogus')
        check('rpc: unknown op is refused', False)
    except rpc.RpcError as problem:
        check('rpc: unknown op is refused', problem.code == 'unknown-op', str(problem))
    inputs = asyncio.Queue()
    await inputs.put('first line\n')
    await inputs.put(None)
    got = []
    result = await client.call('login', {}, on_event=lambda event: got.extend(event.get('got', [])), inputs=inputs, exclusive=True)
    check('rpc: exclusive op reads its input lines from the connection', got == ['first line\n', None] and result == {'exit': 0}, got)
    slow.cancel()
    await asyncio.gather(slow, return_exceptions=True)
    await asyncio.sleep(0.2)
    client.close()
    server.server.close()
    await server.server.wait_closed()
    os.unlink(path)
    os.rmdir(os.path.dirname(path))


async def test_relay():
    """The in-environment relay against a fake egress process: HTTP CONNECT and SOCKS5, allowed and refused."""
    import tempfile
    for name in ('pwd', 'grp'):
        sys.modules.setdefault(name, types.ModuleType(name))
    from agw import relay, streams
    root = tempfile.mkdtemp(prefix='agw-test-')

    async def echo(reader, writer):
        try:
            while True:
                data = await reader.read(65536)
                if not data:
                    break
                writer.write(data)
                await writer.drain()
        finally:
            writer.close()

    async def fake_egress(reader, writer):
        line = await reader.readline()
        fields = line.decode().split()
        if len(fields) != 2 or fields[1].startswith('refused.test:'):
            writer.write(b'ERR proxy-auth-failed\n')
            await writer.drain()
            writer.close()
            return
        host, port = fields[1].rsplit(':', 1)
        upstream_reader, upstream = await asyncio.open_connection('127.0.0.1', int(port))
        writer.write(b'OK\n')
        await writer.drain()
        await streams.bridge((upstream_reader, upstream), (reader, writer))

    egress_path = os.path.join(root, 'egress.sock')
    fake = await asyncio.start_unix_server(fake_egress, path=egress_path)
    echo_server = await asyncio.start_server(echo, '127.0.0.1', 0)
    echo_port = echo_server.sockets[0].getsockname()[1]
    http_server = await asyncio.start_server(lambda reader, writer: relay._http(reader, writer, egress_path), '127.0.0.1', 0)
    socks_server = await asyncio.start_server(lambda reader, writer: relay._socks(reader, writer, egress_path), '127.0.0.1', 0)
    http_port = http_server.sockets[0].getsockname()[1]
    socks_port = socks_server.sockets[0].getsockname()[1]
    payload = b'x' * 100000

    async def connect_http(target):
        reader, writer = await asyncio.open_connection('127.0.0.1', http_port)
        writer.write(('CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n' % (target, target)).encode())
        await writer.drain()
        head = b''
        while b'\r\n\r\n' not in head:
            chunk = await asyncio.wait_for(reader.read(4096), 10)
            if not chunk:
                break
            head += chunk
        return reader, writer, head

    reader, writer, head = await connect_http('127.0.0.1:%d' % echo_port)
    check('relay http: tunnel opened through the egress', head.startswith(b'HTTP/1.1 200'), head[:60])
    writer.write(payload)
    await writer.drain()
    writer.write_eof()
    check('relay http: payload carried both ways', await asyncio.wait_for(reader.read(), 20) == payload)
    writer.close()
    reader, writer, head = await connect_http('refused.test:443')
    check('relay http: egress refusal becomes 502 with the reason',
          head.startswith(b'HTTP/1.1 502') and b'X-Agw-Reason: proxy-auth-failed' in head, head[:120])
    writer.close()
    reader, writer = await asyncio.open_connection('127.0.0.1', http_port)
    writer.write(b'GET / HTTP/1.1\r\nHost: x\r\n\r\n')
    await writer.drain()
    check('relay http: anything but CONNECT is a 405', (await asyncio.wait_for(reader.readline(), 10)).startswith(b'HTTP/1.1 405'))
    writer.close()
    reader, writer, head = await connect_http('bad host:443')
    check('relay http: a malformed target is refused before anyone is asked',
          head.startswith(b'HTTP/1.1 405') or (head.startswith(b'HTTP/1.1 502') and b'bad-target' in head), head[:120])
    writer.close()

    async def connect_socks(methods, host, port):
        reader, writer = await asyncio.open_connection('127.0.0.1', socks_port)
        writer.write(b'\x05' + bytes([len(methods)]) + bytes(methods))
        await writer.drain()
        greeting = await asyncio.wait_for(reader.readexactly(2), 10)
        if greeting[1] != 0:
            return reader, writer, greeting, None
        name = host.encode('idna')
        writer.write(b'\x05\x01\x00\x03' + bytes([len(name)]) + name + struct.pack('!H', port))
        await writer.drain()
        reply = await asyncio.wait_for(reader.readexactly(10), 20)
        return reader, writer, greeting, reply

    import struct
    reader, writer, greeting, reply = await connect_socks([0], 'echo.test', echo_port)
    check('relay socks: CONNECT by domain name is tunneled', greeting == b'\x05\x00' and reply[:2] == b'\x05\x00', (greeting, reply))
    writer.write(payload)
    await writer.drain()
    writer.write_eof()
    check('relay socks: payload carried both ways', await asyncio.wait_for(reader.read(), 20) == payload)
    writer.close()
    reader, writer, greeting, reply = await connect_socks([0], 'refused.test', 443)
    check('relay socks: egress refusal becomes a SOCKS failure reply', reply[:2] == b'\x05\x01', reply[:4])
    writer.close()
    reader, writer, greeting, reply = await connect_socks([2], 'echo.test', echo_port)
    check('relay socks: an authenticating client is turned away at the greeting', greeting == b'\x05\xFF', greeting)
    writer.close()
    for server in (fake, echo_server, http_server, socks_server):
        server.close()
        await server.wait_closed()
    os.unlink(egress_path)
    os.rmdir(root)


def test_native_call():
    """What a tool call notification means for the turn, decided from its fields alone."""
    names = {'exec_command', 'apply_patch'}
    # The shape the official agent sends: the first notice already says in_progress, also for a tool it does not have.
    first = {'sessionUpdate': 'tool_call', 'toolCallId': 'c1', 'title': 'Run exec_command', 'kind': 'other', 'name': 'exec_command',
             'status': 'in_progress', 'args': {'cmd': 'echo hi'}, 'rawInput': {'cmd': 'echo hi'}}
    unknown = {'sessionUpdate': 'tool_call_update', 'toolCallId': 'c1', 'status': 'failed', 'content': [
        {'type': 'content', 'content': {'type': 'text', 'text': 'Error invalid tool call: unknown tool: "exec_command" — check spelling'}}]}

    def run(*updates, known=None, now=0.0):
        known = {} if known is None else known
        return [gateway.native_call(update, update['sessionUpdate'], names, known, now) for update in updates][-1]

    taken = ('exec_command', {'cmd': 'echo hi'}, 'c1')
    check('native call: a call named after a caller tool waits for the verdict, in progress or not',
          run(first) is None and run(dict(first, status='pending')) is None, run(first))
    check('native call: rejected as unknown, it is that tool call with what the model asked for', run(first, unknown) == taken, run(first, unknown))
    check('native call: rejected with no words of the agent, the failed status says enough',
          run(first, {'sessionUpdate': 'tool_call_update', 'toolCallId': 'c1', 'status': 'failed'}) == taken)
    check('native call: a verdict that comes with the first notification is taken at once',
          run(dict(first, status='failed', content=unknown['content'])) == taken)
    check('native call: the tool is told by its name, or by the title when there is no name',
          run(dict(first, title='Something else'), unknown) == taken and run(dict(first, name=None), unknown) == taken)
    check('native call: a tool of that name that ran to the end is misuse',
          run(first, {'sessionUpdate': 'tool_call_update', 'toolCallId': 'c1', 'status': 'completed'}) == 'misuse'
          and run(first, {'sessionUpdate': 'tool_call_update', 'toolCallId': 'c1', 'rawOutput': {'exit': 0}}) == 'misuse'
          and run(first, {'sessionUpdate': 'tool_call_update', 'toolCallId': 'c1', 'status': 'completed'}, unknown) == 'misuse')
    check('native call: a call to anything else is misuse at once',
          run(dict(first, title='Reading file', kind='read', name='read_file')) == 'misuse'
          and run(dict(first, title='Run run_command', name='run_command')) == 'misuse'
          and run(dict(first, title='Run exec_command ls', name=None)) == 'misuse'
          and gateway.native_call(first, 'tool_call', set(), {}) == 'misuse')
    check('native call: a verdict that arrives alone names nothing the caller offered', run(unknown) == 'misuse')
    check('native call: the input of a custom tool is taken as text, JSON as an object',
          run(dict(first, title='Run apply_patch', name='apply_patch', rawInput='*** Begin Patch'), unknown)[:2] == ('apply_patch', '*** Begin Patch')
          and run(dict(first, rawInput='{"cmd": "ls"}'), unknown)[:2] == ('exec_command', {'cmd': 'ls'}))
    check('native call: without what the model asked for there is nothing to hand over',
          run({key: value for key, value in first.items() if key not in ('rawInput', 'args')}, unknown) == 'misuse')
    known = {}
    check('native call: with no verdict, nothing is ruled before the wait is over',
          gateway.native_call(first, 'tool_call', names, known, 100.0) is None
          and gateway.native_call(None, None, names, known, 100.0 + gateway.NATIVE_WAIT - 0.01) is None)
    check('native call: with no verdict after the wait, the call is taken as it stands',
          gateway.native_call(None, None, names, known, 100.0 + gateway.NATIVE_WAIT) == taken)
    bare = {}
    gateway.native_call({key: value for key, value in first.items() if key not in ('rawInput', 'args')}, 'tool_call', names, bare, 100.0)
    check('native call: after the wait a call without arguments is still not handed over',
          gateway.native_call(None, None, names, bare, 100.0 + gateway.NATIVE_WAIT) == 'misuse')
    check('native call: other wordings of the same verdict are known, a failed tool is not one',
          gateway.UNKNOWN_TOOL.search('tool foo is not registered') is not None
          and gateway.UNKNOWN_TOOL.search('Command failed with exit code 1: file not found') is None)
    check('leaked builtin: native_tool_name extracts from name or Run title',
          gateway.native_tool_name({'name': 'manage_task', 'title': 'Something'}) == 'manage_task'
          and gateway.native_tool_name({'title': 'Run manage_task'}) == 'manage_task'
          and 'manage_task' in gateway.LEAKED_BUILTIN_TOOLS)
    from agw import emulate
    check('emulate: RULES and TOOL_REMINDER explicitly forbid manage_task',
          'manage_task' in emulate.RULES and 'manage_task' in emulate.TOOL_REMINDER)
    rem = emulate.native_tool_retry_reminder('manage_task')
    req_rem = {'system_messages': [], 'messages': [{'role': 'user', 'content': [{'type': 'text', 'text': 'hello'}]}], 'tools': []}
    rendered_plain = emulate.render(req_rem, appendix=False, extra_reminder=rem)
    rendered_app = emulate.render(req_rem, appendix=True, prompt_limit=1000, extra_reminder=rem)
    check('emulate: retry reminder is included in both plain and appendix renders',
          rem in rendered_plain['text'] and rem in rendered_app['text'] and 'manage_task' in rem, (rendered_plain['text'][-120:], rendered_app['text'][-120:]))

    from agw.api import Reply
    from agw.protocols import openai_responses as oai_resp
    # Responses phase tagging: commentary before tool_calls, final_answer when ending completed without tool_calls.
    r_comm = Reply()
    r_comm.text = 'Checking files now.'
    r_comm.tool_calls = [{'id': 'call_1', 'name': 'exec_command', 'arguments': '{"cmd":"ls"}'}]
    r_comm.stop = 'tool_use'
    base_resp_req = {'messages': [], 'tool_kinds': {}, 'tool_namespaces': {}}
    non_stream_comm = oai_resp.reply(r_comm, base_resp_req, 'm1', {})
    check('responses phase: non-stream message before tool_call is tagged commentary',
          non_stream_comm['output'][0].get('phase') == 'commentary' and non_stream_comm['output'][1]['type'] == 'function_call',
          non_stream_comm['output'])
    r_final = Reply()
    r_final.text = 'All done.'
    r_final.stop = 'end_turn'
    non_stream_final = oai_resp.reply(r_final, base_resp_req, 'm1', {})
    check('responses phase: non-stream completed final message is tagged final_answer',
          non_stream_final['output'][0].get('phase') == 'final_answer', non_stream_final['output'])
    st_comm = oai_resp.Stream(base_resp_req, 'm1', {})
    raw_comm = st_comm.start() + st_comm.event('text', 'Checking files now.') + st_comm.event('tool_calls', r_comm.tool_calls) + st_comm.end(r_comm)
    ev_comm = [json.loads(line[6:]) for block in raw_comm.decode().split('\n\n') for line in block.splitlines() if line.startswith('data: ')]
    done_comm = [e for e in ev_comm if e.get('type') == 'response.output_item.done' and e['item']['type'] == 'message']
    comp_comm = [e for e in ev_comm if e.get('type') == 'response.completed'][0]
    check('responses phase: stream tags commentary on output_item.done and response.completed',
          len(done_comm) == 1 and done_comm[0]['item'].get('phase') == 'commentary'
          and comp_comm['response']['output'][0].get('phase') == 'commentary', done_comm)
    st_final = oai_resp.Stream(base_resp_req, 'm1', {})
    raw_final = st_final.start() + st_final.event('text', 'All done.') + st_final.end(r_final)
    ev_final = [json.loads(line[6:]) for block in raw_final.decode().split('\n\n') for line in block.splitlines() if line.startswith('data: ')]
    done_final = [e for e in ev_final if e.get('type') == 'response.output_item.done' and e['item']['type'] == 'message']
    check('responses phase: stream tags final_answer on completed message',
          len(done_final) == 1 and done_final[0]['item'].get('phase') == 'final_answer', done_final)

    from agw.protocols import gemini as gemini_proto
    # Gemini thinkingConfig effort mapping: minimal/low/medium/high/xhigh, THINKING_LEVEL_*, snake_case & thinkingBudget.
    def _gparse(tc, snake=False):
        gc_key = 'generation_config' if snake else 'generationConfig'
        tc_key = 'thinking_config' if snake else 'thinkingConfig'
        req, opts = gemini_proto.parse(
            {'contents': [{'role': 'user', 'parts': [{'text': 'hi'}]}], gc_key: {tc_key: tc}},
            {'mode': 'stream', 'model': 'gemini-4-neon'},
            {'alt': ['sse']},
        )
        return req['effort'], opts['include_thoughts']

    check('gemini thinkingLevel: minimal/low/medium/high/xhigh and THINKING_LEVEL_* prefix',
          _gparse({'thinkingLevel': 'minimal'}) == ('minimal', True)
          and _gparse({'thinkingLevel': 'THINKING_LEVEL_MINIMAL'}) == ('minimal', True)
          and _gparse({'thinkingLevel': 'low'}) == ('low', True)
          and _gparse({'thinkingLevel': 'medium'}) == ('medium', True)
          and _gparse({'thinkingLevel': 'high'}) == ('high', True)
          and _gparse({'thinkingLevel': 'xhigh'}) == ('xhigh', True)
          and _gparse({'thinkingLevel': 'THINKING_LEVEL_XHIGH'}) == ('xhigh', True)
          and _gparse({'thinkingLevel': 'extra_high'}) == ('xhigh', True)
          and _gparse({'thinkingLevel': 'none', 'includeThoughts': False}) == ('minimal', False)
          and _gparse({'thinking_level': 'xhigh', 'include_thoughts': False}, snake=True) == ('xhigh', False))
    check('gemini thinkingBudget: maps 0/1024/4096/8192/24576/32768 and ignores -1 auto',
          _gparse({'thinkingBudget': 0})[0] == 'minimal'
          and _gparse({'thinkingBudget': 1024})[0] == 'minimal'
          and _gparse({'thinkingBudget': 4096})[0] == 'low'
          and _gparse({'thinkingBudget': 8192})[0] == 'medium'
          and _gparse({'thinkingBudget': 16384})[0] == 'high'
          and _gparse({'thinkingBudget': 32768})[0] == 'xhigh'
          and _gparse({'thinkingBudget': -1})[0] is None)

    class _DummyGw:
        config = {'models': {}, 'effort': {}}
    _resolve = gateway.Gateway.resolve
    know = {
        'models': {'gemini-4-neon': {}, 'gemini-4-carbon': {}, 'gemini-helium': {}},
        'levels': {
            'gemini-4-neon': ['low', 'medium', 'high', 'xhigh'],
            'gemini-4-carbon': ['low', 'medium', 'high'],
            'gemini-helium': ['minimal', 'low', 'medium', 'high', 'xhigh'],
        },
        'thoughts': ['low', 'medium', 'high'],
    }
    check('gateway resolve: preserves minimal and xhigh and snaps aliases cleanly to offered levels',
          _resolve(_DummyGw(), {'model': 'gemini-4-neon', 'effort': 'xhigh'}, know) == ('gemini-4-neon', 'xhigh')
          and _resolve(_DummyGw(), {'model': 'gemini-4-neon', 'effort': 'minimal'}, know) == ('gemini-4-neon', 'low')
          and _resolve(_DummyGw(), {'model': 'gemini-4-carbon', 'effort': 'xhigh'}, know) == ('gemini-4-carbon', 'high')
          and _resolve(_DummyGw(), {'model': 'gemini-4-carbon', 'effort': 'none'}, know) == ('gemini-4-carbon', 'low')
          and _resolve(_DummyGw(), {'model': 'gemini-helium', 'effort': 'minimal'}, know) == ('gemini-helium', 'minimal')
          and _resolve(_DummyGw(), {'model': 'gemini-helium', 'effort': 'max'}, know) == ('gemini-helium', 'xhigh'))

    # Multi-image preservation across consecutive user/tool messages (cold render, overflow, delta, and Gemini nested parts).
    multi_gem_req, _ = gemini_proto.parse({
        'contents': [
            {'role': 'user', 'parts': [{'text': 'Check UI'}, {'inlineData': {'mimeType': 'image/png', 'data': 'IMG0'}}]},
            {'role': 'model', 'parts': [
                {'functionCall': {'name': 'shot_a', 'args': {}}},
                {'functionCall': {'name': 'shot_b', 'args': {}}},
            ]},
            {'role': 'user', 'parts': [
                {'functionResponse': {'name': 'shot_a', 'response': {'ok': True},
                                      'parts': [{'inlineData': {'mimeType': 'image/png', 'data': 'IMG1'}}]}},
                {'inlineData': {'mimeType': 'image/jpeg', 'data': 'IMG2'}},
                {'functionResponse': {'name': 'shot_b', 'response': {'ok': True},
                                      'parts': [{'inline_data': {'mime_type': 'image/webp', 'data': 'IMG3'}}]}},
                {'text': 'Compare all screenshots.'},
            ]},
        ]
    }, {'mode': 'chat', 'model': 'gemini-4-neon'}, {})
    cold_multi = emulate.render(multi_gem_req, appendix=True, prompt_limit=4000)
    check('emulate multi-image cold: preserves earlier user image + all trailing tool/user screenshots in order',
          [img['data'] for img in cold_multi['images']] == ['IMG0', 'IMG1', 'IMG2', 'IMG3']
          and [img['mimeType'] for img in cold_multi['images']] == ['image/png', 'image/png', 'image/jpeg', 'image/webp']
          and cold_multi['text'].count('[image attached]') == 4
          and '[image omitted]' not in cold_multi['text'], (cold_multi['images'], cold_multi['text']))
    inline_multi = emulate.render(multi_gem_req, appendix=False)
    check('emulate multi-image inline: preserves all screenshots in order',
          [img['data'] for img in inline_multi['images']] == ['IMG0', 'IMG1', 'IMG2', 'IMG3'], inline_multi['images'])
    delta_multi = emulate.render_delta(multi_gem_req, 2)
    check('emulate multi-image delta: preserves tool and user screenshots in warm continuation',
          [img['data'] for img in delta_multi['images']] == ['IMG1', 'IMG2', 'IMG3']
          and delta_multi['text'].count('[image attached]') == 3, (delta_multi['images'], delta_multi['text']))
    # Overflow ordering: image in overflowed prior message comes before image in turn prompt.
    overflow_multi_req = {'system_messages': [], 'tools': [], 'messages': [
        {'role': 'user', 'content': [{'type': 'text', 'text': 'A' * 800}, {'type': 'image', 'data': 'EARLY', 'mime': 'image/png'}]},
        {'role': 'assistant', 'content': [{'type': 'text', 'text': 'Seen.'}]},
        {'role': 'tool', 'name': 'screenshot', 'content': [{'type': 'text', 'text': 'ok'}, {'type': 'image', 'data': 'LATE', 'mime': 'image/png'}]},
    ]}
    overflow_multi = emulate.render(overflow_multi_req, appendix=True, prompt_limit=450)
    check('emulate multi-image overflow: keeps chronological order across system_append and prompt',
          [img['data'] for img in overflow_multi['images']] == ['EARLY', 'LATE']
          and '[image attached]' in overflow_multi['system_append']
          and '[image attached]' in overflow_multi['text'], overflow_multi)
    # History cap: trailing turn always kept, oldest history images omitted past MAX_ATTACHED_IMAGES.
    many_msgs = []
    for idx in range(emulate.MAX_ATTACHED_IMAGES + 3):
        many_msgs.append({'role': 'user', 'content': [{'type': 'text', 'text': 'u%d' % idx}, {'type': 'image', 'data': 'H%d' % idx, 'mime': 'image/png'}]})
        many_msgs.append({'role': 'assistant', 'content': [{'type': 'text', 'text': 'a%d' % idx}]})
    many_msgs.append({'role': 'tool', 'name': 'cap', 'content': [{'type': 'text', 'text': 't'}, {'type': 'image', 'data': 'CUR1', 'mime': 'image/png'}]})
    many_msgs.append({'role': 'user', 'content': [{'type': 'text', 'text': 'u'}, {'type': 'image', 'data': 'CUR2', 'mime': 'image/png'}]})
    capped = emulate.render({'system_messages': [], 'messages': many_msgs, 'tools': []}, appendix=True, prompt_limit=100000)
    capped_data = [img['data'] for img in capped['images']]
    check('emulate multi-image cap: always attaches trailing turn and caps oldest history at MAX_ATTACHED_IMAGES',
          len(capped_data) == emulate.MAX_ATTACHED_IMAGES
          and capped_data[-2:] == ['CUR1', 'CUR2']
          and 'H0' not in capped_data and '[image omitted]' in capped['text'], (len(capped_data), capped_data[:3], capped_data[-3:]))
    from agw.protocols import anthropic as anthropic_proto
    anth_tool_img_req, _ = anthropic_proto.parse({
        'model': 'ag-claude-sonnet-5-5', 'max_tokens': 64,
        'messages': [
            {'role': 'user', 'content': 'shot'},
            {'role': 'assistant', 'content': [{'type': 'tool_use', 'id': 'tu_1', 'name': 'snap', 'input': {}}]},
            {'role': 'user', 'content': [{'type': 'tool_result', 'tool_use_id': 'tu_1', 'content': [
                {'type': 'text', 'text': 'captured'},
                {'type': 'image', 'source': {'type': 'base64', 'media_type': 'image/png', 'data': 'ANTHIMG'}},
            ]}]},
        ],
    }, {}, {})
    anth_rendered = emulate.render(anth_tool_img_req, appendix=True, prompt_limit=4000)
    check('anthropic tool_result image: preserved through emulate render',
          [img['data'] for img in anth_rendered['images']] == ['ANTHIMG']
          and '[image attached]' in anth_rendered['text'], anth_rendered['images'])

    # parse_calls / _repair_json_strings / _strip_trailing_commas / ReplyParser edge cases.
    hex_block = r'[{"name": "exec_command", "arguments": {"cmd": "python3 -c \"print(m[\x27Name\x27])\""}}, {"name": "exec_command", "arguments": {"cmd": "ls"}}]'
    hex_calls = emulate.parse_calls(hex_block)
    check('parse_calls: repairs \\x27 hex escape inside JSON string without dropping sibling calls',
          hex_calls is not None and len(hex_calls) == 2
          and hex_calls[0]['arguments']['cmd'] == 'python3 -c "print(m[\'Name\'])"'
          and hex_calls[1]['arguments']['cmd'] == 'ls', hex_calls)

    # Directly verify _repair_json_strings AND a mixed block (valid \\x27 alongside invalid \x27) so
    # the repair path actually executes and proves valid \\x27 is preserved verbatim.
    mixed_esc_block = r'[{"name": "exec_command", "arguments": {"cmd": "echo \\x27keep\\x27 and \x27fix\x27"}}]'
    check('_repair_json_strings: preserves already-valid \\\\x27 while converting \\x27',
          r'\\x27keep\\x27' in emulate._repair_json_strings(mixed_esc_block)
          and r'\u0027fix\u0027' in emulate._repair_json_strings(mixed_esc_block),
          emulate._repair_json_strings(mixed_esc_block))
    mixed_esc_calls = emulate.parse_calls(mixed_esc_block)
    check('parse_calls: mixed \\\\x27 and \\x27 preserves valid literal and fixes hex escape',
          mixed_esc_calls is not None and mixed_esc_calls[0]['arguments']['cmd'] == r"echo \x27keep\x27 and 'fix'",
          mixed_esc_calls)

    # Backslash immediately followed by raw control char (e.g. shell line continuation `\<LF>`).
    bs_lf_block = '[{"name": "exec_command", "arguments": {"cmd": "curl -s \\\nhttps://example.com"}}]'
    bs_lf_calls = emulate.parse_calls(bs_lf_block)
    check('parse_calls: repairs backslash followed by raw newline inside JSON string',
          bs_lf_calls is not None and bs_lf_calls[0]['arguments']['cmd'] == 'curl -s \\\nhttps://example.com',
          bs_lf_calls)

    # Outer trailing comma combined with `, ]` / `,}` inside a string value must NOT corrupt the string.
    tc_in_str = '[{"name": "exec_command", "arguments": {"cmd": "python3 -c \'a = [1, ]; d = {1: 2, }\'"},},]'
    tc_calls = emulate.parse_calls(tc_in_str)
    check('parse_calls: strips outer trailing commas without corrupting , ] or , } inside strings',
          tc_calls is not None and tc_calls[0]['arguments']['cmd'] == "python3 -c 'a = [1, ]; d = {1: 2, }'",
          tc_calls)

    regex_esc_block = r'[{"name": "exec_command", "arguments": {"cmd": "rg -n \'foo\|bar\d+\' C:\Users\demo"}}]'
    regex_esc_calls = emulate.parse_calls(regex_esc_block)
    check('parse_calls: repairs \\\' and unescaped regex/path backslashes',
          regex_esc_calls is not None
          and regex_esc_calls[0]['arguments']['cmd'] == r"rg -n 'foo\|bar\d+' C:\Users\demo", regex_esc_calls)

    nonhex_ux = r'[{"name": "exec_command", "arguments": {"cmd": "C:\users\xdoc \u0041 \x27ok\x27"}}]'
    nonhex_calls = emulate.parse_calls(nonhex_ux)
    check('parse_calls: falls back to literal \\u/\\x when non-hex while keeping valid \\uXXXX and \\xHH',
          nonhex_calls is not None and nonhex_calls[0]['arguments']['cmd'] == r"C:\users\xdoc A 'ok'", nonhex_calls)

    trailing_garbage = '[{"name": "exec_command", "arguments": {"cmd": "ps -ef | head -15"}}] absolut'
    trailing_calls = emulate.parse_calls(trailing_garbage)
    check('parse_calls: recovers valid JSON array with stray trailing text',
          trailing_calls is not None and len(trailing_calls) == 1
          and trailing_calls[0]['arguments']['cmd'] == 'ps -ef | head -15', trailing_calls)

    combined_bad = r'[{"name": "exec_command", "arguments": {"cmd": "echo \x27hi\x27"}}] trailing'
    combined_calls = emulate.parse_calls(combined_bad)
    check('parse_calls: repairs both invalid escape and trailing text together',
          combined_calls is not None and combined_calls[0]['arguments']['cmd'] == "echo 'hi'", combined_calls)

    # Multi bare objects: comma-separated (including trailing comma), newline-separated, with trailing prose,
    # and refusal when a 2nd bare object is truncated instead of silently dropping it.
    bare_multi = '{"name": "a", "arguments": {"x": 1}}, {"name": "b", "arguments": {"x": 2}},'
    bare_multi_calls = emulate.parse_calls(bare_multi)
    check('parse_calls: keeps all comma-separated bare call objects even with trailing comma',
          bare_multi_calls is not None and [c['name'] for c in bare_multi_calls] == ['a', 'b'], bare_multi_calls)

    nl_bare = '{"name": "a", "arguments": {"x": 1}}\n{"name": "b", "arguments": {"x": 2}} extra'
    nl_bare_calls = emulate.parse_calls(nl_bare)
    check('parse_calls: decodes newline-separated bare call objects with trailing prose',
          nl_bare_calls is not None and [c['name'] for c in nl_bare_calls] == ['a', 'b'], nl_bare_calls)

    trunc_bare = '{"name": "a", "arguments": {"x": 1}}, {"name": "b", "arguments": {"cmd": "trunc'
    trunc_nl = '{"name": "a", "arguments": {"x": 1}}\n{"name": "b", "arguments": {"cmd": "trunc'
    check('parse_calls: refuses truncated 2nd bare object instead of silently dropping it',
          emulate.parse_calls(trunc_bare) is None and emulate.parse_calls(trunc_nl) is None,
          (emulate.parse_calls(trunc_bare), emulate.parse_calls(trunc_nl)))

    raw_nl_block = '[{"name": "exec_command", "arguments": {"cmd": "echo a\necho b"}}]'
    raw_nl_calls = emulate.parse_calls(raw_nl_block)
    check('parse_calls: repairs raw newline inside JSON string',
          raw_nl_calls is not None and raw_nl_calls[0]['arguments']['cmd'] == 'echo a\necho b', raw_nl_calls)

    # Schema hygiene: reject empty [], empty/whitespace name, and normalize explicit arguments: null -> {}.
    null_args = emulate.parse_calls('[{"name": "ls", "arguments": null}]')
    check('parse_calls: rejects empty [], blank name, and normalizes null arguments to {}',
          emulate.parse_calls('[]') is None
          and emulate.parse_calls('[] extra') is None
          and emulate.parse_calls('[{"name": "  ", "arguments": {}}]') is None
          and null_args == [{'name': 'ls', 'arguments': {}}], null_args)

    check('parse_calls: still rejects genuinely unparseable garbage',
          emulate.parse_calls('not json at all') is None and emulate.parse_calls('[{"broken": 1}]') is None)

    # Unescaped double quotes inside JSON string values (including exact production heredoc screenshot case).
    screenshot_block = (
        r"""[{"name": "mcp__ext__exec_command", "arguments": {"cmd": "NODE_PATH=/Users/dolphin/bin/node - <<'EOF'\n"""
        r"""const sharp = require('sharp');\n\n// Perfected V3 ("跃流归径" — Kinetic Dolphin Route Portal)\n"""
        r"""const svg = `<linearGradient id=\"${p}u1\" x1=\"8\"/>`;\nEOF"}}]"""
    )
    ss_calls = emulate.parse_calls(screenshot_block)
    check('parse_calls: repairs unescaped ASCII quotes inside heredoc comment while preserving escaped SVG quotes',
          ss_calls is not None and len(ss_calls) == 1
          and ss_calls[0]['name'] == 'mcp__ext__exec_command'
          and '// Perfected V3 ("跃流归径" — Kinetic Dolphin Route Portal)' in ss_calls[0]['arguments']['cmd']
          and 'id="${p}u1" x1="8"' in ss_calls[0]['arguments']['cmd'], ss_calls)

    exec_schemas = emulate.tool_arg_keys([
        {'name': 'exec_command', 'parameters': {'type': 'object', 'properties': {'cmd': {'type': 'string'}, 'workdir': {'type': 'string'}}}},
        {'name': 'open_tool', 'parameters': {'type': 'object', 'properties': {'a': {'type': 'string'}}, 'additionalProperties': True}},
    ])
    check('tool_arg_keys: extracts closed property schemas and skips additionalProperties=true tools',
          exec_schemas == {'exec_command': frozenset(('cmd', 'workdir'))}, exec_schemas)

    quote_cases = [
        ('prose comma',
         r"""[{"name": "exec_command", "arguments": {"cmd": "echo ("foo", "bar")"}}]""",
         exec_schemas, lambda c: c[0]['arguments']['cmd'] == 'echo ("foo", "bar")'),
        ('embedded JSON without schema',
         r"""[{"name": "exec_command", "arguments": {"cmd": "curl -d '{"a": "b", "c": "d", "e": 1}' http://x"}}]""",
         None, lambda c: c[0]['arguments']['cmd'] == 'curl -d \'{"a": "b", "c": "d", "e": 1}\' http://x'),
        ('embedded JSON at end with duplicate key',
         r"""[{"name": "exec_command", "arguments": {"cmd": "echo {"a": "b", "cmd": "c"}"}}]""",
         exec_schemas, lambda c: c[0]['arguments']['cmd'] == 'echo {"a": "b", "cmd": "c"}'),
        ('awk brace quote',
         r"""[{"name": "exec_command", "arguments": {"cmd": "awk '{print "hello"}'"}}]""",
         None, lambda c: c[0]['arguments']['cmd'] == 'awk \'{print "hello"}\''),
        ('odd unescaped quote',
         r"""[{"name": "exec_command", "arguments": {"cmd": "echo '12" screen'"}}]""",
         None, lambda c: c[0]['arguments']['cmd'] == "echo '12\" screen'"),
        ('multi arg with unescaped quotes',
         r"""[{"name": "exec_command", "arguments": {"cmd": "echo "hello"", "workdir": "/tmp"}}]""",
         exec_schemas, lambda c: c[0]['arguments'] == {'cmd': 'echo "hello"', 'workdir': '/tmp'}),
        ('multi call with unescaped quotes',
         r"""[{"name": "exec_command", "arguments": {"cmd": "echo "a""}}, {"name": "exec_command", "arguments": {"cmd": "echo "b""}}]""",
         exec_schemas, lambda c: [x['arguments']['cmd'] for x in c] == ['echo "a"', 'echo "b"']),
        ('nested array strings with unescaped quotes',
         r"""[{"name": "run", "arguments": {"args": ["echo "hi"", "ls"]}}]""",
         None, lambda c: c[0]['arguments']['args'] == ['echo "hi"', 'ls']),
        ('unescaped quote combined with raw newline and \\x27',
         '[{"name": "exec_command", "arguments": {"cmd": "echo "a\nb" \\x27ok\\x27"}}]',
         None, lambda c: c[0]['arguments']['cmd'] == 'echo "a\nb" \'ok\''),
        ('unescaped quote with stray trailing text',
         r"""[{"name": "exec_command", "arguments": {"cmd": "echo "hi""}}] trailing""",
         None, lambda c: c[0]['arguments']['cmd'] == 'echo "hi"'),
        ('bare call object with unescaped quotes',
         r"""{"name": "exec_command", "arguments": {"cmd": "echo "hi""}}""",
         None, lambda c: c[0]['arguments']['cmd'] == 'echo "hi"'),
    ]
    for qlabel, qraw, qschemas, qpred in quote_cases:
        qcalls = emulate.parse_calls(qraw, tool_arg_keys=qschemas)
        check('parse_calls unescaped quotes (%s)' % qlabel, qcalls is not None and qpred(qcalls), qcalls)

    # Truncated tool calls MUST still be rejected even with unescaped-quote repair enabled.
    for tlabel, traw in (
        ('mid-string', '[{"name": "exec_command", "arguments": {"cmd": "rm -rf /tmp/foo'),
        ('after quote', '[{"name": "exec_command", "arguments": {"cmd": "echo "hi"'),
        ('2nd call truncated', '[{"name": "a", "arguments": {"x": "1"}}, {"name": "b", "arguments": {"cmd": "trunc'),
    ):
        check('parse_calls unescaped quotes refuses truncated (%s)' % tlabel,
              emulate.parse_calls(traw, tool_arg_keys=exec_schemas) is None)

    # ReplyParser end-to-end with odd unescaped quote inside <tool_calls>...</tool_calls>.
    rp_odd = emulate.ReplyParser(tool_arg_keys=exec_schemas)
    odd_evts = rp_odd.feed('<tool_calls>[{"name":"exec_command","arguments":{"cmd":"echo \'12" screen\'"}}]</tool_calls>') + rp_odd.finish()
    check('ReplyParser: recovers odd unescaped quote via finish() + parse_calls()',
          len(odd_evts) == 1 and odd_evts[0][0] == 'tool_calls'
          and odd_evts[0][1][0]['arguments']['cmd'] == "echo '12\" screen'", odd_evts)

    # Linear perf on 120 KB payload with 10,000 unescaped quotes.
    big_q = '[{"name":"exec_command","arguments":{"cmd":"' + ('line with "quoted" text\\n' * 5000) + '"}}]'
    t0_q = time.monotonic()
    big_q_calls = emulate.parse_calls(big_q, tool_arg_keys=exec_schemas)
    dt_q = time.monotonic() - t0_q
    check('parse_calls unescaped quotes: 120 KB block with 10k quotes repairs in linear time',
          big_q_calls is not None and big_q_calls[0]['arguments']['cmd'].count('"') == 10000 and dt_q < 1.0,
          (bool(big_q_calls), round(dt_q, 3)))

    # Unparsed retry reminder format check (content-free reason).
    unp_rem = emulate.unparsed_tool_retry_reminder("Expecting ',' delimiter at char 308")
    check('emulate: unparsed_tool_retry_reminder embeds diagnostic and strict JSON guidance',
          'malformed <tool_calls> JSON block' in unp_rem and 'char 308' in unp_rem and '\\"' in unp_rem, unp_rem)

    # ReplyParser: `</tool_calls>` inside a JSON string argument must NOT prematurely close the block,
    # even when streamed 1 byte at a time across `\"`, `\\`, `<<`, and `</tool_calls>` boundaries.
    rp = emulate.ReplyParser()
    nested_close = 'Note.<tool_calls>[{"name":"apply_patch","arguments":{"input":"if \'</tool_calls>\' in s: pass"}},{"name":"exec_command","arguments":{"cmd":"echo \\"</tool_calls>\\" <<</tool_calls>"}}]</tool_calls>ignored'
    rp_events = []
    for ch in nested_close:
        rp_events.extend(rp.feed(ch))
    rp_events.extend(rp.finish())
    rp_tc = [v for k, v in rp_events if k == 'tool_calls']
    check('ReplyParser: ignores </tool_calls> inside JSON string arguments across 1-char streamed chunks',
          len(rp_tc) == 1 and len(rp_tc[0]) == 2
          and rp_tc[0][0]['arguments']['input'] == "if '</tool_calls>' in s: pass"
          and rp_tc[0][1]['arguments']['cmd'] == 'echo "</tool_calls>" <<</tool_calls>', rp_events)

    # ReplyParser.finish: unclosed quote inside malformed block still strips trailing </tool_calls>,
    # and dangling unclosed empty <tool_calls> emits ('unparsed', '') to evict warm sessions.
    rp_bad = emulate.ReplyParser()
    bad_evts = rp_bad.feed('<tool_calls>[{"name":"a","arguments":{"x":"unclosed}]</tool_calls>  ') + rp_bad.finish()
    check('ReplyParser.finish: strips trailing </tool_calls> on malformed unclosed-quote block',
          bad_evts == [('unparsed', '[{"name":"a","arguments":{"x":"unclosed}]')], bad_evts)

    rp_empty = emulate.ReplyParser()
    empty_evts = rp_empty.feed('Lead.<tool_calls>   ') + rp_empty.finish()
    check('ReplyParser.finish: dangling unclosed empty <tool_calls> emits empty unparsed event',
          ('unparsed', '') in empty_evts, empty_evts)

    # ReplyParser: linear O(N) streaming performance on a 120 KB <tool_calls> fed in 8-char chunks.
    big_payload = '<tool_calls>[{"name":"apply_patch","arguments":{"input":"' + ('line of code\\n' * 9500) + '"}}]</tool_calls>'
    rp_big = emulate.ReplyParser()
    t0 = time.monotonic()
    big_evts = []
    for step in range(0, len(big_payload), 8):
        big_evts.extend(rp_big.feed(big_payload[step:step + 8]))
    big_evts.extend(rp_big.finish())
    big_dt = time.monotonic() - t0
    big_tc = [v for k, v in big_evts if k == 'tool_calls']
    check('ReplyParser: streams 120 KB <tool_calls> in 8-char chunks in linear time',
          len(big_tc) == 1 and len(big_tc[0][0]['arguments']['input']) == 13 * 9500 and big_dt < 1.0,
          (len(big_tc), round(big_dt, 3)))

    # describe_parse_failure never echoes sensitive input content.
    secret_garbage = '{"cmd":"curl -u admin:S3cr3tPass! http://x"}'
    fail_desc = emulate.describe_parse_failure(secret_garbage)
    check('describe_parse_failure: returns concise non-secret diagnostic without raw content',
          'S3cr3tPass' not in fail_desc and 'admin' not in fail_desc and len(fail_desc) > 0, fail_desc)

    # vmhost model prefixing (vm2api v170+ anti-claude-* contract) and gateway resolve() compatibility.
    from agw import gateway as gw_mod
    from agw import vmhost as vmhost_mod
    from agw.api import ApiError
    check('vmhost.public: Google bare, Claude anti-, other 3P ag-',
          vmhost_mod.public('gemini-4-neon') == 'gemini-4-neon'
          and vmhost_mod.public('claude-sonnet-5-5') == 'anti-claude-sonnet-5-5'
          and vmhost_mod.public('claude-opus-5-5') == 'anti-claude-opus-5-5'
          and vmhost_mod.public('gpt-oss-120b') == 'ag-gpt-oss-120b'
          and vmhost_mod.public('fake-pro') == 'ag-fake-pro')
    check('vmhost.shown: normalizes bare, anti-claude-*, and legacy ag-claude-* without double prefix',
          vmhost_mod.shown('claude-sonnet-5-5') == 'anti-claude-sonnet-5-5'
          and vmhost_mod.shown('anti-claude-sonnet-5-5') == 'anti-claude-sonnet-5-5'
          and vmhost_mod.shown('ag-claude-sonnet-5-5') == 'anti-claude-sonnet-5-5'
          and vmhost_mod.shown('ag-fake-pro') == 'ag-fake-pro'
          and vmhost_mod.shown('anti-foo') == 'ag-anti-foo')
    check('vmhost.catalog_entry: classifies anti-claude-* as anthropic 3p, Google as google, other as openai 3p',
          vmhost_mod.catalog_entry('anti-claude-sonnet-5-5') == {'id': 'anti-claude-sonnet-5-5', 'provider': 'anthropic', 'quota_group': '3p'}
          and vmhost_mod.catalog_entry('gemini-4-neon') == {'id': 'gemini-4-neon', 'provider': 'google', 'quota_group': 'gemini'}
          and vmhost_mod.catalog_entry('ag-gpt-oss-120b') == {'id': 'ag-gpt-oss-120b', 'provider': 'openai', 'quota_group': '3p'})

    dummy_gw = object.__new__(gw_mod.Gateway)
    dummy_gw.config = {'models': {}, 'default_model': 'gemini-4-neon', 'default_effort': 'medium', 'effort': {}}
    knowledge = {
        'models': ['gemini-4-neon', 'claude-sonnet-5-5', 'claude-opus-5-5', 'gpt-oss-120b', 'fake-pro', 'fake-pro-high'],
        'levels': {'claude-sonnet-5-5': ['low', 'medium', 'high'], 'gemini-4-neon': ['low', 'medium', 'high', 'xhigh'],
                   'gpt-oss-120b': ['low', 'medium', 'high'], 'fake-pro': ['low', 'medium', 'high']},
        'thoughts': ['low', 'medium', 'high'],
    }
    check('Gateway.resolve: accepts anti-claude-*, legacy ag-claude-*, ag-gpt-*, bare, and combined effort suffixes',
          dummy_gw.resolve({'model': 'anti-claude-sonnet-5-5'}, knowledge) == ('claude-sonnet-5-5', 'medium')
          and dummy_gw.resolve({'model': 'anti-claude-sonnet-5-5-high'}, knowledge) == ('claude-sonnet-5-5', 'high')
          and dummy_gw.resolve({'model': 'ag-claude-sonnet-5-5'}, knowledge) == ('claude-sonnet-5-5', 'medium')
          and dummy_gw.resolve({'model': 'ag-claude-sonnet-5-5-high'}, knowledge) == ('claude-sonnet-5-5', 'high')
          and dummy_gw.resolve({'model': 'claude-sonnet-5-5'}, knowledge) == ('claude-sonnet-5-5', 'medium')
          and dummy_gw.resolve({'model': 'ag-gpt-oss-120b-low'}, knowledge) == ('gpt-oss-120b', 'low')
          and dummy_gw.resolve({'model': 'gemini-4-neon-xhigh'}, knowledge) == ('gemini-4-neon', 'xhigh')
          and dummy_gw.resolve({'model': 'fake-pro-high'}, knowledge) == ('fake-pro', 'high'))
    bad_raised = []
    for bad in ('anti-claude-missing', 'ag-no-such-model', 'anti-gpt-oss-120b'):
        try:
            dummy_gw.resolve({'model': bad}, knowledge)
        except ApiError as err:
            bad_raised.append((bad, err.status, err.kind))
    check('Gateway.resolve: rejects unknown models and does not strip anti- from non-Claude names',
          bad_raised == [('anti-claude-missing', 404, 'model_not_found'),
                         ('ag-no-such-model', 404, 'model_not_found'),
                         ('anti-gpt-oss-120b', 404, 'model_not_found')], bad_raised)

    from agw import envd as agw_envd, runtime as agw_runtime, vmcheck as agw_vmcheck
    sha = 'a' * 128
    m_x64 = agw_runtime.validate_manifest({
        'version': '1.6.6',
        'url': 'https://storage.googleapis.com/antigravity-public/antigravity-cli/1.6.6-5246849309868032/linux-x64/cli_linux_x64.tar.gz',
        'sha512': sha,
    })
    m_arm = agw_runtime.validate_manifest({
        'version': '1.6.6',
        'url': 'https://storage.googleapis.com/antigravity-public/antigravity-cli/1.6.6-5246849309868032/linux-arm/cli_linux_arm64.tar.gz',
        'sha512': sha,
    })
    check('runtime arm64/x64: accepts both official linux-x64 and linux-arm64 manifests and selects arch URL/capset',
          m_x64['version'] == '1.6.6' and m_arm['version'] == '1.6.6'
          and agw_runtime.manifest_url('x86_64').endswith('/linux_amd64.json')
          and agw_runtime.manifest_url('aarch64').endswith('/linux_arm64.json')
          and agw_envd._capset_syscall('x86_64') == 126
          and agw_envd._capset_syscall('aarch64') == 91
          and agw_vmcheck._is_nodeless_container_error('vm2api: 这个镜像不含 Node.js，不支持这个 node 调用。')
          and not agw_vmcheck._is_nodeless_container_error('SyntaxError: unexpected token'))

    base_entry = {'session_id': 's1', 'config_hash': 'cfgA', 'msg_hashes': ['h0', 'h1', 'h2'],
                  'last_used': 100.0, 'in_use': False}
    msgs_sample = [{'role': 'user'}, {'role': 'assistant'}, {'role': 'user'}]
    check('Gateway._describe_session_miss: diagnoses expired, in_use, config_hash, mismatch@idx and len',
          gateway.Gateway._describe_session_miss(base_entry, 'cfgA', ['h0', 'h1', 'h2', 'h3'], msgs_sample, 200.0, 50.0) == 'expired(age=100s)'
          and gateway.Gateway._describe_session_miss(dict(base_entry, in_use=True), 'cfgA', ['h0', 'h1', 'h2', 'h3'], msgs_sample, 110.0, 50.0) == 'in_use'
          and gateway.Gateway._describe_session_miss(base_entry, 'cfgB', ['h0', 'h1', 'h2', 'h3'], msgs_sample, 110.0, 50.0) == 'config_hash_changed'
          and gateway.Gateway._describe_session_miss(base_entry, 'cfgA', ['h0', 'h1', 'hX'], msgs_sample, 110.0, 50.0) == 'mismatch@2(role=user,got=3,saved=3)'
          and gateway.Gateway._describe_session_miss(base_entry, 'cfgA', ['h0', 'h1'], msgs_sample[:2], 110.0, 50.0) == 'len(got=2<=saved=3)')


async def main():
    await test_plain()
    await test_appendix_refused()
    await test_cancel()
    await test_timeout()
    await test_crash()
    await test_bridge()
    if hasattr(socket, 'AF_UNIX'):
        await test_rpc()
        await test_relay()
    test_parsing()
    test_native_call()


subprocess.run([sys.executable, '-I', '-B', '-c', 'import ssl; print(ssl.OPENSSL_VERSION)'], check=True)
asyncio.run(main())
print('\n%s' % ('ALL PASSED' if not failures else 'FAILED: %s' % failures))
sys.exit(1 if failures else 0)
