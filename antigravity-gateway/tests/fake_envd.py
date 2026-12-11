"""A stand-in environment daemon backed by the fake agent, for end-to-end gateway tests.

Usage: fake_envd.py <socket> <reply-file> <record-file>
It speaks the same control protocol as the real daemon (ping, status, probe, usage, models, run, cancel,
login) and appends
one JSON line per run and per cancel to the record file, so tests can see where requests went.
"""
import asyncio
import json
import os
import sys
import time

sys.path.insert(0, os.environ.get('AGW_SRC') or '/opt/antigravity-gateway')

from agw import acp, rpc  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))


async def main():
    socket_path, reply_file, record = sys.argv[1:4]
    runs = {}
    last_login = [0]

    def note(**fields):
        with open(record, 'a') as handle:
            handle.write(json.dumps(dict(fields, at=time.time())) + '\n')

    def override(suffix, default):
        """What a file next to the record says instead of the default; JSON, or the bare text if that is not JSON."""
        try:
            with open(record + '.' + suffix) as handle:
                text = handle.read().strip()
        except OSError:
            return default
        try:
            return json.loads(text)
        except ValueError:
            return text

    async def dispatch(connection, request, send):
        op = request.get('op')
        params = request.get('params') or {}
        if op == 'ping':
            return {'pong': True, 'name': 'fake', 'login': last_login[0]}
        if op == 'status':
            # Unless a file next to the record says otherwise, the fake is signed in.
            return {'auth': override('authout', {'signed_in': True}), 'workers': []}
        if op == 'probe':
            return {'https': override('egress', 'ok (HTTP 204)')}
        if op == 'usage':
            note(op='usage')
            return override('usage', {'ok': True, 'quota_groups': [
                {'name': 'Gemini Models', 'windows': [{'id': 'gemini-5h', 'period': '5h', 'remaining_fraction': 0.5,
                                                        'reset_at': '2026-12-11T00:00:00Z'}]}]})
        if op == 'cancel':
            note(op='cancel', run_id=params.get('run_id'))
            session = runs.get(params.get('run_id'))
            if session is not None and session.session_id:
                session.client.notify('session/cancel', {'sessionId': session.session_id})
            return {'found': session is not None}
        if op == 'login':
            # Same event sequence as the real daemon: text, the link, text, then the pasted code decides.
            send({'type': 'line', 'stream': 'stdout', 'text': 'Open this link in a browser to log in with Google:'})
            send({'type': 'url', 'url': 'https://accounts.google.com/o/oauth2/auth?' + 'x' * 500})
            send({'type': 'line', 'stream': 'stdout', 'text': 'Then paste the authorization code:'})
            while True:
                message = await connection.recv()
                if message is None:
                    note(op='login', input=None)
                    return {'exit_code': 1, 'auth': {'signed_in': False}}
                if message.get('input') is not None:
                    note(op='login', input=message['input'])
                    break
            refused = os.path.exists(record + '.refuselogin')
            send({'type': 'line', 'stream': 'stdout', 'text': 'Wrong code, try again.' if refused else 'Logged in as someone@example.com'})
            send({'type': 'account', 'email': 'someone@example.com'})
            last_login[0] = time.time()
            send({'type': 'exit', 'code': 1 if refused else 0})
            send({'type': 'auth', 'auth': {'signed_in': not refused}})
            return {'exit_code': 1 if refused else 0, 'auth': {'signed_in': not refused}}
        if op == 'models':
            # Shaped like the official CLI's answer: selectable models, levels, and the combinations offered.
            # A file next to the record may name other selectable models.
            names = override('models', ['fake-pro'])
            return {'models': {'availableModels': [{'modelId': name + '-' + level, 'name': '%s (%s)' % (name, level)}
                                                   for name in names for level in ('low', 'medium', 'high')],
                               'currentModelId': names[0] + '-medium'},
                    'model': {'id': 'model', 'category': 'model', 'type': 'select', 'currentValue': names[0],
                              'options': [{'value': name, 'name': name} for name in names]},
                    'thought_level': {'id': 'thought_level', 'category': 'thought_level',
                                      'options': [{'value': 'low'}, {'value': 'medium'}, {'value': 'high'}]},
                    'system_prompt_append': True,
                    'agent': {'name': acp.AGENT_NAME, 'version': '0.0.0-fake'},
                    'capabilities': {'_meta': {'antigravity': {'systemPrompt': {'append': True}}}}}
        if op == 'run':
            environment = dict(os.environ)
            environment['FAKE_REPLY_FILE'] = reply_file
            agent = acp.AcpClient([sys.executable, '-I', '-B', os.path.join(HERE, 'fake_agent.py')], environment, '/tmp')
            await agent.start(timeout=30)
            session = acp.Session(agent)
            runs[params.get('run_id')] = session
            try:
                await session.new('/tmp', params.get('system_append'))
                note(op='run', run_id=params.get('run_id'), model=params.get('model'), thought=params.get('thought'),
                     appendix=session.system_append_accepted,
                     blocks=[{'type': block.get('type'), 'text': block.get('text'), 'data': len(block.get('data') or '')}
                             for block in params['blocks']])
                send({'type': 'started', 'worker': 1})
                result = await session.run(params['blocks'], lambda update: send({'type': 'update', 'update': update}),
                                           timeout=params.get('timeout'))
                send({'type': 'stop', 'stopReason': result.get('stopReason')})
                # As the real daemon answers: the reason, and the agent's result with it.
                return {'stopReason': result.get('stopReason'), 'result': result}
            finally:
                runs.pop(params.get('run_id'), None)
                await session.close()
                await agent.close()
        raise rpc.RpcError('unknown-op', 'unknown op %r' % op)

    server = rpc.Server(socket_path, dispatch, allowed_uids={os.getuid()}, mode=0o666)
    await server.start()
    print('ready', flush=True)
    while True:
        await asyncio.sleep(3600)


asyncio.run(main())
