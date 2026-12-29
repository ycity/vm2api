"""A stand-in for the Antigravity ACP agent: JSON-RPC over stdio, driven by words in the prompt.

HANG     never answer the prompt until session/cancel arrives
CRASH    exit with code 3
ASK      send a permission request and echo the client's answer back as a text chunk
SLOW     stream text for several seconds from a thread; stop at once when session/cancel arrives,
         unless the prompt also says STUBBORN, in which case the cancel is ignored
COUNTED  state the turn's token counts with the result of the turn
NOTICE   send a session notice and compaction updates first, as an agent does to a client that said
         it takes them, then answer

With FAKE_REPLY_FILE set, the file's content is the answer. A file starting with HANG, AUTH_FAIL, QUOTA_FAIL,
PARTIAL_AUTH, PARTIAL_FAIL (text first, then an error) or TOOLUSE stands for an environment that does not
simply answer: HANG waits for the turn to be cancelled.
With FAKE_SILENT_ONCE set to a path, the first process asked for a session removes that file and never
answers, like a worker that has gone quiet for good; with FAKE_SILENT_ALWAYS set to a path, every one does.
"""
import json
import os
import sys
import threading
import time

lock = threading.Lock()
streaming = {}


def send(message):
    with lock:
        sys.stdout.write(json.dumps(message) + '\n')
        sys.stdout.flush()


def update(session_id, payload):
    send({'jsonrpc': '2.0', 'method': 'session/update', 'params': {'sessionId': session_id, 'update': payload}})


def stated_usage(text):
    """With COUNTED in the prompt, the result of the turn states what the turn used, as the real agent's does."""
    if 'COUNTED' not in text:
        return {}
    return {'usage': {'inputTokens': 321, 'outputTokens': 12, 'thoughtTokens': 5, 'cachedReadTokens': 7, 'totalTokens': 333}}


def noted(session_id):
    """What an agent sends a client that said it takes notices and compaction updates."""
    update(session_id, {'sessionUpdate': 'notice', 'severity': 'warning', 'title': 'Context low',
                       'description': 'The remaining context window is below 10%.'})
    update(session_id, {'sessionUpdate': 'compaction_update', 'compactionId': 'c1', 'status': 'in_progress'})
    update(session_id, {'sessionUpdate': 'compaction_summary_chunk', 'compactionId': 'c1',
                        'content': {'type': 'text', 'text': 'Earlier in this session:'}})
    update(session_id, {'sessionUpdate': 'compaction_update', 'compactionId': 'c1', 'status': 'complete'})


def stream(session_id, rid, stop):
    """A long answer, a chunk at a time, until it is done or cancelled."""
    for index in range(400):
        if stop[0].is_set():
            break
        update(session_id, {'sessionUpdate': 'agent_message_chunk', 'content': {'type': 'text', 'text': 'slow%d ' % index}})
        time.sleep(0.05)
    send({'jsonrpc': '2.0', 'id': rid, 'result': {'stopReason': 'cancelled' if stop[0].is_set() else 'end_turn'}})


pending = {}
open_sessions = {}
next_session = 0
for line in sys.stdin:
    message = json.loads(line)
    method = message.get('method')
    rid = message.get('id')
    params = message.get('params') or {}
    if method == 'initialize':
        sys.stderr.write('fake agent: initialize client ' + json.dumps(params.get('clientInfo'), sort_keys=True) + '\n')
        sys.stderr.write('fake agent: initialize capabilities ' + json.dumps(params.get('clientCapabilities'), sort_keys=True) + '\n')
        sys.stderr.flush()
        send({'jsonrpc': '2.0', 'id': rid, 'result': {
            'protocolVersion': 2, 'agentInfo': {'name': 'Antigravity ACP Server', 'version': '0.0.0-fake'},
            'agentCapabilities': {'loadSession': False, 'systemPrompt': {'append': True}},
            'authMethods': [{'id': 'oauth-personal', 'name': 'Google'}]}})
    elif method == 'authenticate':
        send({'jsonrpc': '2.0', 'id': rid, 'error': {'code': -32000, 'message': 'Authentication required. No browser is available here. secret=' + 'A' * 80}})
    elif method == 'session/new':
        meta = params.get('_meta')
        if meta and os.environ.get('FAKE_REJECT_META'):
            send({'jsonrpc': '2.0', 'id': rid, 'error': {'code': -32602, 'message': 'unknown _meta key'}})
            continue
        if isinstance(meta, dict) and meta.get('disable_built_in_tools') and os.environ.get('FAKE_REJECT_DISABLE_TOOLS'):
            send({'jsonrpc': '2.0', 'id': rid, 'error': {'code': -32602, 'message': 'unsupported disable_built_in_tools'}})
            continue
        silent = os.environ.get('FAKE_SILENT_ALWAYS') or os.environ.get('FAKE_SILENT_ONCE')
        if silent and os.path.exists(silent):
            if not os.environ.get('FAKE_SILENT_ALWAYS'):
                os.unlink(silent)
            sys.stderr.write('fake agent: staying silent\n')
            continue
        next_session += 1
        sid = 's%d' % next_session
        open_sessions[sid] = {'meta': meta, 'turns': 0}
        sys.stderr.write('fake agent: session opened\n')
        send({'jsonrpc': '2.0', 'id': rid, 'result': {
            'sessionId': sid, 'configOptions': [
                {'id': 'model', 'category': 'model', 'type': 'select', 'currentValue': 'm1', 'options': [{'value': 'm1', 'name': 'M1'}]},
                {'id': 'thought_level', 'category': 'thought_level', 'type': 'select', 'currentValue': 'medium', 'options': [{'value': 'low', 'name': 'low'}, {'value': 'high', 'name': 'high'}]}],
            'models': [{'modelId': 'm1', 'name': 'M1'}]}})
    elif method == 'session/prompt':
        session_id = params['sessionId']
        if session_id not in open_sessions:
            send({'jsonrpc': '2.0', 'id': rid, 'error': {'code': -32602, 'message': 'unknown session %s' % session_id}})
            continue
        open_sessions[session_id]['turns'] += 1
        text = ''.join(block.get('text', '') for block in params['prompt'])
        sys.stdout.write('this line is not json\n')
        sys.stdout.flush()
        if 'CRASH' in text:
            sys.exit(3)
        if 'SLOW' in text:
            stop = [threading.Event()]
            streaming[session_id] = stop if 'STUBBORN' not in text else None
            threading.Thread(target=stream, args=(session_id, rid, stop), daemon=True).start()
            continue
        scripted = os.environ.get('FAKE_REPLY_FILE')
        if scripted:
            # The file is read for every turn, so a test can change the answer between requests.
            reply = open(scripted).read()
            if reply.startswith('HANG'):
                # As the word in a prompt: nothing until the turn is cancelled.
                pending[session_id] = rid
                continue
            if reply.startswith('AUTH_FAIL'):
                send({'jsonrpc': '2.0', 'id': rid, 'error': {'code': -32000, 'message': 'Authentication required'}})
                continue
            if reply.startswith('QUOTA_FAIL'):
                send({'jsonrpc': '2.0', 'id': rid, 'error': {'code': -32000, 'message': 'Resource has been exhausted (quota exceeded). Check your plan and billing details.'}})
                continue
            if reply.startswith(('PARTIAL_AUTH', 'PARTIAL_FAIL')):
                # Some of an answer first, then the environment gives out: sign-in missing, or otherwise.
                reason = 'Authentication required' if reply.startswith('PARTIAL_AUTH') else 'worker connection lost'
                update(session_id, {'sessionUpdate': 'agent_message_chunk', 'content': {'type': 'text', 'text': 'Partial answer. '}})
                send({'jsonrpc': '2.0', 'id': rid, 'error': {'code': -32000, 'message': reason}})
                continue
            if reply.startswith('TOOLUSE'):
                # Behave like an agent that reaches for a tool of its own and then waits.
                send({'jsonrpc': '2.0', 'method': 'session/update', 'params': {'sessionId': session_id, 'update': {
                    'sessionUpdate': 'tool_call', 'toolCallId': 't1', 'title': 'Reading file', 'kind': 'read', 'status': 'pending'}}})
                pending[session_id] = rid
                continue
            if reply.startswith('LEAKED_ONCE '):
                # Simulates agy 1.5.31 calling leaked `manage_task` on first try (optionally after a thought or
                # visible text), then succeeding when the gateway retries with the corrective reminder.
                # Format: `LEAKED_ONCE [THOUGHT|TEXT] <tool> | <final reply>`
                spec, _, final = reply[len('LEAKED_ONCE '):].partition('|')
                tokens = spec.strip().split()
                prefix_mode = tokens[0] if len(tokens) >= 2 and tokens[0] in ('THOUGHT', 'TEXT') else ''
                tool = tokens[1] if prefix_mode else (tokens[0] if tokens else 'manage_task')
                if 'Your previous attempt was cancelled' not in text:
                    if prefix_mode == 'THOUGHT':
                        update(session_id, {'sessionUpdate': 'agent_thought_chunk', 'content': {'type': 'text', 'text': 'Initial thought before leaked call.'}})
                    elif prefix_mode == 'TEXT':
                        update(session_id, {'sessionUpdate': 'agent_message_chunk', 'content': {'type': 'text', 'text': 'Already streamed answer prefix. '}})
                    update(session_id, {'sessionUpdate': 'tool_call', 'toolCallId': 'tm1', 'title': 'Run ' + tool,
                                        'kind': 'other', 'name': tool, 'status': 'in_progress', 'args': {'Action': 'list'},
                                        'rawInput': {'Action': 'list'}})
                    pending[session_id] = rid
                    continue
                if prefix_mode == 'THOUGHT':
                    update(session_id, {'sessionUpdate': 'agent_thought_chunk', 'content': {'type': 'text', 'text': 'Retry thought without leaked tool.'}})
                reply = final.strip()
            if reply.startswith('UNPARSED_ONCE '):
                # Simulates an unrecoverable malformed <tool_calls> block on first try (optionally after a
                # thought or visible text), then succeeding when the gateway retries with the corrective reminder.
                # Format: `UNPARSED_ONCE [THOUGHT|TEXT] <broken reply> ||| <final reply>`
                body_spec = reply[len('UNPARSED_ONCE '):]
                broken_part, _, final = body_spec.partition('|||')
                prefix_mode = ''
                if broken_part.startswith('THOUGHT '):
                    prefix_mode = 'THOUGHT'
                    broken_part = broken_part[len('THOUGHT '):]
                elif broken_part.startswith('TEXT '):
                    prefix_mode = 'TEXT'
                    broken_part = broken_part[len('TEXT '):]
                if 'emitted a malformed <tool_calls> JSON block' not in text:
                    if prefix_mode == 'THOUGHT':
                        update(session_id, {'sessionUpdate': 'agent_thought_chunk', 'content': {'type': 'text', 'text': 'Initial thought before malformed block.'}})
                    elif prefix_mode == 'TEXT':
                        update(session_id, {'sessionUpdate': 'agent_message_chunk', 'content': {'type': 'text', 'text': 'Already streamed prefix. '}})
                    reply = broken_part.strip()
                else:
                    if prefix_mode == 'THOUGHT':
                        update(session_id, {'sessionUpdate': 'agent_thought_chunk', 'content': {'type': 'text', 'text': 'Retry thought with valid JSON.'}})
                    reply = final.strip()
            if reply.startswith('NATIVECALL'):
                # Like the official agent when the model asks for a tool as a function call of the agent's
                # own: `NATIVECALL <tool name> [HOW]`. It reports the call, already `in_progress`, the way
                # the official agent does; HOW says what follows: nothing (it says it has no such tool, then
                # waits), HANG (nothing more, it waits), TEXT (it goes on to answer with the words after
                # TEXT) or RAN (a tool of that name ran after all, then it waits).
                words = reply.split()
                tool = words[1] if len(words) > 1 else 'exec_command'
                how = words[2] if len(words) > 2 else ''
                update(session_id, {'sessionUpdate': 'tool_call', 'toolCallId': 't9', 'title': 'Run ' + tool,
                                    'kind': 'other', 'name': tool, 'status': 'in_progress', 'args': {'cmd': 'echo hi'},
                                    'rawInput': {'cmd': 'echo hi'}})
                if how == 'TEXT':
                    reply = reply.split('TEXT', 1)[1].lstrip('\n')
                else:
                    if how == 'RAN':
                        update(session_id, {'sessionUpdate': 'tool_call_update', 'toolCallId': 't9', 'status': 'completed'})
                    elif how != 'HANG':
                        update(session_id, {'sessionUpdate': 'tool_call_update', 'toolCallId': 't9', 'status': 'failed', 'content': [
                            {'type': 'content', 'content': {'type': 'text', 'text': 'Error invalid tool call: unknown tool: "%s" — check spelling' % tool}}]})
                    pending[session_id] = rid
                    continue
            if reply.startswith('NOTICE'):
                noted(session_id)
                reply = reply[len('NOTICE'):].lstrip('\n')
            if reply.startswith('THOUGHT_DELAY '):
                head, _, reply = reply[len('THOUGHT_DELAY '):].partition('\n')
                for index in range(0, len(head), 9):
                    update(session_id, {'sessionUpdate': 'agent_thought_chunk', 'content': {'type': 'text', 'text': head[index:index + 9]}})
                time.sleep(1.5)
            elif reply.startswith('THOUGHT '):
                head, _, reply = reply[len('THOUGHT '):].partition('\n')
                for index in range(0, len(head), 9):
                    update(session_id, {'sessionUpdate': 'agent_thought_chunk', 'content': {'type': 'text', 'text': head[index:index + 9]}})
            for index in range(0, len(reply), 9):
                update(session_id, {'sessionUpdate': 'agent_message_chunk', 'content': {'type': 'text', 'text': reply[index:index + 9]}})
            update(session_id, {'sessionUpdate': 'usage_update', 'usage': {'inputTokens': 120, 'outputTokens': 34}})
            send({'jsonrpc': '2.0', 'id': rid, 'result': {'stopReason': 'end_turn', **stated_usage(text)}})
            continue
        if 'HANG' in text:
            pending[session_id] = rid
            continue
        if 'ASK' in text:
            send({'jsonrpc': '2.0', 'id': 100, 'method': 'session/request_permission', 'params': {
                'sessionId': session_id, 'toolCall': {'toolCallId': 't1', 'title': 'run something'},
                'options': [{'optionId': 'allow', 'name': 'Allow', 'kind': 'allow_once'},
                            {'optionId': 'reject', 'name': 'Reject', 'kind': 'reject_once'}]}})
            answer = json.loads(sys.stdin.readline())
            update(session_id, {'sessionUpdate': 'agent_message_chunk', 'content': {'type': 'text', 'text': 'ANSWER=' + json.dumps(answer.get('result'))}})
            send({'jsonrpc': '2.0', 'id': rid, 'result': {'stopReason': 'end_turn'}})
            continue
        if 'NOTICE' in text:
            noted(session_id)
        for index in range(3):
            update(session_id, {'sessionUpdate': 'agent_thought_chunk', 'content': {'type': 'text', 'text': 'thinking %d' % index}})
            update(session_id, {'sessionUpdate': 'agent_message_chunk', 'content': {'type': 'text', 'text': 'chunk%d ' % index}})
        update(session_id, {'sessionUpdate': 'usage_update', 'usage': {'inputTokens': 10, 'outputTokens': 3}})
        send({'jsonrpc': '2.0', 'id': rid, 'result': {'stopReason': 'end_turn', **stated_usage(text)}})
    elif method == 'session/cancel':
        session_id = params['sessionId']
        if session_id in pending:
            update(session_id, {'sessionUpdate': 'agent_message_chunk', 'content': {'type': 'text', 'text': 'cancelled '}})
            send({'jsonrpc': '2.0', 'id': pending.pop(session_id), 'result': {'stopReason': 'cancelled'}})
        stop = streaming.get(session_id)
        if stop is not None:
            stop[0].set()
    elif method == 'session/close':
        open_sessions.pop(params.get('sessionId'), None)
        sys.stderr.write('fake agent: session closed\n')
        send({'jsonrpc': '2.0', 'id': rid, 'result': {}})
    elif method in ('session/set_config_option', 'session/set_model'):
        send({'jsonrpc': '2.0', 'id': rid, 'result': {}})
    elif rid is not None:
        send({'jsonrpc': '2.0', 'id': rid, 'error': {'code': -32601, 'message': 'unknown method %s' % method}})
