#!/usr/bin/env python3
"""End-to-end tool-loop check for one environment.

Asks the model, through the environment daemon, to run a shell command with a client tool (named
`exec` by default, the Codex CLI's main tool; pass another name to cover plain API clients), answers
the forwarded call the way a client would, and requires the command's output in the final answer.
Proves that tool calls reach the client instead of being evaluated inside the sandbox by the
official CLI's own tools. Costs one or two small model turns.

Run it after installing another official runtime or touching the model catalog handling:
    selftest/tool_loop.py <env> [model] [tool]
Needs root or the codex-gw user (the daemon socket). Prints no keys."""
import asyncio
import json
import sys
import time
import uuid
from pathlib import Path

BASE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BASE / 'src' if (BASE / 'src' / 'cgw').is_dir() else BASE))

from cgw import rpc  # noqa: E402
from cgw.common import env_sock  # noqa: E402

MAX_TURNS = 4
SCHEMA = {'type': 'object', 'properties': {'input': {'type': 'string'}}, 'required': ['input']}


def tool_spec(name):
    return {
        'type': 'function',
        'name': name,
        'description': "Runs a shell command on the user's machine and returns its output. "
                       'Pass the complete command line in the `input` field.',
        'inputSchema': SCHEMA,
    }


def brief(call):
    return 'name=%s args=%s' % (call.get('name'), ' '.join(str(call.get('arguments') or '').split())[:160])


async def main():
    if len(sys.argv) < 2:
        raise SystemExit(__doc__)
    env = sys.argv[1]
    model = sys.argv[2] if len(sys.argv) > 2 else None
    tool = sys.argv[3] if len(sys.argv) > 3 else 'exec'
    nonce = 'TOOL_LOOP_%s' % uuid.uuid4().hex[:8].upper()
    params = {
        'session_key': 'tool-loop-%s' % uuid.uuid4().hex,
        'model': model,
        'dynamic_tools': [tool_spec(tool)],
        'user_inputs': [{'type': 'text', 'text': "Use the %s tool to run the shell command `echo %s` on the user's "
                                                  'machine, then reply with only the exact output of that command.' % (tool, nonce)}],
        'history_items': [],
        'item_hashes': [],
        'tool_outputs': [],
        'timeout': 240,
    }
    client = await rpc.Client.connect(env_sock(env))
    forwarded = 0
    ok = False
    started = time.monotonic()
    try:
        status = await client.call('status', {}, timeout=20)
        print('model_catalog: %s' % json.dumps(status.get('model_catalog'), sort_keys=True))
        if not (status.get('model_catalog') or {}).get('models'):
            print('WARNING: the official catalog is in use, so tool calls are nested in the official code-mode exec')
        for turn in range(1, MAX_TURNS + 1):
            result = await client.call('run', params, timeout=300)
            text = str(result.get('text') or '')
            calls = result.get('tool_calls') or []
            print('turn %d: %s mode=%s tool_calls=%d%s' % (
                turn, result.get('stop_reason'), result.get('mode'), len(calls),
                (' error=%s' % json.dumps(result.get('error'), ensure_ascii=False)[:200]) if result.get('error') else ''))
            for call in calls:
                forwarded += 1
                print('   forwarded to client: %s' % brief(call))
            if result.get('stop_reason') == 'error':
                break
            if result.get('stop_reason') != 'tool_use':
                print('   final: %r' % ' '.join(text.split())[:200])
                ok = nonce in text
                break
            params['tool_outputs'] = [{
                'call_id': call['call_id'], 'success': True,
                'text': 'Exit code: 0\nWall time: 0 seconds\n\nOutput:\n%s\n' % nonce,
            } for call in calls]
    finally:
        client.close()
    print('RESULT: tool_calls_forwarded=%d nonce_in_final=%s env=%s tool=%s (%.1fs)' % (
        forwarded, ok, env, tool, time.monotonic() - started))
    return 0 if ok and forwarded else 1


if __name__ == '__main__':
    sys.exit(asyncio.run(main()))
