"""Drive one environment daemon directly, not through the gateway, to time its workers.

Usage on the host, as root:   python3 -I -B env_probe.py <name> <what> [pause]
    what = one     one trivial prompt
           two     two trivial prompts at once
           hangup  a long prompt cancelled about two seconds in, then `pause` seconds later a trivial one
Prints timings, event kinds and worker numbers; no answer text, no secrets."""
import asyncio
import sys
import time

sys.path.insert(0, '/opt/antigravity-gateway')
from agw import rpc  # noqa: E402
from agw.common import env_sock  # noqa: E402

PROMPT = 'Reply with the single word PINEAPPLE.'
LONG = 'Write the numbers 1 to 80, one per line, nothing else.'


async def run(client, tag, text, timeout=150, run_id=None, seen=None):
    """One `run` op. `seen` is called for every update kind with its time since the start."""
    started = time.monotonic()
    marks = []

    def on_event(event):
        update = event.get('update') or {}
        mark = (round(time.monotonic() - started, 1), event.get('type'), update.get('sessionUpdate') or event.get('code') or '', event.get('worker'))
        marks.append(mark)
        if seen is not None:
            seen(mark)

    try:
        result = await client.call('run', {'blocks': [{'type': 'text', 'text': text}], 'timeout': timeout, 'model': 'gemini-4-neon',
                                         'thought': 'low', **({'run_id': run_id} if run_id else {})}, on_event=on_event, timeout=timeout + 30)
        outcome = 'ok, stop %s' % (result or {}).get('stopReason')
    except rpc.RpcError as problem:
        outcome = 'RPC %s: %s' % (problem.code, problem.message)
    print('%-7s %-40s in %6.1fs, %3d events, first %s, last %s' % (
        tag, outcome, time.monotonic() - started, len(marks), marks[:2], marks[-1:]), flush=True)


async def show(client):
    state = await client.call('status', {}, timeout=30)
    print('        workers: %s, runs %s, stats %s' % (
        [(item.get('number'), item.get('pid'), item.get('state'), item.get('idle_seconds')) for item in state.get('workers') or []],
        state.get('runs'), state.get('stats')), flush=True)


async def main():
    name, what = sys.argv[1], sys.argv[2]
    pause = float(sys.argv[3]) if len(sys.argv) > 3 else 0.0
    client = await rpc.Client.connect(env_sock(name))
    try:
        await show(client)
        if what == 'one':
            await run(client, 'one', PROMPT)
        elif what == 'two':
            await asyncio.gather(run(client, 'two-a', PROMPT), run(client, 'two-b', PROMPT))
        elif what == 'hangup':
            loop = asyncio.get_running_loop()
            first = loop.create_future()

            def seen(mark):
                if mark[2] == 'agent_message_chunk' and not first.done():
                    first.set_result(mark)

            long_run = asyncio.create_task(run(client, 'long', LONG, run_id='probe-long', seen=seen))
            await asyncio.wait_for(first, 120)
            await asyncio.sleep(2.0)
            print('cancel  %s, %.1fs after the first text' % (await client.call('cancel', {'run_id': 'probe-long'}, timeout=15), time.monotonic()), flush=True)
            if pause:
                await asyncio.sleep(pause)
            after = asyncio.create_task(run(client, 'after', PROMPT))
            await asyncio.gather(long_run, after)
        await show(client)
    finally:
        client.close()


if __name__ == '__main__':
    asyncio.run(main())
