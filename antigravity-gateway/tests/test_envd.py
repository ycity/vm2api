"""The environment daemon's handling of runs, cancels and workers that stop answering, against the
stand-in agent: run on Linux with `AGW_SRC=<source> python3 -I -B tests/test_envd.py`. Needs neither
root nor systemd."""
import asyncio
import json
import os
import pathlib
import sys
import tempfile
import time

HERE = pathlib.Path(__file__).resolve().parent
if os.name != 'posix':
    # The daemon and the modules it is built from are Linux only.
    print('ENVD CHECKS SKIPPED: the daemon runs on Linux only')
    sys.exit(0)
sys.path.insert(0, os.environ.get('AGW_SRC') or str(HERE.parent / 'src'))

from agw import acp, envd  # noqa: E402

failures = []


class Screen:
    """Keeps the daemon's own log lines out of the list of checks."""

    def __init__(self, stream):
        self.stream, self.held = stream, ''

    def write(self, text):
        self.held += text
        while '\n' in self.held:
            line, self.held = self.held.split('\n', 1)
            if not line.startswith(('[envd]', '[agent]')):
                self.stream.write(line + '\n')

    def flush(self):
        self.stream.flush()


def check(label, condition, detail=''):
    print('%-4s %s %s' % ('ok' if condition else 'FAIL', label, detail if not condition else ''), flush=True)
    if not condition:
        failures.append(label)


def daemon(root, workers=2):
    """A daemon with only what a run needs: no sandbox, no relay, no socket."""
    state = envd.Daemon.__new__(envd.Daemon)
    state.name, state.work, state.max_workers = 'test', pathlib.Path(root), workers
    state.workers, state.next_number = [], 0
    state.runs, state.winding, state.changed = {}, set(), asyncio.Event()
    state.stats = {'spawned': 0, 'runs': 0, 'failed': 0}
    state.argv = lambda *extra: [sys.executable, '-I', '-B', str(HERE / 'fake_agent.py'), *extra]
    state.child_env = lambda: dict(os.environ)
    return state


def nothing(event):
    pass


def start(state, run_id, text, timeout=30):
    """The run in a task of its own, as the daemon's server runs it, and what it reported along the way."""
    seen = {'updates': 0, 'worker': None}

    def send(event):
        if event.get('type') == 'update':
            seen['updates'] += 1
        elif event.get('type') == 'started':
            seen['worker'] = event.get('worker')

    task = asyncio.create_task(state.op_run({'blocks': [{'type': 'text', 'text': text}], 'run_id': run_id, 'timeout': timeout}, send))
    return task, seen


async def finished(task):
    """What a run ended with: its result, the error code, or 'cancelled'."""
    try:
        return await asyncio.wait_for(task, 60)
    except envd.rpc.RpcError as problem:
        return problem.code
    except asyncio.CancelledError:
        return 'cancelled'
    except asyncio.TimeoutError:
        return 'test timed out'


async def until(predicate, seconds=15):
    deadline = time.monotonic() + seconds
    while not predicate() and time.monotonic() < deadline:
        await asyncio.sleep(0.05)
    return predicate()


async def close(state):
    for worker in list(state.workers):
        if worker.client is not None:
            await worker.client.close()
        state.workers.remove(worker)
    # A replaced worker is stopped by a task of its own; let any that is under way finish.
    await asyncio.sleep(0.2)


async def test_cancel_keeps_the_worker():
    with tempfile.TemporaryDirectory() as root:
        state = daemon(root)
        task, seen = start(state, 'r1', 'SLOW')
        check('cancel: the run streams meanwhile', await until(lambda: seen['updates'] >= 2))
        answer = await state.op_cancel({'run_id': 'r1'}, nothing)
        outcome = await finished(task)
        check('cancel: the agent is told and the run ends as cancelled', answer == {'found': True} and isinstance(outcome, dict)
              and outcome.get('stopReason') == 'cancelled', (answer, outcome))
        check('cancel: the worker is kept, nothing is left winding down', len(state.workers) == 1 and not state.workers[0].busy
              and not state.winding and not state.runs, (len(state.workers), state.winding, state.runs))
        await close(state)


async def test_request_during_wind_down():
    """The moment that once produced a worker that never answered: a request arrives while a cancelled
    run is still stopping."""
    with tempfile.TemporaryDirectory() as root:
        state = daemon(root)
        task, seen = start(state, 'r1', 'SLOW')
        await until(lambda: seen['updates'] >= 2)
        await state.op_cancel({'run_id': 'r1'}, nothing)
        second, later = start(state, 'r2', 'plain')
        outcomes = await asyncio.gather(finished(task), finished(second))
        check('during wind-down: both runs are answered', isinstance(outcomes[0], dict) and isinstance(outcomes[1], dict), outcomes)
        check('during wind-down: the next run takes the worker that was stopping, and no second agent is started',
              seen['worker'] == 1 and later['worker'] == 1 and state.stats['spawned'] == 1, (seen['worker'], later['worker'], state.stats))
        await close(state)


async def test_silent_worker_is_replaced():
    with tempfile.TemporaryDirectory() as root:
        state = daemon(root)
        marker = os.path.join(root, 'silent')
        open(marker, 'w').close()
        os.environ['FAKE_SILENT_ONCE'] = marker
        old = acp.SESSION_START_TIMEOUT
        acp.SESSION_START_TIMEOUT = 0.5
        try:
            first, seen = start(state, 'r1', 'plain')
            outcome = await finished(first)
            check('silent once: the run is answered on a second worker', isinstance(outcome, dict) and seen['worker'] == 2, (outcome, seen))
            check('silent once: two agents were started, the quiet one is gone', state.stats['spawned'] == 2
                  and [worker.number for worker in state.workers] == [2], (state.stats, [worker.number for worker in state.workers]))
            check('silent once: the failed attempt is not counted as a failed run', state.stats['failed'] == 0, state.stats)
            third, seen = start(state, 'r2', 'plain')
            outcome = await finished(third)
            check('silent once: the second worker goes on to serve', isinstance(outcome, dict) and seen['worker'] == 2
                  and state.stats['spawned'] == 2, (outcome, seen, state.stats))
        finally:
            acp.SESSION_START_TIMEOUT = old
            os.environ.pop('FAKE_SILENT_ONCE', None)
        await close(state)


async def test_silent_twice():
    with tempfile.TemporaryDirectory() as root:
        state = daemon(root)
        os.environ['FAKE_SILENT_ALWAYS'] = os.path.join(root, 'silent')
        open(os.path.join(root, 'silent'), 'w').close()
        old = acp.SESSION_START_TIMEOUT
        acp.SESSION_START_TIMEOUT = 0.5
        try:
            task, seen = start(state, 'r1', 'plain')
            outcome = await finished(task)
            check('silent twice: the run fails as agent-silent after two workers', outcome == 'agent-silent'
                  and state.stats['spawned'] == 2, (outcome, state.stats))
        finally:
            acp.SESSION_START_TIMEOUT = old
            os.environ.pop('FAKE_SILENT_ALWAYS', None)
        check('silent twice: no quiet worker is kept', await until(lambda: not state.workers), [worker.number for worker in state.workers])
        check('silent twice: nothing is left behind', not state.runs, state.runs)
        await close(state)


async def test_stubborn_agent():
    with tempfile.TemporaryDirectory() as root:
        state = daemon(root)
        old = envd.CANCEL_GRACE
        envd.CANCEL_GRACE = 0.3
        try:
            task, seen = start(state, 'r1', 'SLOW STUBBORN')
            await until(lambda: seen['updates'] >= 2)
            process = state.workers[0].client.process
            await state.op_cancel({'run_id': 'r1'}, nothing)
            check('stubborn: the run is abandoned after the grace', await finished(task) == 'cancelled')
        finally:
            envd.CANCEL_GRACE = old
        check('stubborn: its agent process is gone and no worker is kept', await until(lambda: process.returncode is not None)
              and not state.workers, (len(state.workers), process.returncode))
        check('stubborn: nothing is left winding down', not state.winding and not state.runs, (state.winding, state.runs))
        await close(state)


async def test_cancel_while_queued():
    with tempfile.TemporaryDirectory() as root:
        state = daemon(root, workers=1)
        task, seen = start(state, 'r1', 'SLOW')
        await until(lambda: seen['updates'] >= 2)
        queued, quiet = start(state, 'r2', 'plain')
        await asyncio.sleep(0.3)
        answer = await state.op_cancel({'run_id': 'r2'}, nothing)
        check('queued: a run still waiting for a worker is found by its cancel', answer == {'found': True}, answer)
        check('queued: it is dropped without ever reaching an agent', await finished(queued) == 'cancelled' and quiet['worker'] is None, quiet)
        await state.op_cancel({'run_id': 'r1'}, nothing)
        await finished(task)
        check('queued: only the first run was started', state.stats['runs'] == 1 and state.stats['spawned'] == 1, state.stats)
        await close(state)


async def test_deadline_replaces_the_worker():
    with tempfile.TemporaryDirectory() as root:
        state = daemon(root)
        task, seen = start(state, 'r1', 'HANG', timeout=0.5)
        outcome = await finished(task)
        check('deadline: a run that never ends fails as timeout', outcome == 'timeout', outcome)
        check('deadline: its worker is replaced, because the agent may still be on the turn', await until(lambda: not state.workers)
              and state.stats['failed'] == 1, (len(state.workers), state.stats))
        await close(state)


def test_usage_answer():
    """What the official CLI answered to its quota command on a real account, shortened."""
    document = {'conversation_id': '', 'status': 'SUCCESS', 'command': {'name': 'usage', 'data': {'description': '<text>', 'groups': [
        {'name': 'Gemini Models', 'description': '<text>', 'buckets': [
            {'id': 'gemini-weekly', 'name': 'Weekly Limit Remaining', 'window': 'weekly', 'remaining_fraction': 0.94,
             'reset_time': '2026-12-17T15:18:00Z'},
            {'id': 'gemini-5h', 'name': 'Five Hour Limit Remaining', 'window': '5h', 'remaining_fraction': 0.99,
             'reset_time': '2026-12-11T12:49:52Z'}]},
        {'name': 'Claude and GPT models', 'buckets': [
            {'id': 'other-5h', 'window': '5h', 'remaining_fraction': 1, 'reset_time': None},
            {'id': 'other-weekly', 'window': 'weekly', 'remaining_fraction': 1.4, 'reset_time': 'soon'},
            {'id': 'gemini-5h', 'window': 'weekly', 'remaining_fraction': 0.5},        # an id already taken
            {'id': 'other-daily', 'window': 'daily', 'remaining_fraction': 0.5},       # not a window vm2api knows
            {'id': 'other-broken', 'window': '5h', 'remaining_fraction': 'many'}]}]}}}
    # However the command lays it out, the whole document is taken, not a smaller object inside it.
    whole = envd._json_object(json.dumps(document)) == document
    indented = envd._json_object(json.dumps(document, indent=2)) == document
    after_noise = envd._json_object('Loading something.\n' + json.dumps(document) + '\n') == document
    check('usage: the answer is read as one document, on one line, indented, or after other text', whole and indented and after_noise)
    check('usage: what is not JSON gives nothing', envd._json_object('') is None and envd._json_object('nothing here') is None
          and envd._json_object('[1, 2]') is None)
    groups = envd.usage_groups(document)
    check('usage: groups and windows as vm2api keeps them', groups == [
        {'name': 'Gemini Models', 'windows': [
            {'id': 'gemini-5h', 'period': '5h', 'remaining_fraction': 0.99, 'reset_at': '2026-12-11T12:49:52Z'},
            {'id': 'gemini-weekly', 'period': 'weekly', 'remaining_fraction': 0.94, 'reset_at': '2026-12-17T15:18:00Z'}]},
        {'name': 'Claude and GPT models', 'windows': [
            {'id': 'other-5h', 'period': '5h', 'remaining_fraction': 1, 'reset_at': None},
            {'id': 'other-weekly', 'period': 'weekly', 'remaining_fraction': 1.0, 'reset_at': 'soon'}]}], groups)
    check('usage: an answer about something else gives no group',
          envd.usage_groups({'status': 'SUCCESS', 'command': {'name': 'models', 'data': {'groups': [{'name': 'x', 'buckets': []}]}}}) == [])
    check('usage: nothing understandable gives no group', envd.usage_groups({}) == [] and envd.usage_groups([]) == [])


def test_usage_command():
    """The quota command T3 Code runs, on a runtime that has it; the print mode on one that may not."""
    state = envd.Daemon.__new__(envd.Daemon)
    state.runtime = {'path': '/usr/local/bin/antigravity'}
    command = state.usage_argv

    def version(text):
        state.runtime['version'] = text
        return command()

    check('usage: `agy usage --json` from 1.5.22 on, the first release with it',
          all(version(text) == ['/usr/local/bin/antigravity', 'usage', '--json'] for text in ('1.5.22', '1.5.28', '1.6.0', '2.0.0')))
    old = ['/usr/local/bin/antigravity', '-p', '/usage', '--output-format', 'json', '--print-timeout', '12s']
    check('usage: print mode on an older runtime, or one whose version is not known',
          all(version(text) == old for text in ('1.5.21', '1.4.9', '0.9.0', '', None, 'unknown', '1.5')),
          [version('1.5.21'), version('')])


async def test_notices_are_taken():
    """An agent that sends a notice and compaction updates, as it may once the client says it takes them:
    the answer is still the answer, and the run's line in the journal says what was noticed."""
    lines = []
    original = envd.log
    envd.log = lambda component, message: lines.append(message)
    try:
        with tempfile.TemporaryDirectory() as root:
            state = daemon(root)
            kinds = []

            def send(event):
                if event.get('type') == 'update':
                    kinds.append(event['update'].get('sessionUpdate'))

            task = asyncio.create_task(state.op_run({'blocks': [{'type': 'text', 'text': 'NOTICE hello'}], 'run_id': 'r-notice', 'timeout': 30}, send))
            answer = await finished(task)
            await close(state)
    finally:
        envd.log = original
    check('notices: they reach the gateway as updates, apart from the answer and before it',
          kinds[:4] == ['notice', 'compaction_update', 'compaction_summary_chunk', 'compaction_update']
          and 'agent_message_chunk' in kinds[4:], kinds)
    check('notices: the turn ends as any other does', isinstance(answer, dict) and answer.get('stopReason') == 'end_turn', answer)
    noted = [line for line in lines if line.startswith('run r-notice on worker')]
    check('notices: the run\'s line in the journal names what the agent noticed, not what was said',
          len(noted) == 1 and 'notices: warning: Context low' in noted[0] and 'below 10%' not in noted[0], lines[-3:])


def test_profile_link():
    with tempfile.TemporaryDirectory() as root:
        base = pathlib.Path(root) / 'fresh' / '.gemini'
        state = envd.Daemon.__new__(envd.Daemon)
        state.name = 'test'
        original, envd.gemini_dir = envd.gemini_dir, lambda name: base
        try:
            state._link_profile()
            link = base / 'antigravity-cli'
            check('profile: creates a missing .gemini directory before linking',
                  base.is_dir() and link.is_symlink() and os.readlink(link) == 'antigravity-acp', sorted(os.listdir(base)) if base.is_dir() else None)
            link.unlink()
            (base / 'antigravity-acp').mkdir()
            (base / 'antigravity-cli').mkdir()
            (base / 'antigravity-cli' / 'cli.log').write_text('an earlier run\n')
            state._link_profile()
            kept = [path for path in base.iterdir() if path.name.startswith('antigravity-cli.before-link-')]
            check("profile: the quota command's directory is a link to the sign-in's",
                  link.is_symlink() and os.readlink(link) == 'antigravity-acp', sorted(os.listdir(base)))
            check('profile: the directory that was there is renamed, not deleted',
                  len(kept) == 1 and (kept[0] / 'cli.log').read_text() == 'an earlier run\n', sorted(os.listdir(base)))
            state._link_profile()
            check('profile: repeating it changes nothing', len(os.listdir(base)) == 3, sorted(os.listdir(base)))
        finally:
            envd.gemini_dir = original


async def test_usage_not_beside_a_turn():
    with tempfile.TemporaryDirectory() as root:
        state = daemon(root)
        state.usage_running = False
        state.runs['r1'] = [None, None]
        answer = await state.op_usage({}, nothing)
        check('usage: not asked for beside a turn',
              answer == {'ok': False, 'code': 'busy', 'message': 'a turn is in progress in this environment'}, answer)
        check('usage: and nothing was started', state.usage_running is False, state.usage_running)


async def test_stateful_sessions():
    with tempfile.TemporaryDirectory() as root:
        state = daemon(root, workers=1)
        # 1) Cold start with keep_session keeps session & workspace on worker 1.
        r1 = await state.op_run({'blocks': [{'type': 'text', 'text': 'turn 1'}], 'run_id': 's1_t1',
                                 'model': 'm1', 'thought': 'low', 'keep_session': True,
                                 'system_append': 'RULES', 'disable_built_in_tools': True, 'timeout': 30}, nothing)
        sid = r1.get('session_id')
        check('session: cold keep returns session_id and retains session on worker',
              sid == 's1' and r1.get('reused') is False and r1.get('built_in_tools_disabled') is True
              and len(state.workers) == 1 and sid in state.workers[0].sessions, (r1, len(state.workers)))
        ws_path = state.workers[0].sessions[sid].workspace
        check('session: workspace kept alive while session is open', ws_path.is_dir())

        # 2) Warm reuse on same session, including mid-session thought_level update.
        r2 = await state.op_run({'blocks': [{'type': 'text', 'text': 'turn 2'}], 'run_id': 's1_t2',
                                 'model': 'm1', 'thought': 'high', 'reuse_session_id': sid,
                                 'keep_session': True, 'timeout': 30}, nothing)
        check('session: warm reuse stays on same worker and updates thought level',
              r2.get('session_id') == sid and r2.get('reused') is True and state.stats['spawned'] == 1
              and state.workers[0].sessions[sid].thought == 'high', r2)

        # 3) Unknown session raises session-miss immediately without spawning a worker.
        try:
            await state.op_run({'blocks': [{'type': 'text', 'text': 'miss'}], 'run_id': 's_miss',
                                'reuse_session_id': 's999', 'timeout': 30}, nothing)
            check('session: unknown session raises session-miss', False)
        except envd.rpc.RpcError as problem:
            check('session: unknown session raises session-miss', problem.code == 'session-miss' and state.stats['spawned'] == 1, problem.code)

        # 4) Explicit close_session_id closes old session and removes its workspace.
        r3 = await state.op_run({'blocks': [{'type': 'text', 'text': 'fresh'}], 'run_id': 's2_t1',
                                 'model': 'm1', 'close_session_id': sid, 'keep_session': True, 'timeout': 30}, nothing)
        sid2 = r3.get('session_id')
        check('session: close_session_id closes old session and removes workspace',
              sid2 != sid and sid not in state.workers[0].sessions and not ws_path.exists()
              and sid2 in state.workers[0].sessions, (sid, sid2, ws_path.exists()))

        # 5) LRU eviction caps cached sessions per worker and cleans evicted workspace.
        old_max = envd.MAX_CACHED_SESSIONS
        envd.MAX_CACHED_SESSIONS = 2
        try:
            ws2 = state.workers[0].sessions[sid2].workspace
            r4 = await state.op_run({'blocks': [{'type': 'text', 'text': 'third'}], 'run_id': 's3_t1',
                                     'keep_session': True, 'timeout': 30}, nothing)
            r5 = await state.op_run({'blocks': [{'type': 'text', 'text': 'fourth'}], 'run_id': 's4_t1',
                                     'keep_session': True, 'timeout': 30}, nothing)
            check('session: LRU eviction caps worker sessions and deletes oldest workspace',
                  len(state.workers[0].sessions) == 2 and sid2 not in state.workers[0].sessions
                  and not ws2.exists() and r4['session_id'] in state.workers[0].sessions
                  and r5['session_id'] in state.workers[0].sessions, list(state.workers[0].sessions))
        finally:
            envd.MAX_CACHED_SESSIONS = old_max

        # 6) _reap() closes expired sessions and removes their workspaces while keeping fresh ones.
        sids = list(state.workers[0].sessions)
        expired_id, fresh_id = sids[0], sids[1]
        expired_ws = state.workers[0].sessions[expired_id].workspace
        state.workers[0].sessions[expired_id].last_used -= envd.SESSION_IDLE_SECONDS + 10
        await state._reap()
        check('session: _reap closes expired session and keeps fresh one',
              expired_id not in state.workers[0].sessions and not expired_ws.exists()
              and fresh_id in state.workers[0].sessions, list(state.workers[0].sessions))

        # 7) Timeout on reused session discards it and replaces the worker.
        keep_id = fresh_id
        keep_ws = state.workers[0].sessions[keep_id].workspace
        try:
            await state.op_run({'blocks': [{'type': 'text', 'text': 'HANG'}], 'run_id': 's_hang',
                                'reuse_session_id': keep_id, 'keep_session': True, 'timeout': 0.5}, nothing)
            check('session: timeout on reused session raises timeout', False)
        except envd.rpc.RpcError as problem:
            check('session: timeout on reused session raises timeout and discards worker/workspace',
                  problem.code == 'timeout' and await until(lambda: not state.workers) and not keep_ws.exists(),
                  (problem.code, len(state.workers), keep_ws.exists()))
        await close(state)


async def test_profile_retention_prune():
    check('retention: default is 48h', envd._retention_seconds(None) == 48 * 3600, envd._retention_seconds(None))
    check('retention: custom hours parsed', envd._retention_seconds('24') == 24 * 3600, envd._retention_seconds('24'))
    check('retention: small positive value clamped to 1h', envd._retention_seconds('0.25') == 3600)
    check('retention: zero and negative disable pruning',
          envd._retention_seconds('0') == 0 and envd._retention_seconds('-12') == 0)
    check('retention: invalid or non-finite falls back to default',
          envd._retention_seconds('bogus') == 48 * 3600
          and envd._retention_seconds('nan') == 48 * 3600
          and envd._retention_seconds('inf') == 48 * 3600)

    def age(path, seconds_ago, now_wall):
        stamp = now_wall - seconds_ago
        os.utime(path, (stamp, stamp))

    with tempfile.TemporaryDirectory() as root:
        now_wall = time.time()
        old = 50 * 3600
        ancient = 100 * 3600
        fresh = 2 * 3600

        state = daemon(root)
        state.home = pathlib.Path(root) / 'home'
        data = state.home / '.gemini' / 'antigravity-acp'
        for sub in ('conversations', 'brain', 'annotations', 'crashes', 'log', 'cache', 'builtin', 'implicit'):
            (data / sub).mkdir(parents=True, exist_ok=True)

        # Core credentials & global indexes: must stay untouched even when ancient.
        core_files = [
            data / 'antigravity-oauth-token',
            data / 'installation_id',
            data / 'jetski_state.pbtxt',
            data / 'conversation_summaries.db',
            data / 'jetbox_summaries_proto.pb',
            data / 'cli.log',
            data / 'cache' / 'cached.bin',
            data / 'builtin' / 'skill.md',
            data / 'implicit' / 'item.pb',
        ]
        for path in core_files:
            path.write_bytes(b'core')
            age(path, ancient, now_wall)

        # Expired session artifacts (should be pruned).
        old_sid = '11111111-1111-1111-1111-111111111111'
        old_conv = data / 'conversations' / (old_sid + '.db')
        old_conv.write_bytes(b'x' * 2048)
        old_wal = data / 'conversations' / (old_sid + '.db-wal')
        old_wal.write_bytes(b'w' * 512)
        old_brain = data / 'brain' / old_sid
        (old_brain / 'nested').mkdir(parents=True)
        old_brain_file = old_brain / 'nested' / 'note.txt'
        old_brain_file.write_bytes(b'b' * 1024)
        old_annot = data / 'annotations' / (old_sid + '.pbtxt')
        old_annot.write_bytes(b'a' * 128)
        old_crash = data / 'crashes' / ('crash_99999_' + old_sid + '.log')
        old_crash.write_bytes(b'c' * 64)
        old_log = data / 'log' / 'acp-server-20261210_010203-99999.log'
        old_log.write_bytes(b'l' * 256)
        for path in (old_conv, old_wal, old_brain_file, old_brain / 'nested', old_brain, old_annot, old_crash, old_log):
            age(path, old, now_wall)

        # Fresh session artifacts (should be preserved).
        fresh_sid = '22222222-2222-2222-2222-222222222222'
        fresh_conv = data / 'conversations' / (fresh_sid + '.db')
        fresh_conv.write_bytes(b'fresh')
        fresh_brain = data / 'brain' / fresh_sid
        fresh_brain.mkdir()
        (fresh_brain / 'note.txt').write_bytes(b'fresh')
        fresh_annot = data / 'annotations' / (fresh_sid + '.pbtxt')
        fresh_annot.write_bytes(b'fresh')
        fresh_crash = data / 'crashes' / ('crash_88888_' + fresh_sid + '.log')
        fresh_crash.write_bytes(b'fresh')
        fresh_log = data / 'log' / 'acp-server-20261212_010203-88888.log'
        fresh_log.write_bytes(b'fresh')
        for path in (fresh_conv, fresh_brain / 'note.txt', fresh_brain, fresh_annot, fresh_crash, fresh_log):
            age(path, fresh, now_wall)

        # Expired session that is still open or pending close on an active worker (must be preserved).
        active_sid = '33333333-3333-3333-3333-333333333333'
        pending_sid = '44444444-4444-4444-4444-444444444444'
        active_pid = 424242
        worker = envd.Worker(1)
        worker.client = type('FakeClient', (), {'alive': True, 'process': type('P', (), {'pid': active_pid})()})()
        worker_ws = pathlib.Path(root) / 'ws'
        worker_ws.mkdir()
        worker.sessions[active_sid] = envd.CachedSession(None, worker_ws, 'm1', None)
        worker.pending_close.add(pending_sid)
        state.workers.append(worker)

        active_conv = data / 'conversations' / (active_sid + '.db')
        active_conv.write_bytes(b'active')
        active_brain = data / 'brain' / active_sid
        active_brain.mkdir()
        active_annot = data / 'annotations' / (pending_sid + '.pbtxt')
        active_annot.write_bytes(b'pending')
        active_log = data / 'log' / ('acp-server-20261210_010203-%d.log' % active_pid)
        active_log.write_bytes(b'active-log')
        for path in (active_conv, active_brain, active_annot, active_log):
            age(path, old, now_wall)

        # Directory with old top-level mtime but a recent nested file (must be preserved).
        mixed_sid = '55555555-5555-5555-5555-555555555555'
        mixed_brain = data / 'brain' / mixed_sid
        (mixed_brain / 'sub').mkdir(parents=True)
        mixed_nested = mixed_brain / 'sub' / 'recent.txt'
        mixed_nested.write_bytes(b'recent')
        age(mixed_nested, fresh, now_wall)
        age(mixed_brain / 'sub', old, now_wall)
        age(mixed_brain, old, now_wall)

        # Symlink pointing outside the profile (must never be followed or deleted).
        outside = pathlib.Path(root) / 'outside.txt'
        outside.write_bytes(b'keep-me')
        age(outside, ancient, now_wall)
        symlink_entry = data / 'conversations' / '66666666-6666-6666-6666-666666666666.db'
        os.symlink(outside, symlink_entry)

        # Disabled retention (0) removes nothing.
        state.profile_retention_seconds = 0
        check('prune: retention=0 disables pruning', state._prune_profile(now_wall) == (0, 0) and old_conv.exists())

        # Deferred while usage_running or login_running is True.
        state.profile_retention_seconds = 48 * 3600
        state.usage_running = True
        await state._reap()
        check('prune: deferred while usage_running is True',
              old_conv.exists() and getattr(state, '_last_profile_sweep', None) is None)
        state.usage_running = False
        state.login_running = True
        await state._reap()
        check('prune: deferred while login_running is True',
              old_conv.exists() and getattr(state, '_last_profile_sweep', None) is None)
        state.login_running = False

        # Run actual prune through _reap() and verify every keep/delete rule.
        await state._reap()
        check('prune: expired session files, crash log and dead worker log removed',
              not old_conv.exists() and not old_wal.exists() and not old_brain.exists()
              and not old_annot.exists() and not old_crash.exists() and not old_log.exists())
        check('prune: fresh session files and logs preserved',
              fresh_conv.exists() and fresh_brain.exists() and fresh_annot.exists()
              and fresh_crash.exists() and fresh_log.exists())
        check('prune: active sessions, pending_close and active worker log preserved',
              active_conv.exists() and active_brain.exists() and active_annot.exists() and active_log.exists())
        check('prune: brain dir with recent nested file preserved',
              mixed_brain.exists() and mixed_nested.exists())
        check('prune: credentials, global indexes and sibling dirs untouched',
              all(path.exists() for path in core_files))
        check('prune: symlink not deleted and outside target intact',
              symlink_entry.is_symlink() and outside.exists())

        # Interval throttling: another newly aged file is not swept until PROFILE_SWEEP_INTERVAL elapses.
        extra_old = data / 'conversations' / '77777777-7777-7777-7777-777777777777.db'
        extra_old.write_bytes(b'extra')
        age(extra_old, old, now_wall)
        await state._reap()
        check('prune: _reap respects sweep interval before sweeping again', extra_old.exists())
        state._last_profile_sweep -= envd.PROFILE_SWEEP_INTERVAL + 1
        await state._reap()
        check('prune: _reap sweeps again once sweep interval elapses', not extra_old.exists())


def test_gateway_agent_provisioning():
    """Custom tool-free ACP agent definition and worker_argv selection."""
    check('acp agent: default, empty disable, custom slug and invalid fallback',
          envd._acp_agent_name(None) == 'gateway'
          and envd._acp_agent_name('') == ''
          and envd._acp_agent_name('  ') == ''
          and envd._acp_agent_name('custom_1') == 'custom_1'
          and envd._acp_agent_name('../bad') == 'gateway')

    with tempfile.TemporaryDirectory() as root:
        base = pathlib.Path(root) / 'home' / '.gemini'
        state = envd.Daemon.__new__(envd.Daemon)
        state.name = 'test'
        state.runtime = {'path': '/usr/local/bin/antigravity'}
        state.acp_agent = 'gateway'
        original, envd.gemini_dir = envd.gemini_dir, lambda name: base
        try:
            check('acp agent: worker_argv passes --agent gateway and disables default customizations',
                  state.worker_argv() == [
                      '/usr/local/bin/antigravity', 'acp', '--gemini-dir', str(base),
                      '--app-data-dir', 'antigravity-acp', '--agent', 'gateway',
                      '--include-default-customizations=false',
                  ], state.worker_argv())
            check('acp agent: login argv stays on default CLI without --agent',
                  state.argv('--login') == [
                      '/usr/local/bin/antigravity', 'acp', '--gemini-dir', str(base),
                      '--app-data-dir', 'antigravity-acp', '--login',
                  ], state.argv('--login'))

            target = state._ensure_gateway_agent()
            expected = base / 'config' / 'agents' / 'gateway.md'
            check('acp agent: writes gateway.md under .gemini/config/agents with mode 0600',
                  target == expected and expected.is_file()
                  and (expected.stat().st_mode & 0o777) == 0o600
                  and 'mainAgent: true' in expected.read_text(encoding='utf-8')
                  and 'tools: []' in expected.read_text(encoding='utf-8')
                  and 'excludeDefaultComponents: true' in expected.read_text(encoding='utf-8')
                  and 'disallowedTools:' not in expected.read_text(encoding='utf-8'), target)

            stamp = expected.stat().st_mtime - 60
            os.utime(expected, (stamp, stamp))
            state._ensure_gateway_agent()
            check('acp agent: repeating when unchanged does not rewrite',
                  abs(expected.stat().st_mtime - stamp) < 1e-3)

            expected.write_text('stale content', encoding='utf-8')
            state._ensure_gateway_agent()
            check('acp agent: drifted gateway.md is restored',
                  expected.read_text(encoding='utf-8') == envd.GATEWAY_AGENT_MD)

            state.acp_agent = 'custom'
            custom_path = base / 'config' / 'agents' / 'custom.md'
            check('acp agent: non-managed custom name is not overwritten',
                  state._ensure_gateway_agent() is None and not custom_path.exists()
                  and '--agent' in state.worker_argv() and 'custom' in state.worker_argv())

            state.acp_agent = ''
            check('acp agent: empty AGW_ACP_AGENT falls back to default agent argv',
                  state._ensure_gateway_agent() is None and '--agent' not in state.worker_argv(),
                  state.worker_argv())
        finally:
            envd.gemini_dir = original


async def test_session_wait_and_worker_balance():
    """Warm sessions wait briefly for their busy worker instead of cold-starting, fall back after
    `session_wait_seconds`, clean up `waiters` on cancel, and cold starts spread across idle workers."""
    with tempfile.TemporaryDirectory() as root:
        state = daemon(root, workers=2)
        state.session_wait_seconds = 5.0

        # 1) Create a warm session on worker 1.
        r1 = await state.op_run({'blocks': [{'type': 'text', 'text': 'seed'}], 'run_id': 'w_seed',
                                 'model': 'm1', 'keep_session': True, 'timeout': 30}, nothing)
        sid = r1['session_id']
        w1 = state.workers[0]
        check('session wait: seed session opened on worker 1', sid in w1.sessions and w1.waiters == 0)

        # 2) Occupy worker 1 with a SLOW turn, then request warm reuse of `sid` while worker 2 could be spawned.
        busy_task, busy_seen = start(state, 'w_busy', 'SLOW')
        check('session wait: blocking turn started on worker 1',
              await until(lambda: busy_seen['updates'] >= 2) and busy_seen['worker'] == 1, busy_seen)
        reuse_seen = {'worker': None}
        reuse_task = asyncio.create_task(state.op_run(
            {'blocks': [{'type': 'text', 'text': 'warm follow-up'}], 'run_id': 'w_reuse',
             'model': 'm1', 'reuse_session_id': sid, 'keep_session': True, 'timeout': 30},
            lambda evt: reuse_seen.__setitem__('worker', evt.get('worker')) if evt.get('type') == 'started' else None))
        check('session wait: warm reuse waits on worker 1 without spawning worker 2',
              await until(lambda: w1.waiters == 1, 3) and len(state.workers) == 1, (w1.waiters, len(state.workers)))
        # Release worker 1; the waiting warm session should resume and reuse `sid` cleanly.
        await state.op_cancel({'run_id': 'w_busy'}, nothing)
        _, reuse_out = await asyncio.gather(finished(busy_task), finished(reuse_task))
        check('session wait: resumed warm session on worker 1 after brief wait',
              isinstance(reuse_out, dict) and reuse_out.get('reused') is True and reuse_out.get('session_id') == sid
              and reuse_seen['worker'] == 1 and w1.waiters == 0 and len(state.workers) == 1,
              (reuse_out, reuse_seen, w1.waiters, len(state.workers)))

        # 3) If owner stays busy past `session_wait_seconds` while another worker can serve, fall back to session-miss.
        state.session_wait_seconds = 0.25
        busy2, seen2 = start(state, 'w_busy2', 'SLOW')
        await until(lambda: seen2['updates'] >= 2)
        t0 = time.monotonic()
        miss_task = asyncio.create_task(state.op_run(
            {'blocks': [{'type': 'text', 'text': 'timeout reuse'}], 'run_id': 'w_miss',
             'model': 'm1', 'reuse_session_id': sid, 'keep_session': True, 'timeout': 30}, nothing))
        miss_out = await finished(miss_task)
        elapsed = time.monotonic() - t0
        check('session wait: falls back to session-miss after wait budget expires and clears waiters',
              miss_out == 'session-miss' and elapsed >= 0.2 and w1.waiters == 0, (miss_out, round(elapsed, 2), w1.waiters))

        # 4) Cancelling while waiting in acquire_session drops cleanly and clears waiters.
        state.session_wait_seconds = 10.0
        cancel_task = asyncio.create_task(state.op_run(
            {'blocks': [{'type': 'text', 'text': 'cancel reuse'}], 'run_id': 'w_cancel_wait',
             'model': 'm1', 'reuse_session_id': sid, 'keep_session': True, 'timeout': 30}, nothing))
        await until(lambda: w1.waiters == 1, 3)
        ans = await state.op_cancel({'run_id': 'w_cancel_wait'}, nothing)
        cancel_out = await finished(cancel_task)
        check('session wait: cancel while waiting resets waiters',
              ans == {'found': True} and cancel_out == 'cancelled' and w1.waiters == 0, (ans, cancel_out, w1.waiters))

        # 5) While worker 1 is busy, a cold turn spawns worker 2; once both idle with equal session counts,
        # cold turns alternate (longest-idle first) instead of piling onto worker 1.
        cold_w2, seen_w2 = start(state, 'w_spawn2', 'plain')
        await finished(cold_w2)
        await state.op_cancel({'run_id': 'w_busy2'}, nothing)
        await finished(busy2)
        check('worker balance: both workers exist and are idle', len(state.workers) == 2 and all(not w.busy for w in state.workers))
        w1, w2 = state.workers[0], state.workers[1]
        # Give both workers the same session count (1 each) and make worker 2 older-idle than worker 1.
        r_w2_seed = await state.op_run({'blocks': [{'type': 'text', 'text': 'seed w2'}], 'run_id': 'w2_seed',
                                        'keep_session': True, 'timeout': 30}, nothing)
        check('worker balance: fewer-sessions worker 2 picked first', r_w2_seed['session_id'] in w2.sessions)
        w1.idle_since = time.monotonic()
        w2.idle_since = w1.idle_since - 10.0
        pick_seen = {'worker': None}
        await state.op_run({'blocks': [{'type': 'text', 'text': 'pick oldest idle'}], 'run_id': 'w_rr',
                            'timeout': 30},
                           lambda evt: pick_seen.__setitem__('worker', evt.get('worker')) if evt.get('type') == 'started' else None)
        check('worker balance: equal session count picks longest-idle worker instead of always worker 1',
              pick_seen['worker'] == 2, pick_seen)
        await close(state)


async def test_dedicated_worker_scaleout_for_active_sessions():
    """New persistent conversations scale out to dedicated workers instead of piling onto an idle
    worker holding a recently active warm session, while ephemeral runs and aged sessions reuse."""
    with tempfile.TemporaryDirectory() as root:
        state = daemon(root, workers=3)
        state.active_session_protect_seconds = 300.0

        # 1) Session A starts on worker 1 and becomes idle with an active warm session.
        w_a = {'worker': None}
        r_a = await state.op_run(
            {'blocks': [{'type': 'text', 'text': 'session A turn 1'}], 'run_id': 'sc_a1',
             'model': 'm1', 'keep_session': True, 'timeout': 30},
            lambda evt: w_a.__setitem__('worker', evt.get('worker')) if evt.get('type') == 'started' else None)
        sid_a = r_a['session_id']
        check('scaleout: session A opens on worker 1', w_a['worker'] == 1 and len(state.workers) == 1)

        # 2) While worker 1 is idle (between turns), new persistent Session B scales out to worker 2.
        w_b = {'worker': None}
        r_b = await state.op_run(
            {'blocks': [{'type': 'text', 'text': 'session B turn 1'}], 'run_id': 'sc_b1',
             'model': 'm1', 'keep_session': True, 'timeout': 30},
            lambda evt: w_b.__setitem__('worker', evt.get('worker')) if evt.get('type') == 'started' else None)
        sid_b = r_b['session_id']
        check('scaleout: new persistent session B spawns dedicated worker 2 instead of colliding on worker 1',
              w_b['worker'] == 2 and len(state.workers) == 2
              and sid_a in state.workers[0].sessions and sid_b in state.workers[1].sessions,
              (w_b, len(state.workers)))

        # 3) Concurrent overlapping warm follow-ups of A and B run in parallel with zero waiter queueing.
        seen_a2, seen_b2 = {'worker': None}, {'worker': None}
        t_a2 = asyncio.create_task(state.op_run(
            {'blocks': [{'type': 'text', 'text': 'session A turn 2'}], 'run_id': 'sc_a2',
             'model': 'm1', 'reuse_session_id': sid_a, 'keep_session': True, 'timeout': 30},
            lambda evt: seen_a2.__setitem__('worker', evt.get('worker')) if evt.get('type') == 'started' else None))
        t_b2 = asyncio.create_task(state.op_run(
            {'blocks': [{'type': 'text', 'text': 'session B turn 2'}], 'run_id': 'sc_b2',
             'model': 'm1', 'reuse_session_id': sid_b, 'keep_session': True, 'timeout': 30},
            lambda evt: seen_b2.__setitem__('worker', evt.get('worker')) if evt.get('type') == 'started' else None))
        res_a2, res_b2 = await asyncio.gather(finished(t_a2), finished(t_b2))
        check('scaleout: concurrent warm follow-ups of A and B stay warm on separate workers',
              isinstance(res_a2, dict) and res_a2.get('reused') is True and seen_a2['worker'] == 1
              and isinstance(res_b2, dict) and res_b2.get('reused') is True and seen_b2['worker'] == 2
              and all(w.waiters == 0 for w in state.workers),
              (res_a2, res_b2, seen_a2, seen_b2))

        # 4) Ephemeral (keep_session=False) run reuses an idle worker without spawning worker 3.
        seen_eph = {'worker': None}
        await state.op_run(
            {'blocks': [{'type': 'text', 'text': 'ephemeral compact'}], 'run_id': 'sc_eph',
             'model': 'm1', 'keep_session': False, 'timeout': 30},
            lambda evt: seen_eph.__setitem__('worker', evt.get('worker')) if evt.get('type') == 'started' else None)
        check('scaleout: ephemeral run reuses existing idle worker without spawning worker 3',
              seen_eph['worker'] in (1, 2) and len(state.workers) == 2, (seen_eph, len(state.workers)))

        # 4b) Persistent run with explicit prefer_dedicated=False (e.g. sibling guardian branch)
        # reuses an existing idle worker instead of spawning worker 3.
        seen_shared = {'worker': None}
        r_shared = await state.op_run(
            {'blocks': [{'type': 'text', 'text': 'guardian sibling branch'}], 'run_id': 'sc_shared',
             'model': 'm1', 'keep_session': True, 'prefer_dedicated': False, 'timeout': 30},
            lambda evt: seen_shared.__setitem__('worker', evt.get('worker')) if evt.get('type') == 'started' else None)
        sid_shared = r_shared['session_id']
        check('scaleout: prefer_dedicated=False keeps session on existing idle worker without spawning worker 3',
              seen_shared['worker'] in (1, 2) and len(state.workers) == 2
              and any(sid_shared in w.sessions for w in state.workers), (seen_shared, len(state.workers)))
        # Clean up the extra shared session via close_session_ids so subsequent assertions see exact counts.
        ws_shared = next(w.sessions[sid_shared].workspace for w in state.workers if sid_shared in w.sessions)
        await state.op_run(
            {'blocks': [{'type': 'text', 'text': 'close extra'}], 'run_id': 'sc_close_extra',
             'model': 'm1', 'keep_session': False, 'close_session_ids': [sid_shared], 'timeout': 30}, nothing)
        check('scaleout: close_session_ids closes extra cached session and removes workspace',
              all(sid_shared not in w.sessions for w in state.workers) and not ws_shared.exists(),
              (sid_shared, ws_shared.exists()))

        # 5) Once worker 2's session ages past protect window, a new persistent session C reuses worker 2.
        state.workers[1].sessions[sid_b].last_used = time.monotonic() - 360.0
        seen_c = {'worker': None}
        await state.op_run(
            {'blocks': [{'type': 'text', 'text': 'session C turn 1'}], 'run_id': 'sc_c1',
             'model': 'm1', 'keep_session': True, 'timeout': 30},
            lambda evt: seen_c.__setitem__('worker', evt.get('worker')) if evt.get('type') == 'started' else None)
        check('scaleout: persistent session C reuses worker whose warm session aged past protect window',
              seen_c['worker'] == 2 and len(state.workers) == 2, (seen_c, len(state.workers)))

        # 6) When pool reaches max_workers (3) with all active, a 4th persistent session falls back cleanly
        # to the least-loaded idle worker (worker 1 or 3, having 1 session vs worker 2 having 2).
        r_d = await state.op_run(
            {'blocks': [{'type': 'text', 'text': 'session D turn 1'}], 'run_id': 'sc_d1',
             'model': 'm1', 'keep_session': True, 'timeout': 30}, nothing)
        check('scaleout: session D scales to max_workers=3', len(state.workers) == 3 and r_d['session_id'] in state.workers[2].sessions)
        seen_e = {'worker': None}
        await state.op_run(
            {'blocks': [{'type': 'text', 'text': 'session E turn 1'}], 'run_id': 'sc_e1',
             'model': 'm1', 'keep_session': True, 'timeout': 30},
            lambda evt: seen_e.__setitem__('worker', evt.get('worker')) if evt.get('type') == 'started' else None)
        check('scaleout: at max_workers cap, falls back to least-loaded idle worker',
              seen_e['worker'] in (1, 3) and len(state.workers) == 3, (seen_e, len(state.workers)))
        await close(state)


async def main():
    test_usage_answer()
    test_usage_command()
    test_profile_link()
    test_gateway_agent_provisioning()
    await test_usage_not_beside_a_turn()
    await test_notices_are_taken()
    await test_stateful_sessions()
    await test_session_wait_and_worker_balance()
    await test_dedicated_worker_scaleout_for_active_sessions()
    await test_profile_retention_prune()
    await test_cancel_keeps_the_worker()
    await test_request_during_wind_down()
    await test_silent_worker_is_replaced()
    await test_silent_twice()
    await test_stubborn_agent()
    await test_cancel_while_queued()
    await test_deadline_replaces_the_worker()


sys.stdout = Screen(sys.stdout)
asyncio.run(main())
print('\n%s' % ('ENVD CHECKS PASSED' if not failures else 'ENVD CHECKS FAILED: %s' % failures))
sys.exit(1 if failures else 0)
