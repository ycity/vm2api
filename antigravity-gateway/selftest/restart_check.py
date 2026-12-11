"""The environment daemon restarts under the gateway: the next request must not suffer.

Usage on the host, as root:   python3 -I -B restart_check.py <environment name>
Restarts the environment's service twice, so no request should be in flight while it runs. Four real
model calls; prints statuses only, no key."""
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request

BASE = 'http://127.0.0.1:8791'
KEY = json.load(open('/etc/antigravity-gateway/gateway.json'))['api_keys'][0]
UNIT = 'antigravity-env-%s.service' % (sys.argv[1] if len(sys.argv) > 1 else 'acc1')
failures = []


def ask(word):
    """(status, error code or None, seconds) of one small request."""
    request = urllib.request.Request(BASE + '/v1/chat/completions', method='POST', data=json.dumps({
        'model': 'gemini-4-neon', 'messages': [{'role': 'user', 'content': 'Reply with the single word %s.' % word}]}).encode(),
        headers={'Authorization': 'Bearer ' + KEY, 'Content-Type': 'application/json'})
    started = time.time()
    try:
        with urllib.request.urlopen(request, timeout=240) as response:
            body = json.loads(response.read())
            text = ((body.get('choices') or [{}])[0].get('message') or {}).get('content') or ''
            return response.status, (None if word.lower() in text.lower() else 'wrong answer: %r' % text[:40]), time.time() - started
    except urllib.error.HTTPError as problem:
        body = json.loads(problem.read() or b'{}')
        return problem.code, (body.get('error') or {}).get('code'), time.time() - started


def status():
    request = urllib.request.Request(BASE + '/admin/status', headers={'Authorization': 'Bearer ' + KEY})
    with urllib.request.urlopen(request, timeout=30) as reply:
        return json.loads(reply.read())['environments'][0]


def check(label, condition, detail=''):
    print('%-4s %s%s' % ('ok' if condition else 'FAIL', label, '' if condition else '   <- ' + str(detail)[:300]), flush=True)
    if not condition:
        failures.append(label)


def main():
    state = status()
    check('before: one request is answered', ask('PINEAPPLE')[:2] == (200, None))
    before = status()['failed']
    subprocess.run(['systemctl', 'restart', UNIT], check=True)
    # systemd calls the unit active once its process exists; the daemon still has to check its runtime
    # and open its socket. A request in that window may be refused, but only cleanly.
    started, outcomes = time.time(), []
    while True:
        outcome = ask('MANGO')
        outcomes.append(outcome[:2])
        if outcome[:2] != (503, 'environment_unreachable') or time.time() - started > 30:
            break
        time.sleep(0.2)
    check('right after a restart: a request is answered, or cleanly refused while the daemon starts (%d refusals, %.1fs)' % (
        len(outcomes) - 1, time.time() - started), all(item in ((200, None), (503, 'environment_unreachable')) for item in outcomes), outcomes)
    check('and it is answered as soon as the daemon listens (%.1fs)' % outcome[2], outcome[:2] == (200, None), outcome)
    after = status()
    check('the restart leaves the environment usable, not on hold', after['state'] == 'idle' and after['in_flight'] == 0, after)
    check('only the requests that found the daemon down count as failures', after['failed'] - before == len(outcomes) - 1, (before, after['failed'], outcomes))
    subprocess.run(['systemctl', 'restart', UNIT], check=True)
    time.sleep(3)
    third = ask('PAPAYA')
    check('once the daemon listens again, the first request goes through (%.1fs)' % third[2], third[:2] == (200, None), third)
    print('\n%s' % ('RESTART CHECKS PASSED' if not failures else 'RESTART CHECKS FAILED: %s' % failures))
    return 0 if not failures else 1


if __name__ == '__main__':
    raise SystemExit(main())
