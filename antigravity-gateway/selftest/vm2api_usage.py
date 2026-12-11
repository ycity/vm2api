"""Summarise what vm2api recorded about requests: counts per key, protocol, model and outcome.

Usage on the host, as root:   python3 -I -B vm2api_usage.py [limit]
Prints key names, model names, outcomes, token counts and durations; no key values, no addresses."""
import json
import sys
import urllib.request
from collections import OrderedDict
from pathlib import Path

ADMIN = [line.split('=', 1)[1].strip().strip('"').strip("'") for line in Path('/opt/vm2api/.env').read_text().splitlines()
         if line.startswith('VM2API_API_KEY=')][0]
limit = sys.argv[1] if len(sys.argv) > 1 else '60'
request = urllib.request.Request('http://127.0.0.1:8787/api/panel/usage-logs?limit=' + limit, headers={'Authorization': 'Bearer ' + ADMIN})
with urllib.request.urlopen(request, timeout=60) as response:
    body = json.loads(response.read())
logs = (body.get('data') or {}).get('logs') or []
groups = OrderedDict()
for entry in logs:
    state = entry.get('errorCode') or entry.get('finalState') or str(entry.get('statusCode'))
    key = (entry.get('keyName'), entry.get('protocol'), entry.get('model'), entry.get('originalModel'), state)
    row = groups.setdefault(key, {'n': 0, 'ms': [], 'first': [], 'in': 0, 'out': 0})
    row['n'] += 1
    for field, store in (('durationMs', 'ms'), ('firstByteMs', 'first')):
        value = entry.get(field)
        if isinstance(value, (int, float)) and value:
            row[store].append(value)
    for field in ('inputTokens', 'outputTokens'):
        value = entry.get(field)
        if isinstance(value, (int, float)):
            row['in' if field == 'inputTokens' else 'out'] += value
print('%d log entries from %s to %s (UTC)' % (len(logs), logs[-1].get('createdAt') if logs else '-', logs[0].get('createdAt') if logs else '-'))
print('%-13s %-9s %-32s %-16s %-22s %3s %7s %7s %8s %8s' % (
    'key', 'protocol', 'model asked', 'model upstream', 'outcome', 'n', 'min ms', 'max ms', 'in tok', 'out tok'))
for (key_name, protocol, model, original, state), row in groups.items():
    print('%-13s %-9s %-32s %-16s %-22s %3d %7s %7s %8d %8d' % (
        str(key_name), str(protocol), str(model)[:32], str(original)[:16], str(state)[:22], row['n'],
        min(row['ms']) if row['ms'] else '-', max(row['ms']) if row['ms'] else '-', row['in'], row['out']))
