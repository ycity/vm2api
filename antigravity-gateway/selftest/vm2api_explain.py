"""Ask vm2api to dry-run its scheduler for one request shape and print why each node was dropped.

Usage on the host, as root:   python3 -I -B vm2api_explain.py <model> <api_key_id|-> <protocol> [provider]
Prints node keys, reasons and details only; no key values."""
import json
import sys
import urllib.request
from pathlib import Path

ADMIN = [line.split('=', 1)[1].strip().strip('"').strip("'") for line in Path('/opt/vm2api/.env').read_text().splitlines()
         if line.startswith('VM2API_API_KEY=')][0]
model, key_id, protocol = sys.argv[1], sys.argv[2], sys.argv[3]
body = {'model': model, 'protocol': protocol}
if key_id != '-':
    body['api_key_id'] = key_id
if len(sys.argv) > 4:
    body['provider'] = sys.argv[4]
request = urllib.request.Request('http://127.0.0.1:8787/api/panel/scheduler/explain', method='POST',
                                 data=json.dumps(body).encode(),
                                 headers={'Authorization': 'Bearer ' + ADMIN, 'Content-Type': 'application/json'})
with urllib.request.urlopen(request, timeout=60) as response:
    result = json.loads(response.read())
data = result.get('data') or result
for field in ('origin_pool_id', 'resolved_pool_id', 'resolved_pool_name', 'fallback_chain', 'config_version', 'error'):
    print('%-18s %s' % (field, data.get(field)))
print('session_gate       %s' % {k: data.get('session_gate', {}).get(k) for k in ('held', 'queue_depth', 'queue_max')})
for item in data.get('order') or []:
    print('order    %-34s conc %s/%s selected %s' % (item.get('node_key'), item.get('in_flight'), item.get('max_conc'), item.get('selected')))
for item in data.get('excluded') or []:
    print('excluded %-34s pool %s reason %s detail %s' % (item.get('node_key'), item.get('pool_id'), item.get('reason'), item.get('detail')))
if not data.get('order') and not data.get('excluded'):
    print('(no order and no excluded lists)')
