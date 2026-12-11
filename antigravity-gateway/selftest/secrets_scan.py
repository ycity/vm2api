"""Count how often a secret appears in the gateway's journals. Prints labels and counts only.

Usage on the host, as root:   python3 -I -B secrets_scan.py [lines]
Secrets looked for: the gateway's own API key, each environment's proxy address, user and password,
and vm2api's admin key when vm2api is installed here. Each is read on the host and held in memory.
The journals read are those of the gateway, its privileged helper and every environment's two services."""
import json
import subprocess
import sys
from pathlib import Path
from urllib.parse import urlsplit

registry_path = Path('/etc/antigravity-gateway/envs.json')
registry = json.loads(registry_path.read_text()) if registry_path.exists() else {}
secrets = {}
gateway = json.loads(Path('/etc/antigravity-gateway/gateway.json').read_text())
for index, key in enumerate(gateway.get('api_keys') or []):
    secrets['gateway key #%d' % index] = key
for proxy_file in sorted(Path('/etc/antigravity-gateway/envs').glob('*.proxy')):
    proxy = urlsplit(proxy_file.read_text().strip())
    secrets['%s: address' % proxy_file.name] = '%s:%s' % (proxy.hostname, proxy.port)
    secrets['%s: password' % proxy_file.name] = proxy.password or ''
    secrets['%s: user' % proxy_file.name] = proxy.username or ''
vm2api_env = Path('/opt/vm2api/.env')
if vm2api_env.exists():
    for line in vm2api_env.read_text().splitlines():
        if line.startswith('VM2API_API_KEY='):
            secrets['vm2api admin key'] = line.split('=', 1)[1].strip().strip('"').strip("'")

command = ['journalctl', '--no-pager', '-o', 'cat', '-t', 'agw-gateway', '-t', 'agw-hostadmin']
for name in sorted((registry.get('envs') or {})):
    command += ['-t', 'agw-env-%s' % name, '-t', 'agw-egress-%s' % name]
if len(sys.argv) > 1:
    command += ['-n', sys.argv[1]]
text = subprocess.run(command, capture_output=True, text=True, timeout=120).stdout
print('journal lines read: %d' % text.count('\n'))
found = 0
for label in sorted(secrets):
    value = secrets[label]
    if not value:
        print('%-28s (empty, not looked for)' % label)
        continue
    count = text.count(value)
    found += count
    print('%-28s %d occurrence(s)' % (label, count))
print('SECRETS SCAN: %s' % ('clean' if not found else 'FOUND %d' % found))
sys.exit(1 if found else 0)
