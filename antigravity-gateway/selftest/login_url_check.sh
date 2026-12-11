#!/bin/sh
# What does the official CLI's sign-in link look like? A throwaway account in a network namespace that
# reaches nothing starts `acp --login` once; the link is summarised (parameter names and value lengths
# only, since the values belong to an abandoned attempt) and checked against the shape vm2api accepts
# (lib/gemini/routes.mjs officialGeminiAuthUrl). Nothing here touches a real environment.
set -eu
umask 077
PROBE=agwprobe
BASE=/run/$PROBE
OUT=$(mktemp /root/.agw-login-url.XXXXXX)
cleanup() {
  userdel "$PROBE" 2>/dev/null || true
  rm -rf "$BASE" "$OUT"
}
trap cleanup EXIT
useradd --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin "$PROBE"
UID_P=$(id -u "$PROBE")
GID_P=$(id -g "$PROBE")
mkdir -m 0700 "$BASE" "$BASE/home" "$BASE/tmp" "$BASE/work"
chown -R "$PROBE:$PROBE" "$BASE"
RUNTIME=$(/usr/local/bin/agw runtime info | python3 -c 'import json,sys; print(json.load(sys.stdin)["path"])')
{
  echo "runtime: $RUNTIME"
  timeout 150 unshare -n -- sh -c '
    ip link set lo up 2>/dev/null || true
    exec setpriv --reuid='"$UID_P"' --regid='"$GID_P"' --init-groups env -i \
      PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
      HOME='"$BASE"'/home GEMINI_HOME='"$BASE"'/home/.gemini TMPDIR='"$BASE"'/tmp \
      SSH_CONNECTION="127.0.0.1 0 127.0.0.1 0" AGY_ACP_FORCE_FILE_STORAGE=1 AGY_CLI_DISABLE_AUTO_UPDATE=true \
      PYTHONUNBUFFERED=1 ELECTRON_RUN_AS_NODE=1 HTTPS_PROXY=http://127.0.0.1:9 HTTP_PROXY=http://127.0.0.1:9 \
      NO_PROXY=127.0.0.1,localhost LANG=C.UTF-8 SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt \
      "$0" acp --gemini-dir '"$BASE"'/home/.gemini --app-data-dir antigravity-acp --login
  ' "$RUNTIME" </dev/null >"$OUT.raw" 2>&1 || echo "exit: $?"
} 2>&1 | sed -E 's/[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+/<email>/g' | cut -c1-300
python3 - "$OUT.raw" <<'PY'
import re, sys
from urllib.parse import urlsplit, parse_qsl

text = open(sys.argv[1], encoding='utf-8', errors='replace').read()
found = re.search(r'https://accounts\.google\.com/\S+', text)
if not found:
    print('no accounts.google.com link in the output; first lines:')
    for line in text.strip().splitlines()[:12]:
        print('  |', re.sub(r'[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+', '<email>', line)[:200])
    sys.exit(2)
url = urlsplit(found.group(0))
query = parse_qsl(url.query, keep_blank_values=True)
print('link: %s%s' % (url.scheme + '://' + url.netloc, url.path))
for name, value in query:
    print('  %-24s len %d%s' % (name, len(value), ' = ' + value if name in ('redirect_uri', 'response_type', 'code_challenge_method', 'scope', 'access_type', 'prompt') else ''))
names = dict(query)
checks = [
    ('origin is accounts.google.com', url.scheme == 'https' and url.netloc == 'accounts.google.com'),
    ('path /o/oauth2/auth', url.path == '/o/oauth2/auth'),
    ('no username/password/fragment', not (url.username or url.password or url.fragment)),
    ('redirect_uri', names.get('redirect_uri') == 'https://antigravity.google/oauth-callback'),
    ('response_type=code', names.get('response_type') == 'code'),
    ('code_challenge_method=S256', names.get('code_challenge_method') == 'S256'),
    ('has state', bool(names.get('state'))),
    ('has code_challenge', bool(names.get('code_challenge'))),
]
bad = [label for label, ok in checks if not ok]
print('vm2api would %s this link' % ('ACCEPT' if not bad else 'REJECT: ' + ', '.join(bad)))
lines = [re.sub(r'[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+', '<email>', line)[:160] for line in text.strip().splitlines()]
print('output lines: %d' % len(lines))
for line in lines[:8]:
    print('  |', re.sub(r'https://accounts\.google\.com/\S+', '<link>', line))
PY
