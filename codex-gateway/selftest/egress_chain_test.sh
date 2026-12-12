#!/usr/bin/env bash
# End-to-end egress chain verification using an ephemeral local proxy (no external account needed).
# Creates a temporary environment, verifies PrivateNetwork blocks direct access while relay ->
# egress -> proxy reaches HTTPS, runs official `codex app-server` initialize + account/read inside
# the sandbox, checks isolation, and deletes the temporary environment cleanly.
set -euo pipefail
[ "$(id -u)" = 0 ] || { echo "run as root" >&2; exit 1; }
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_NAME="selftest-cgw-$$"
ENV_NAME="${ENV_NAME:0:20}"
PORT="$((39000 + ($$ % 10000)))"
USER_TOK="cgwtest"
PASS_TOK="p$(head -c 8 /dev/urandom | od -An -tx1 | tr -d ' \n')"

PROXY_PID=""
cleanup() {
  if [ -n "$PROXY_PID" ]; then kill "$PROXY_PID" 2>/dev/null || true; fi
  cgw env remove "$ENV_NAME" --yes >/dev/null 2>&1 || true
}
trap cleanup EXIT

python3 -I -B /opt/codex-gateway/tests/testproxy.py --host 127.0.0.1 --port "$PORT" --user "$USER_TOK" --password "$PASS_TOK" &
PROXY_PID=$!
sleep 0.5

printf 'http://%s:%s@127.0.0.1:%d\n' "$USER_TOK" "$PASS_TOK" "$PORT" | cgw env create "$ENV_NAME" --max-workers 1 >/dev/null
for _ in $(seq 1 50); do
  [ -S "/run/codex-gateway/envs/${ENV_NAME}/env.sock" ] && break
  sleep 0.2
done

echo "== isolation check"
bash "$HERE/iso_check.sh" "$ENV_NAME"

echo "== daemon ping & official codex app-server handshake"
cgw env ping "$ENV_NAME"
cgw env status "$ENV_NAME" --auth

echo "== egress probe"
cgw env probe "$ENV_NAME"

echo "EGRESS CHAIN SELFTEST PASSED"
