#!/bin/bash
# Egress chain check for the Antigravity gateway: in-environment relay -> egress process -> upstream proxy -> target.
# Uses a throwaway test proxy on loopback and a temporary environment whose name is given as $1.
# No CLI worker is running while the chain is open; the only request sent is an unauthenticated generate_204.
# Usage on the host, as root: egress_chain_test.sh <name of a throwaway environment>
set -u
NAME=${1:-t1}
HERE=$(cd "$(dirname "$0")" && pwd)          # the test proxy is the one the gateway's own tests use
OUT=$(umask 077; mktemp -d "${TMPDIR:-/tmp}/agw-egress-chain.XXXXXX")
P=/etc/antigravity-gateway/envs/$NAME.proxy
SYSTEMD_RUN="systemd-run --quiet --unit=agw-testproxy --collect /usr/bin/python3 -I -B $HERE/../tests/testproxy.py 18181 18182 agwtest agwtest-pass $OUT/proxy.log"
FIELDS='import json, sys
d = json.load(sys.stdin)
print("    direct: %s | dns: %s | relay http: %s | relay socks: %s | https: %s" % (
    d["direct_tcp"], d["dns"], d["relay_http"], d["relay_socks"], d["https"]))'

set_proxy() {  # $1 = proxy address for this environment
  printf '%s\n' "$1" > "$P.new"
  chown "root:agwe-$NAME" "$P.new"; chmod 0440 "$P.new"; mv "$P.new" "$P"
  systemctl restart "antigravity-egress-$NAME"; sleep 1.5
}
probe() { timeout 200 agw env probe "$NAME" 2>&1 | python3 -I -B -c "$FIELDS"; }
count() { sort "$OUT/proxy.log" 2>/dev/null | uniq -c | sed 's/^ *//' ; }

agw env restart "$NAME" >/dev/null 2>&1; sleep 3       # no worker survives the restart
systemctl stop agw-testproxy.service 2>/dev/null; systemctl reset-failed agw-testproxy.service 2>/dev/null
$SYSTEMD_RUN; sleep 1.5
echo "test proxy: $(systemctl is-active agw-testproxy.service)"
echo "--- 1 HTTP upstream, correct credentials"
set_proxy "http://agwtest:agwtest-pass@127.0.0.1:18181"; probe; count
: > "$OUT/proxy.log"
echo "--- 2 HTTP upstream, wrong password"
set_proxy "http://agwtest:wrong-pass@127.0.0.1:18181"; probe; count
: > "$OUT/proxy.log"
echo "--- 3 SOCKS5 upstream, correct credentials"
set_proxy "socks5h://agwtest:agwtest-pass@127.0.0.1:18182"; probe; count
: > "$OUT/proxy.log"
echo "--- 4 SOCKS5 upstream, no credentials offered"
set_proxy "socks5h://127.0.0.1:18182"; probe; count
: > "$OUT/proxy.log"
echo "--- 5 upstream that is not a proxy at all (plain TCP echo port is absent)"
set_proxy "socks5h://agwtest:agwtest-pass@127.0.0.1:18181"; probe; count
echo "--- back to fail-closed"
set_proxy "http://127.0.0.1:9"
systemctl stop agw-testproxy.service 2>/dev/null
echo "test proxy: $(systemctl is-active agw-testproxy.service 2>/dev/null)   proxy binding restored to a dead address"
echo "--- egress journal (reasons only)"
journalctl -u "antigravity-egress-$NAME" --since "-6min" --no-pager -o cat | grep -E "refused|ready" | sed -E 's/^\[egress\] [0-9:]+ //' | sort | uniq -c | sed 's/^ *//'
