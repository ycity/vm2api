#!/bin/bash
# Host-side isolation matrix for the Antigravity gateway.
# Usage: iso_check.sh <env A> <env B>      (two environments must exist)
# Prints PASS/FAIL per expectation. Never prints file contents of anything sensitive.
set -u
A=$1
B=$2
pass=0; fail=0
SOCK='import socket, sys
s = socket.socket(socket.AF_UNIX)
try:
    s.connect(sys.argv[1])
except OSError as problem:
    sys.exit("refused (%s)" % problem.strerror)'
expect() {  # expect <label> <user|root> <expectation: denied|allowed> <command...>
  label=$1; who=$2; want=$3; shift 3
  if [ "$who" = root ]; then out=$("$@" 2>&1); else out=$(runuser -u "$who" -- "$@" 2>&1); fi
  code=$?
  if [ $code -eq 0 ]; then got=allowed; else got=denied; fi
  if [ "$got" = "$want" ]; then pass=$((pass+1)); printf 'PASS  %-56s %s\n' "$label" "$got"
  else fail=$((fail+1)); printf 'FAIL  %-56s %s (wanted %s): %s\n' "$label" "$got" "$want" "$(echo "$out" | head -c 120)"; fi
}
V=/var/lib/antigravity-gateway/envs
E=/etc/antigravity-gateway
echo "=== accounts (all locked: no password, no login shell)"
getent passwd "agw-$A" "agwe-$A" "agw-$B" "agwe-$B" antigravity-gw | awk -F: '{printf "%s uid=%s gid=%s shell=%s\n", $1, $3, $4, $7}'
echo "=== environment A's own account cannot see environment B, the registry or any proxy"
expect "A reads B's home"                  "agw-$A"  denied  ls "$V/$B/home"
expect "A reads B's identity files"        "agw-$A"  denied  cat "$V/$B/identity/hostname"
expect "A lists the environments"          "agw-$A"  denied  ls "$V"
expect "A lists B's environment directory" "agw-$A"  denied  ls "$V/$B"
expect "A reads the registry"              "agw-$A"  denied  cat "$E/envs.json"
expect "A reads its own proxy binding"     "agw-$A"  denied  test -r "$E/envs/$A.proxy"
expect "A reads B's proxy binding"         "agw-$A"  denied  test -r "$E/envs/$B.proxy"
expect "A reaches its own control socket"  "agw-$A"  allowed python3 -I -B -c "$SOCK" "$V/$A/sock/env.sock"
expect "A reaches B's control socket"      "agw-$A"  denied  python3 -I -B -c "$SOCK" "$V/$B/sock/env.sock"
expect "A reaches its own egress socket"   "agw-$A"  allowed python3 -I -B -c "$SOCK" "$V/$A/egress/egress.sock"
expect "A reaches B's egress socket"       "agw-$A"  denied  python3 -I -B -c "$SOCK" "$V/$B/egress/egress.sock"
expect "A reads the gateway source"        "agw-$A"  allowed test -r /opt/antigravity-gateway/run.py
expect "A writes into its environment dir" "agw-$A"  denied  touch "$V/$A/x"
expect "A writes into its identity dir"    "agw-$A"  denied  touch "$V/$A/identity/x"
expect "A reads B's machine-id"            "agw-$A"  denied  cat "$V/$B/identity/machine-id"
echo "=== the egress account sees only its proxy binding and its socket directory"
expect "A-egress reads A's proxy binding"    "agwe-$A" allowed test -r "$E/envs/$A.proxy"
expect "A-egress reads B's proxy binding"    "agwe-$A" denied  test -r "$E/envs/$B.proxy"
expect "A-egress reads A's home"             "agwe-$A" denied  ls "$V/$A/home"
expect "A-egress reads A's identity files"   "agwe-$A" denied  cat "$V/$A/identity/hostname"
expect "A-egress reads the registry"         "agwe-$A" denied  cat "$E/envs.json"
expect "A-egress reaches A's egress socket"  "agwe-$A" allowed python3 -I -B -c "$SOCK" "$V/$A/egress/egress.sock"
expect "A-egress reaches B's egress socket"  "agwe-$A" denied  python3 -I -B -c "$SOCK" "$V/$B/egress/egress.sock"
expect "A-egress reaches A's control socket" "agwe-$A" denied  python3 -I -B -c "$SOCK" "$V/$A/sock/env.sock"
expect "A-egress lists the environments"     "agwe-$A" denied  ls "$V"
echo "=== the gateway account reaches the control sockets and nothing else"
expect "gateway reads the registry"          antigravity-gw allowed cat "$E/envs.json"
expect "gateway reaches A's control socket"  antigravity-gw allowed python3 -I -B -c "$SOCK" "$V/$A/sock/env.sock"
expect "gateway reaches B's control socket"  antigravity-gw allowed python3 -I -B -c "$SOCK" "$V/$B/sock/env.sock"
expect "gateway reaches A's egress socket"   antigravity-gw denied  python3 -I -B -c "$SOCK" "$V/$A/egress/egress.sock"
expect "gateway reads A's home"              antigravity-gw denied  ls "$V/$A/home"
expect "gateway reads A's proxy binding"     antigravity-gw denied  test -r "$E/envs/$A.proxy"
expect "gateway reads A's identity files"    antigravity-gw denied  cat "$V/$A/identity/hostname"
expect "gateway writes the registry"         antigravity-gw denied  sh -c "echo x >> $E/envs.json"
expect "gateway lists the environments"      antigravity-gw denied  ls "$V"
echo "=== root"
expect "root reads the registry"             root      allowed cat "$E/envs.json"
echo "=== what a running CLI worker looks like from the host"
pid=$(pgrep -u "agw-$A" -f "antigravity acp" | head -n 1)
if [ -z "$pid" ]; then echo "(no worker running in $A)"; else
  grep -E "^(Uid|Gid|CapEff|CapPrm|CapAmb|CapBnd|NoNewPrivs|Seccomp):" /proc/$pid/status | tr "\n" " "; echo
  echo "netns=$(readlink /proc/$pid/ns/net) host=$(readlink /proc/1/ns/net)"
  echo "utsns=$(readlink /proc/$pid/ns/uts) host=$(readlink /proc/1/ns/uts)"
  echo "hostname seen by worker: $(cat /proc/$pid/root/etc/hostname)  (host: $(hostname))"
  echo "machine-id seen by worker: $(cut -c1-8 /proc/$pid/root/etc/machine-id)...  (host: $(cut -c1-8 /etc/machine-id)...)"
  echo "routes in the worker's network namespace: $(nsenter -t "$pid" -n ip route 2>/dev/null | wc -l) ipv4, $(nsenter -t "$pid" -n ip -6 route 2>/dev/null | grep -vc '^fe80\|^::1/\|^unreachable' ) ipv6 beyond link-local"
  echo "processes the worker can see (its own view, from the in-sandbox probe): $(agw env probe "$A" 2>/dev/null | python3 -I -B -c 'import json,sys; d=json.load(sys.stdin); print(d["processes_visible"], "| direct:", d["direct_tcp"], "| dns:", d["dns"], "| caps:", d["cap_eff"], d["cap_amb"])')"
  echo "mounts of interest:"; grep -E " / | /etc/(hostname|hosts|machine-id) " /proc/$pid/mounts | awk '{print "  " $2, $4}' | sed "s/,.*//"
fi
echo "=== summary: $pass passed, $fail failed"
[ $fail -eq 0 ]
