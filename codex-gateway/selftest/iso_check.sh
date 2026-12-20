#!/usr/bin/env bash
# Host isolation check for codex-gateway environments:
# Verifies zero capabilities, private network namespace (no direct route), isolated UTS hostname,
# the read-only managed requirements that keep the official CLI's built-in shell off, that the
# gateway model catalog enables none of the official CLI's other tools, and strict filesystem
# boundaries between env user, egress user, and codex-gw.
set -euo pipefail
ENV_NAME="${1:-}"
if [ -z "$ENV_NAME" ]; then
  echo "usage: iso_check.sh <env-name>" >&2
  exit 2
fi
[ "$(id -u)" = 0 ] || { echo "run as root" >&2; exit 1; }

ENV_USER="cgw-${ENV_NAME}"
EGRESS_USER="cgwe-${ENV_NAME}"
UNIT="codex-env-${ENV_NAME}.service"
PID="$(systemctl show -p MainPID --value "$UNIT")"
[ -n "$PID" ] && [ "$PID" -gt 0 ] || { echo "FAIL  $UNIT is not running" >&2; exit 1; }

PASS=0
FAIL=0
check() {
  local ok="$1" msg="$2"
  if [ "$ok" = 1 ]; then
    echo "PASS  $msg"
    PASS=$((PASS + 1))
  else
    echo "FAIL  $msg"
    FAIL=$((FAIL + 1))
  fi
}

# 1. Zero Linux capabilities on envd
CAPS="$(awk '/^Cap(Eff|Prm|Amb|Inh):/{print $2}' "/proc/${PID}/status" | sort -u)"
[ "$CAPS" = "0000000000000000" ] && check 1 "envd has zero Linux capabilities" || check 0 "envd capabilities not zero: $CAPS"

# 2. Separate network and UTS namespaces from PID 1
HOST_NET="$(readlink /proc/1/ns/net)"
ENV_NET="$(readlink "/proc/${PID}/ns/net")"
[ "$HOST_NET" != "$ENV_NET" ] && check 1 "envd runs in PrivateNetwork namespace" || check 0 "envd shares host netns"

HOST_UTS="$(readlink /proc/1/ns/uts)"
ENV_UTS="$(readlink "/proc/${PID}/ns/uts")"
[ "$HOST_UTS" != "$ENV_UTS" ] && check 1 "envd runs in private UTS namespace" || check 0 "envd shares host UTS"

# 3. Direct internet blocked inside envd netns (only loopback exists)
IFACES="$(nsenter -t "$PID" -n ip -o link show | awk -F': ' '{print $2}' | tr '\n' ' ' | xargs)"
[ "$IFACES" = "lo" ] && check 1 "envd netns exposes loopback only ($IFACES)" || check 0 "envd netns has extra interfaces: $IFACES"

# 4. env user cannot read proxy file; codex-gw cannot read env home or proxy file
PROXY_PATH="/etc/codex-gateway/proxies/${ENV_NAME}.url"
if sudo -u "$ENV_USER" test -r "$PROXY_PATH" 2>/dev/null; then
  check 0 "$ENV_USER can read $PROXY_PATH"
else
  check 1 "$ENV_USER cannot read proxy URL file"
fi

if sudo -u codex-gw test -r "$PROXY_PATH" 2>/dev/null; then
  check 0 "codex-gw can read $PROXY_PATH"
else
  check 1 "codex-gw cannot read proxy URL file"
fi

if sudo -u codex-gw test -r "/var/lib/codex-gateway/envs/${ENV_NAME}/home" 2>/dev/null; then
  check 0 "codex-gw can read env home directory"
else
  check 1 "codex-gw cannot read env home or auth.json"
fi

if sudo -u "$EGRESS_USER" test -r "/var/lib/codex-gateway/envs/${ENV_NAME}/home" 2>/dev/null; then
  check 0 "$EGRESS_USER can read env home directory"
else
  check 1 "$EGRESS_USER cannot read env home or auth.json"
fi

# 9. Managed requirements keep the official CLI's built-in shell off (client tools must be the
#    only tools that can act inside the sandbox)
REQ_IN="$( { nsenter -t "$PID" -m cat /etc/codex/requirements.toml 2>/dev/null || true; } | tr '\n' ' ')"
case "$REQ_IN" in
  *"[features]"*"unified_exec = false"*) check 1 "envd sees managed requirements pinning unified_exec=false" ;;
  *) check 0 "envd lacks managed requirements pinning unified_exec=false: ${REQ_IN:-<missing>}" ;;
esac

# 10. The managed requirements are read-only for the environment user
if nsenter -t "$PID" -m sudo -u "$ENV_USER" sh -c "printf '# tamper\n' >> /etc/codex/requirements.toml" 2>/dev/null; then
  check 0 "$ENV_USER can modify /etc/codex/requirements.toml"
else
  check 1 "$ENV_USER cannot modify /etc/codex/requirements.toml"
fi

# 11. The gateway model catalog enables none of the official CLI's own tools. It exists once the
#     environment has signed in and the account catalog was fetched.
INSTALL_DIR="$(cd "$(dirname "$0")/.." && pwd)"
CATALOG="/var/lib/codex-gateway/envs/${ENV_NAME}/home/.codex/gateway-model-catalog.json"
if [ -f "$CATALOG" ]; then
  LEFT="$(python3 -I -c 'import json, sys
sys.path.insert(0, sys.argv[1])
from cgw import model_catalog
doc = json.load(open(sys.argv[2], encoding="utf-8"))
print(len(doc.get("models") or []), len(model_catalog.tool_surface_left(doc)))' "$INSTALL_DIR" "$CATALOG" 2>&1)"
  case "$LEFT" in
    0\ *) check 0 "gateway model catalog has no model" ;;
    *\ 0) check 1 "gateway model catalog carries no official tool surface (${LEFT% *} models)" ;;
    *) check 0 "gateway model catalog still enables official CLI tools (models, fields left): $LEFT" ;;
  esac
else
  echo "SKIP  gateway model catalog absent (environment not signed in yet)"
fi

echo ""
echo "${PASS} passed, ${FAIL} failed"
[ "$FAIL" -eq 0 ]
