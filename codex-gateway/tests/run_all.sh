#!/usr/bin/env bash
# Offline unit, integration, and real vm2api Codex ABI 2 contract tests for codex-gateway.
#   codex-gateway/tests/run_all.sh [path to vm2api checkout]
set -u
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export CGW_SRC="${CGW_SRC:-$HERE/../src}"
export PYTHONDONTWRITEBYTECODE=1
PYTHON="${PYTHON:-python3}"
if [ $# -ge 1 ]; then
  export CGW_VM2API_SRC="$(cd "$1" && pwd)"
fi
failed=()

for test in test_local test_envd test_gateway test_vmhost; do
  echo "== $test"
  if "$PYTHON" -I -B "$HERE/$test.py"; then :; else failed+=("$test"); fi
done

if [ ${#failed[@]} -eq 0 ]; then
  echo "ALL CODEX GATEWAY TESTS PASSED"
else
  echo "FAILED: ${failed[*]}"
  exit 1
fi
