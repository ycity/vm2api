#!/usr/bin/env bash
# Every test of the gateway that needs neither root, systemd nor an account: on Linux,
#   antigravity-gateway/tests/run_all.sh [a checkout of vm2api, with its dependencies installed]
# Each test is a script that prints one line per check and exits non-zero when one fails. Everything
# they write stays in temporary directories.
#
# Given a checkout of vm2api (needs node 18 or later), the tests also run vm2api's own client code,
# and its own reader of streams, against the gateway under test: see vmcheck.EXPECTED and LIVE.
set -u
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export AGW_SRC="${AGW_SRC:-$HERE/../src}"
export PYTHONDONTWRITEBYTECODE=1
PYTHON="${PYTHON:-python3}"
if [ $# -ge 1 ]; then
  export AGW_VM2API_SRC="$(cd "$1" && pwd)"
fi
failed=()

for test in test_local test_envd test_gateway test_vmhost; do
    echo "== $test"
    if "$PYTHON" -I -B "$HERE/$test.py" "$@"; then :; else failed+=("$test"); fi
done

if [ ${#failed[@]} -eq 0 ]; then echo "ALL TESTS PASSED"; else echo "FAILED: ${failed[*]}"; exit 1; fi
