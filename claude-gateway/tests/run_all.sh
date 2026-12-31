#!/usr/bin/env bash
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(cd "$here/.." && pwd)"
python3 -I -B -m compileall -q "$root/src" "$root/tests"
if grep -rIl $'\r' "$root/src" "$root/tests" "$root/install.sh" "$root/deploy.sh" --include='*.py' --include='*.sh' | grep -q .; then
  echo "FAIL: CRLF line endings detected" >&2
  exit 1
fi
python3 -m unittest discover -s "$here" -p 'test_*.py' -v
echo "ALL CLAUDE-GATEWAY TESTS PASSED"
