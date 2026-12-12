#!/usr/bin/env bash
# Copy codex-gateway program files to a remote host and install them as root:
#   codex-gateway/deploy.sh <ssh destination> [ssh option ...]
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
destination="${1:-}"
if [ -z "$destination" ]; then
  sed -n '2,3p' "${BASH_SOURCE[0]}" >&2
  exit 2
fi
shift
remote="$(ssh ${@:+"$@"} "$destination" 'umask 077; mktemp -d "${TMPDIR:-/tmp}/cgw-deploy.XXXXXX"')"
tar -C "$here" -cf - --exclude='__pycache__' src selftest README.md install.sh tests/testproxy.py \
  | ssh ${@:+"$@"} "$destination" "tar -x -C '$remote' --no-same-owner && bash '$remote/install.sh'"
ssh ${@:+"$@"} "$destination" "rm -rf '$remote'"
