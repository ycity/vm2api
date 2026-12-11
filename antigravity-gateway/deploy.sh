#!/usr/bin/env bash
# Copy the gateway's program files to a host and install them there, from a checkout of this repository:
#   antigravity-gateway/deploy.sh <ssh destination> [ssh option ...]
# The destination is whatever ssh accepts: a host name, or an alias from ~/.ssh/config. src/, selftest/,
# README.md, install.sh and the test proxy travel as one stream to a private directory on the host,
# where install.sh runs as root. An environment's sign-in, profile and proxy binding are not touched,
# and nothing is restarted (see install.sh).
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
destination="${1:-}"
if [ -z "$destination" ]; then
  sed -n '2,7p' "${BASH_SOURCE[0]}" >&2
  exit 2
fi
shift
# ${@:+"$@"}: ssh options as given, and nothing at all (not even an empty word) when there are none.
remote="$(ssh ${@:+"$@"} "$destination" 'umask 077; mktemp -d "${TMPDIR:-/tmp}/agw-deploy.XXXXXX"')"
tar -C "$here" -cf - --exclude='__pycache__' src selftest README.md install.sh tests/testproxy.py \
  | ssh ${@:+"$@"} "$destination" "tar -x -C '$remote' --no-same-owner && bash '$remote/install.sh'"
ssh ${@:+"$@"} "$destination" "rm -rf '$remote'"
