#!/usr/bin/env bash
# Install claude-gateway program files into /opt/claude-gateway as root. Safe to repeat.
#   claude-gateway/install.sh
# Existing runtime/ files in /opt/claude-gateway are preserved; previous program files are kept
# in /opt/.claude-gateway.previous. Nothing is restarted automatically.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
target=/opt/claude-gateway
[ -f "$here/src/run.py" ] && [ -d "$here/src/clgw" ] || { echo "src/run.py and src/clgw/ are not next to this script" >&2; exit 2; }
[ "$(id -u)" = 0 ] || { echo "run as root" >&2; exit 1; }
mkdir -p "${target%/*}"
stage="$(mktemp -d "${target%/*}/.claude-gateway.XXXXXX")"
previous="${target%/*}/.claude-gateway.previous"
finish() { rm -rf "$stage"; }
trap finish EXIT
copy() { mkdir -p "$stage/$(dirname "$2")"; cp -r "$here/$1" "$stage/$2"; }
copy src/run.py run.py
copy src/clgw clgw
for item in selftest README.md; do
  [ -e "$here/$item" ] && copy "$item" "$item"
done
find "$stage" -name __pycache__ -prune -exec rm -rf {} +
if grep -rIl $'\r' "$stage" --include='*.py' --include='*.sh' | grep -q .; then
  echo "program files with CRLF line endings; check out with LF endings" >&2
  exit 1
fi
python3 -I -B -m compileall -q "$stage"
find "$stage" -name __pycache__ -prune -exec rm -rf {} +
find "$stage" -type d -exec chmod 0755 {} +
find "$stage" -type f -exec chmod 0644 {} +
chown -R root:root "$stage"
python3 -I -B "$stage/run.py" cli --version
if [ -d "$target" ]; then
  for entry in "$target"/* "$target"/.[!.]* "$target"/..?*; do
    [ -e "$entry" ] || continue
    [ -e "$stage/${entry##*/}" ] || mv "$entry" "$stage/${entry##*/}"
  done
  rm -rf "$previous"
  mv "$target" "$previous"
fi
mv "$stage" "$target"
trap - EXIT
echo "program files installed in $target"
if [ -e "$previous" ]; then echo "previous program files kept in $previous"; fi
python3 -I -B "$target/run.py" install
