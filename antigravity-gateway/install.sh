#!/usr/bin/env bash
# Install the gateway's program files on this host, as root, from the directory of this script: a
# checkout of antigravity-gateway/, or the copy deploy.sh made of it. Safe to repeat.
#   antigravity-gateway/install.sh
# The files go to /opt/antigravity-gateway root:root, files 0644 and directories 0755; whatever else
# lies there (the downloaded CLI runtime) is carried over, and the program files they replace are kept
# next to it as .antigravity-gateway.previous. Nothing is restarted: apply the new files with
# `agw gateway restart`, then `agw env restart <name>` for each environment.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
target=/opt/antigravity-gateway
[ -f "$here/src/run.py" ] && [ -d "$here/src/agw" ] || { echo "src/run.py and src/agw/ are not next to this script" >&2; exit 2; }
[ "$(id -u)" = 0 ] || { echo "run as root" >&2; exit 1; }
mkdir -p "${target%/*}"
stage="$(mktemp -d "${target%/*}/.antigravity-gateway.XXXXXX")"
previous="${target%/*}/.antigravity-gateway.previous"
finish() { rm -rf "$stage"; }
trap finish EXIT
# In a checkout the program lies under src/; installed, run.py and agw/ lie at the root.
copy() { mkdir -p "$stage/$(dirname "$2")"; cp -r "$here/$1" "$stage/$2"; }
copy src/run.py run.py
copy src/agw agw
for item in selftest README.md tests/testproxy.py; do
  [ -e "$here/$item" ] && copy "$item" "$item"
done
find "$stage" -name __pycache__ -prune -exec rm -rf {} +
if grep -rIl $'\r' "$stage" --include='*.py' --include='*.sh' --include='*.mjs' | grep -q .; then
  echo "program files with CRLF line endings; check out with LF endings (git: text=auto eol=lf)" >&2
  exit 1
fi
python3 -I -B -m compileall -q "$stage"
find "$stage" -name __pycache__ -prune -exec rm -rf {} +
find "$stage" -type d -exec chmod 0755 {} +
find "$stage" -type f -exec chmod 0644 {} +
chown -R root:root "$stage"
python3 -I -B "$stage/run.py" cli --version
if [ -d "$target" ]; then
  # What the new tree does not bring stays: the runtime, and whatever else was put there.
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
