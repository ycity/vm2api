#!/usr/bin/env python3
"""Scan codex-gateway logs and non-secret state files to ensure no tokens or proxy passwords leaked."""
import json
import re
import subprocess
import sys
from pathlib import Path

PATTERNS = [
    re.compile(r'eyJ[A-Za-z0-9_-]{20,}\.[A-Za-z0-9_-]{20,}\.[A-Za-z0-9_-]{10,}'),  # JWT
    re.compile(r'sk-[A-Za-z0-9_-]{20,}'),
    re.compile(r'cgw_[0-9a-f]{32,}'),
    re.compile(r'(?:socks5h?|https?)://[^/\s:@]+:[^/\s@]+@'),  # proxy URL with password
]


def scan_text(label, text):
    hits = []
    for pat in PATTERNS:
        for m in pat.finditer(text):
            hits.append((label, pat.pattern[:30], m.group(0)[:16] + '...'))
    return hits


def main():
    findings = []
    for unit in ('codex-gateway.service', 'codex-hostadmin.socket'):
        proc = subprocess.run(['journalctl', '-u', unit, '-n', '200', '--no-pager'],
                              capture_output=True, text=True)
        findings.extend(scan_text('journal:' + unit, proc.stdout or ''))
    for path in (Path('/etc/codex-gateway/registry.json'), Path('/var/lib/codex-gateway/vm2api/state.json')):
        if path.is_file():
            findings.extend(scan_text(str(path), path.read_text(encoding='utf-8', errors='ignore')))
    if findings:
        print('FAIL  potential secret leakage detected:')
        for label, pat, sample in findings:
            print('  %s matched %s (%s)' % (label, pat, sample))
        sys.exit(1)
    print('PASS  no tokens, JWTs, API keys, or proxy credentials found in logs or state files')


if __name__ == '__main__':
    main()
