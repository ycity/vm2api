#!/usr/bin/env python3
"""Quick wrapper around `cgw vm2api check` for host self-testing."""
import sys
sys.path.insert(0, '/opt/codex-gateway')
from cgw import vmcheck

if __name__ == '__main__':
    sys.exit(vmcheck.check())
