#!/usr/bin/env python3
"""Entry point for cgw and its long-running daemons."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from cgw import cli

if __name__ == '__main__':
    cli.main()
