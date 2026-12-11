#!/usr/bin/python3
"""Entry point of the Antigravity gateway: admin CLI, egress process, environment daemon, front gateway.

Always started as `python3 -I -B run.py <role> ...`. -I keeps Python from looking at the caller's
environment or current directory for code; the package directory is added by hand below and is
writable by root only."""
import os
import sys

# Where this file is, is where the package is: /opt/antigravity-gateway once deployed, a checkout
# while it is tested. Nothing is taken from the current directory or from the environment.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from agw import cli  # noqa: E402

if __name__ == '__main__':
    try:
        cli.main([sys.argv[0]] + sys.argv[1:])
    except KeyboardInterrupt:
        sys.exit(130)
