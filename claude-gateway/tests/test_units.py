"""Unit tests for egress validation, runtime verification, and disk resume/cold fallback."""
import asyncio
import hashlib
import json
import os
import socket
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / 'src'))

from clgw import egress, envd, protocols, runtime

FAKE_CLAUDE = str(ROOT / 'tests' / 'fake_claude.py')


def _free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]


class TestEgressAndRuntime(unittest.TestCase):
    def test_parse_proxy_validation(self):
        p = egress.parse_proxy('socks5h://u%401:p%3A2@1.2.3.4:1080')
        self.assertEqual(p['scheme'], 'socks5h')
        self.assertEqual(p['user'], 'u@1')
        self.assertEqual(p['password'], 'p:2')
        self.assertEqual(p['port'], 1080)
        with self.assertRaises(ValueError):
            egress.parse_proxy('')
        with self.assertRaises(ValueError):
            egress.parse_proxy('direct://', allow_direct=False)
        self.assertEqual(egress.parse_proxy('direct://', allow_direct=True)['scheme'], 'direct')
        with self.assertRaises(ValueError):
            egress._check_target('127.0.0.1', 443)
        with self.assertRaises(ValueError):
            egress._check_target('10.0.0.1', 443)
        with self.assertRaises(ValueError):
            egress._check_target('localhost', 443)
        self.assertEqual(egress._check_target('api.anthropic.com', 443), ('api.anthropic.com', 443))

    def test_runtime_verify_detects_tamper(self):
        if os.name == 'nt':
            self.skipTest('POSIX mode bits')
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            cur = base / 'current'
            cur.mkdir()
            b = cur / 'claude'
            data = b'\x7fELFdummy'
            b.write_bytes(data)
            os.chmod(b, 0o555)
            sha = hashlib.sha256(data).hexdigest()
            (cur / 'manifest.json').write_text(json.dumps({
                'version': '2.1.357', 'banner': '2.1.357', 'platform': 'linux-arm64', 'binary_sha256': sha,
            }), encoding='utf-8')
            old_override = os.environ.pop('CLGW_CLAUDE_BIN', None)
            old_fn = runtime.runtime_current
            runtime.runtime_current = lambda: cur
            try:
                if os.geteuid() == 0:
                    os.chown(b, 0, 0)
                # Writable check
                os.chmod(b, 0o775)
                with self.assertRaises(RuntimeError):
                    runtime.verify()
                # Tamper check
                os.chmod(b, 0o755)
                b.write_bytes(b'\x7fELFtampered')
                os.chmod(b, 0o555)
                with self.assertRaises(RuntimeError):
                    runtime.verify()
            finally:
                runtime.runtime_current = old_fn
                if old_override is not None:
                    os.environ['CLGW_CLAUDE_BIN'] = old_override

    def test_disk_resume_after_eviction_and_cold_fallback(self):
        if os.name == 'nt':
            self.skipTest('POSIX only')

        async def _run():
            with tempfile.TemporaryDirectory(prefix='clgw-evict-') as td:
                base = Path(td)
                wrapper = base / 'fake-claude'
                wrapper.write_text('#!/usr/bin/env bash\nexec "%s" -u "%s" "$@"\n' % (sys.executable, FAKE_CLAUDE),
                                   encoding='utf-8')
                os.chmod(wrapper, 0o755)
                old_bin = os.environ.get('CLGW_CLAUDE_BIN')
                os.environ['CLGW_CLAUDE_BIN'] = str(wrapper)
                daemon = envd.EnvDaemon(
                    'evict-01',
                    home_dir=base / 'home',
                    work_dir=base / 'work',
                    tmp_dir=base / 'tmp',
                    sock_path=base / 'env.sock',
                    egress_path=base / 'egress.sock',
                    max_workers=1,
                    relay_http=_free_port(),
                    relay_socks=_free_port(),
                    skip_isolation=True,
                )
                await daemon.start()
                try:
                    # Turn 1 on session A
                    p1 = protocols.anthropic.parse({
                        'model': 'claude-sonnet-5-5',
                        'system': 'SysA',
                        'messages': [{'role': 'user', 'content': 'ECHO_STATE first'}],
                    })
                    r1 = await daemon._run_turn(p1, lambda _e: None)
                    self.assertEqual(r1['cache_mode'], 'cold')

                    # Evict warm slot by running unrelated session B (max_workers=1)
                    p_other = protocols.anthropic.parse({
                        'model': 'claude-sonnet-5-5',
                        'system': 'SysB',
                        'messages': [{'role': 'user', 'content': 'hello other'}],
                    })
                    await daemon._run_turn(p_other, lambda _e: None)

                    # Turn 2 on session A -> must recover via Tier 2 disk_fork/disk_resume!
                    p2 = protocols.anthropic.parse({
                        'model': 'claude-sonnet-5-5',
                        'system': 'SysA',
                        'messages': [
                            {'role': 'user', 'content': 'ECHO_STATE first'},
                            {'role': 'assistant', 'content': [{'type': 'text', 'text': r1['text']}]},
                            {'role': 'user', 'content': 'ECHO_STATE second'},
                        ],
                    })
                    r2 = await daemon._run_turn(p2, lambda _e: None)
                    self.assertIn(r2['cache_mode'], ('disk_resume', 'disk_fork'))
                    self.assertIn('hist=3', r2['text'])

                    # Delete persisted session files and evict -> must gracefully cold_fallback!
                    for f in (base / 'home' / '.claude' / 'fake_sessions').glob('*.json'):
                        f.unlink()
                    await daemon._run_turn(p_other, lambda _e: None)
                    p3 = protocols.anthropic.parse({
                        'model': 'claude-sonnet-5-5',
                        'system': 'SysA',
                        'messages': [
                            {'role': 'user', 'content': 'ECHO_STATE first'},
                            {'role': 'assistant', 'content': [{'type': 'text', 'text': r1['text']}]},
                            {'role': 'user', 'content': 'ECHO_STATE second'},
                            {'role': 'assistant', 'content': [{'type': 'text', 'text': r2['text']}]},
                            {'role': 'user', 'content': 'ECHO_STATE third'},
                        ],
                    })
                    r3 = await daemon._run_turn(p3, lambda _e: None)
                    self.assertEqual(r3['cache_mode'], 'cold_fallback')
                finally:
                    await daemon.stop()
                    if old_bin is None:
                        os.environ.pop('CLGW_CLAUDE_BIN', None)
                    else:
                        os.environ['CLGW_CLAUDE_BIN'] = old_bin

        asyncio.run(_run())


if __name__ == '__main__':
    unittest.main()
