"""The Codex gateway as the Codex ABI 2 shared-kernel host in deploy/install.sh.

Run with: python3 -m unittest discover -s test/deploy -p test_codex_gateway_host.py -v.
"""
from __future__ import annotations
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import unittest

INSTALLER = Path(__file__).resolve().parents[2] / "deploy" / "install.sh"
DEFINITIONS, DISPATCH, _ = INSTALLER.read_text(encoding="utf-8").partition('\nCOMMAND="install"\n')
if not DISPATCH:
    raise RuntimeError("Installer command dispatch marker not found")

RECORDING = r'''
need_root() { :; }
cgw() { printf '%s\n' "$*" >> "$TEST_ROOT/cgw.log"; return "${CGW_RESULT:-0}"; }
'''
UNSET = ("VM2API_CODEX_HOST", "VM2API_CODEX_SOCKET_DIR", "CGW_RESULT", "VM2API_DIR")


def run(command: str, env_file: str = "", env: dict[str, str] | None = None,
        with_socket: str = "present", with_token: bool = True, with_bin_stamp: bool = False):
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / ".env").write_text(env_file, encoding="utf-8")
        child_env = {k: v for k, v in os.environ.items() if k not in UNSET}
        child_env.update({"TEST_ROOT": tmp, "NO_START": "0"})
        sock_dir = root / "sockets"
        sock_dir.mkdir()
        if with_socket == "present":
            with socket.socket(socket.AF_UNIX) as listener:
                listener.bind(str(sock_dir / "codex-shared-kernel.sock"))
        if with_token:
            (sock_dir / "codex-shared-kernel.token").write_text("a" * 48 + "\n", encoding="utf-8")
        if with_bin_stamp:
            (sock_dir / "codex-shared-kernel.bin").write_text("stale\n", encoding="utf-8")
        if with_socket != "default":
            child_env["VM2API_CODEX_SOCKET_DIR"] = str(sock_dir)
        child_env.update(env or {})
        result = subprocess.run(["bash", "-s"], input=DEFINITIONS + RECORDING + command,
                                env=child_env, capture_output=True, text=True, timeout=30)
        cgw_log = (root / "cgw.log").read_text(encoding="utf-8").splitlines() if (root / "cgw.log").exists() else []
        bin_exists = (sock_dir / "codex-shared-kernel.bin").exists()
        return result, cgw_log, bin_exists


class CodexGatewayHostTests(unittest.TestCase):
    def prepare(self, **kwargs):
        return run('INSTALL_DIR="$TEST_ROOT"; prepare_codex_host || echo "rc=$?"', **kwargs)

    def test_gateway_mode_clears_bin_stamp_and_runs_contract_check(self):
        res, cgw_calls, bin_exists = self.prepare(
            env_file="VM2API_CODEX_HOST=gateway\n", with_bin_stamp=True)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertNotIn("rc=", res.stdout)
        self.assertFalse(bin_exists)
        self.assertEqual(cgw_calls, ["vm2api check"])
        self.assertIn("Codex 宿主为 Codex 网关", res.stdout)

    def test_missing_socket_fails_with_hint(self):
        res, cgw_calls, _ = self.prepare(env_file="VM2API_CODEX_HOST=gateway\n", with_socket="missing")
        self.assertIn("rc=1", res.stdout)
        self.assertEqual(cgw_calls, [])
        self.assertIn("cgw vm2api check", res.stdout)

    def test_missing_token_fails_with_hint(self):
        res, cgw_calls, _ = self.prepare(env_file="VM2API_CODEX_HOST=gateway\n", with_token=False)
        self.assertIn("rc=1", res.stdout)
        self.assertEqual(cgw_calls, [])
        self.assertIn("codex-shared-kernel.token", res.stdout)

    def test_failing_contract_check_warns_only(self):
        res, cgw_calls, _ = self.prepare(env_file="VM2API_CODEX_HOST=gateway\n", env={"CGW_RESULT": "1"})
        self.assertNotIn("rc=", res.stdout)
        self.assertEqual(cgw_calls, ["vm2api check"])
        self.assertIn("ABI 2 约定有变化", res.stdout)

    def test_non_gateway_mode_is_noop(self):
        for val in ("", "stock", "Gateway"):
            with self.subTest(val=val):
                res, cgw_calls, bin_exists = self.prepare(
                    env_file=f"VM2API_CODEX_HOST={val}\n", with_socket="missing", with_bin_stamp=True)
                self.assertNotIn("rc=", res.stdout)
                self.assertEqual(cgw_calls, [])
                self.assertTrue(bin_exists)


if __name__ == "__main__":
    unittest.main()
