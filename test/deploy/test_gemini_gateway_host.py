"""The Antigravity gateway as the Gemini host, and the control plane's container name, in deploy/install.sh.

Run with: python3 -m unittest discover -s test/deploy -p test_gemini_gateway_host.py -v.

systemctl and agw are shell functions that record their calls; nothing reaches systemd, and the socket
directory is a temporary one."""

import os
from pathlib import Path
import socket
import subprocess
import tempfile
import unittest


INSTALLER = Path(__file__).resolve().parents[2] / "deploy" / "install.sh"
DEFINITIONS, DISPATCH, _ = INSTALLER.read_text().partition('\nCOMMAND="install"\n')
if not DISPATCH:
    raise RuntimeError("Installer command dispatch marker not found")

STOCK_UNITS = ("vm2api-gemini.service", "vm2api-gemini-maintenance.service")
RECORDING = r'''
need_root() { :; }
systemctl() { printf '%s\n' "$*" >> "$TEST_ROOT/systemctl.log"; }
agw() { printf '%s\n' "$*" >> "$TEST_ROOT/agw.log"; return "${AGW_RESULT:-0}"; }
'''
UNSET = ("VM2API_GEMINI_HOST", "VM2API_CONTAINER_NAME", "VM2API_GEMINI_SOCKET_DIR", "AGW_RESULT",
         "GEMINI_PAYLOAD_SOURCE", "VM2API_GEMINI_PAYLOAD_SOURCE", "VM2API_DIR")


def run(command: str, env_file: str = "", env: dict[str, str] | None = None, with_socket: str = "present",
        arch: str = "amd64") -> tuple[subprocess.CompletedProcess, list[str], list[str]]:
    """(the bash run, what systemctl was asked, what agw was asked). `with_socket` is "present" for a
    temporary socket directory with a socket in it, "missing" for one without, "default" to leave
    VM2API_GEMINI_SOCKET_DIR out so that the gateway's own directory is looked at."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / ".env").write_text(env_file, encoding="utf-8")
        child_env = {name: value for name, value in os.environ.items() if name not in UNSET}
        child_env.update({"TEST_ROOT": tmp, "NO_START": "0", "HOST_ARCH": arch})
        if with_socket != "default":
            directory = root / "sockets"
            directory.mkdir()
            if with_socket == "present":
                with socket.socket(socket.AF_UNIX) as listener:
                    listener.bind(str(directory / "control.sock"))
            child_env["VM2API_GEMINI_SOCKET_DIR"] = str(directory)
        child_env.update(env or {})
        result = subprocess.run(["bash", "-s"], input=DEFINITIONS + RECORDING + command,
                                env=child_env, capture_output=True, text=True, timeout=30)

        def calls(name: str) -> list[str]:
            path = root / name
            return path.read_text(encoding="utf-8").splitlines() if path.exists() else []

        return result, calls("systemctl.log"), calls("agw.log")


def stopped_and_masked(systemctl: list[str]) -> bool:
    return systemctl == [f"{action} {unit}" for unit in STOCK_UNITS for action in ("disable --now", "mask")]


class GatewayHostTests(unittest.TestCase):
    def prepare(self, **options) -> tuple[subprocess.CompletedProcess, list[str], list[str]]:
        return run('INSTALL_DIR="$TEST_ROOT"; prepare_gemini_host v2.0.167 image || echo "rc=$?"', **options)

    def test_gateway_mode_stops_and_masks_the_stock_host(self):
        result, systemctl, agw = self.prepare(env_file="VM2API_GEMINI_HOST=gateway\n")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn("rc=", result.stdout)
        self.assertTrue(stopped_and_masked(systemctl), systemctl)
        self.assertEqual(agw, ["vm2api check"])
        self.assertIn("Gemini 宿主为 Antigravity 网关", result.stdout)

    def test_the_shell_environment_decides_too(self):
        result, systemctl, agw = self.prepare(env={"VM2API_GEMINI_HOST": "gateway"})
        self.assertNotIn("rc=", result.stdout)
        self.assertTrue(stopped_and_masked(systemctl), systemctl)
        self.assertEqual(agw, ["vm2api check"])

    def test_without_a_socket_it_fails_but_the_stock_host_stays_masked(self):
        result, systemctl, agw = self.prepare(env_file="VM2API_GEMINI_HOST=gateway\n", with_socket="missing")
        self.assertIn("rc=1", result.stdout)
        self.assertIn("agw vm2api check", result.stdout)
        self.assertEqual(agw, [])
        self.assertTrue(stopped_and_masked(systemctl), systemctl)

    def test_a_failing_contract_check_only_warns(self):
        result, systemctl, agw = self.prepare(env_file="VM2API_GEMINI_HOST=gateway\n", env={"AGW_RESULT": "1"})
        self.assertNotIn("rc=", result.stdout)
        self.assertIn("约定有变化", result.stdout)
        self.assertEqual(agw, ["vm2api check"])

    def test_without_a_setting_the_gateways_own_directory_is_looked_at(self):
        if Path("/var/lib/antigravity-gateway/vm2api/control.sock").exists():
            self.skipTest("the gateway answers on this host")
        result, _, _ = self.prepare(env_file="VM2API_GEMINI_HOST=gateway\n", with_socket="default")
        self.assertIn("/var/lib/antigravity-gateway/vm2api/control.sock", result.stdout)
        self.assertIn("rc=1", result.stdout)

    def test_any_other_setting_keeps_the_stock_host(self):
        for value in ("", "gateway2", "Gateway", "agw"):
            with self.subTest(value=value):
                result, systemctl, agw = self.prepare(env_file="VM2API_GEMINI_HOST=%s\n" % value, arch="arm64")
                self.assertNotIn("rc=", result.stdout)
                self.assertEqual(systemctl, ["unmask %s" % " ".join(STOCK_UNITS)])
                self.assertEqual(agw, [])


class ControlContainerTests(unittest.TestCase):
    def name(self, env_file: str = "", env: dict[str, str] | None = None) -> str:
        result, _, _ = run("control_container", env_file=env_file, env=env)
        self.assertEqual(result.returncode, 0, result.stderr)
        return result.stdout.strip()

    def test_default_is_the_compose_service(self):
        self.assertEqual(self.name(), "vm2api")

    def test_the_env_file_names_the_container(self):
        self.assertEqual(self.name("VM2API_CONTAINER_NAME=vm2api-gemini\n"), "vm2api-gemini")

    def test_the_shell_environment_wins(self):
        self.assertEqual(self.name("VM2API_CONTAINER_NAME=from-file\n", {"VM2API_CONTAINER_NAME": "from-shell"}), "from-shell")


if __name__ == "__main__":
    unittest.main()
