"""The Antigravity gateway as the Gemini host, and the control plane's container name, in deploy/install.sh.

Run with: python3 -m unittest discover -s test/deploy -p test_gemini_gateway_host.py -v.

systemctl and agw are shell functions that record their calls, and the directory that would be
/etc/systemd/system is a temporary one; nothing reaches systemd."""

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
REFUSAL = "90-antigravity-gateway-host.conf"
RECORDING = r'''
need_root() { :; }
systemctl() {
  printf '%s\n' "$*" >> "$TEST_ROOT/systemctl.log"
  [ "$1" != is-active ] || { echo "${STOCK_STATE:-inactive}"; return 3; }
}
agw() { printf '%s\n' "$*" >> "$TEST_ROOT/agw.log"; return "${AGW_RESULT:-0}"; }
'''
UNSET = ("VM2API_GEMINI_HOST", "VM2API_CONTAINER_NAME", "VM2API_GEMINI_SOCKET_DIR", "AGW_RESULT", "STOCK_STATE",
         "GEMINI_PAYLOAD_SOURCE", "VM2API_GEMINI_PAYLOAD_SOURCE", "VM2API_DIR", "GEMINI_HOST_UNIT_DIR")


class Run:
    """One bash run: its outcome, what systemctl and agw were asked, the socket directory that was named
    (None when the setting was left out), and what the directory of the unit files holds afterwards."""

    def __init__(self, result: subprocess.CompletedProcess, root: Path, socket_dir: str | None):
        self.result = result
        self.socket_dir = socket_dir
        self.systemctl = self.lines(root, "systemctl.log")
        self.agw = self.lines(root, "agw.log")
        self.unit_files = {str(path.relative_to(root / "systemd")): path.read_text(encoding="utf-8")
                           for path in (root / "systemd").rglob("*") if path.is_file()}

    @staticmethod
    def lines(root: Path, name: str) -> list[str]:
        path = root / name
        return path.read_text(encoding="utf-8").splitlines() if path.exists() else []


def run(command: str, env_file: str = "", env: dict[str, str] | None = None, with_socket: str = "present",
        arch: str = "amd64", put: dict[str, str] | None = None) -> Run:
    """`with_socket` is "present" for a temporary socket directory with a socket in it, "missing" for one
    without, "default" to leave VM2API_GEMINI_SOCKET_DIR out so that the gateway's own directory is looked
    at. `put` names files to lay down first, relative to the directory of the unit files."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        (root / ".env").write_text(env_file, encoding="utf-8")
        (root / "systemd").mkdir()
        for relative, text in (put or {}).items():
            path = root / "systemd" / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding="utf-8")
        child_env = {name: value for name, value in os.environ.items() if name not in UNSET}
        child_env.update({"TEST_ROOT": tmp, "NO_START": "0", "HOST_ARCH": arch, "GEMINI_HOST_UNIT_DIR": str(root / "systemd")})
        socket_dir = None
        if with_socket != "default":
            socket_dir = str(root / "sockets")
            (root / "sockets").mkdir()
            if with_socket == "present":
                with socket.socket(socket.AF_UNIX) as listener:
                    listener.bind(str(root / "sockets" / "control.sock"))
            child_env["VM2API_GEMINI_SOCKET_DIR"] = socket_dir
        child_env.update(env or {})
        result = subprocess.run(["bash", "-s"], input=DEFINITIONS + RECORDING + command,
                                env=child_env, capture_output=True, text=True, timeout=30)
        return Run(result, root, socket_dir)


def refusal(unit: str) -> str:
    return f"{unit}.d/{REFUSAL}"


class GatewayHostTests(unittest.TestCase):
    UNIT = "[Service]\nExecStart=/usr/bin/python3 /usr/local/lib/vm2api-gemini/scripts/gemini-host.py --public-key /keys/ed.pub\n"

    def prepare(self, put: dict[str, str] | None = None, **options) -> Run:
        files = {"vm2api-gemini.service": self.UNIT, **(put or {})}
        return run('INSTALL_DIR="$TEST_ROOT"; prepare_gemini_host v2.0.167 image || echo "rc=$?"', put=files, **options)

    def assert_kept_down(self, outcome: Run) -> None:
        self.assertEqual(outcome.systemctl, [f"disable --now {unit}" for unit in STOCK_UNITS] + ["daemon-reload"]
                         + [f"is-active {unit}" for unit in STOCK_UNITS])
        for unit in STOCK_UNITS:
            text = outcome.unit_files.get(refusal(unit))
            self.assertIsNotNone(text, unit)
            self.assertIn("RefuseManualStart=yes\n", text)
            self.assertIn(f"ConditionPathExists=!{outcome.socket_dir}\n", text)
        self.assertEqual(outcome.unit_files.get("vm2api-gemini.service"), self.UNIT)
        self.assertNotIn("没有停下", outcome.result.stdout)

    def test_gateway_mode_stops_the_stock_host_and_refuses_every_start(self):
        outcome = self.prepare(env_file="VM2API_GEMINI_HOST=gateway\n")
        self.assertEqual(outcome.result.returncode, 0, outcome.result.stderr)
        self.assertNotIn("rc=", outcome.result.stdout)
        self.assert_kept_down(outcome)
        self.assertEqual(outcome.agw, ["vm2api check"])
        self.assertIn("Gemini 宿主为 Antigravity 网关", outcome.result.stdout)

    def test_the_shell_environment_decides_too(self):
        outcome = self.prepare(env={"VM2API_GEMINI_HOST": "gateway"})
        self.assertNotIn("rc=", outcome.result.stdout)
        self.assertEqual(outcome.agw, ["vm2api check"])
        self.assert_kept_down(outcome)

    def test_without_a_socket_it_fails_but_the_stock_host_stays_down(self):
        outcome = self.prepare(env_file="VM2API_GEMINI_HOST=gateway\n", with_socket="missing")
        self.assertIn("rc=1", outcome.result.stdout)
        self.assertIn("agw vm2api check", outcome.result.stdout)
        self.assertEqual(outcome.agw, [])
        self.assert_kept_down(outcome)

    def test_a_stock_host_that_does_not_stop_is_reported(self):
        outcome = self.prepare(env_file="VM2API_GEMINI_HOST=gateway\n", env={"STOCK_STATE": "active"})
        self.assertNotIn("rc=", outcome.result.stdout)
        self.assertIn("没有停下（active）", outcome.result.stdout)

    def test_a_failing_contract_check_only_warns(self):
        outcome = self.prepare(env_file="VM2API_GEMINI_HOST=gateway\n", env={"AGW_RESULT": "1"})
        self.assertNotIn("rc=", outcome.result.stdout)
        self.assertIn("约定有变化", outcome.result.stdout)
        self.assertEqual(outcome.agw, ["vm2api check"])

    def test_without_a_setting_the_gateways_own_directory_is_looked_at(self):
        if Path("/var/lib/antigravity-gateway/vm2api/control.sock").exists():
            self.skipTest("the gateway answers on this host")
        outcome = self.prepare(env_file="VM2API_GEMINI_HOST=gateway\n", with_socket="default")
        self.assertIn("/var/lib/antigravity-gateway/vm2api/control.sock", outcome.result.stdout)
        self.assertIn("rc=1", outcome.result.stdout)
        for unit in STOCK_UNITS:
            self.assertIn("ConditionPathExists=!/var/lib/antigravity-gateway/vm2api\n", outcome.unit_files.get(refusal(unit), ""))

    def test_any_other_setting_gives_the_stock_host_its_start_back(self):
        left = {refusal(unit): "[Unit]\nRefuseManualStart=yes\n" for unit in STOCK_UNITS}
        for value in ("", "gateway2", "Gateway", "agw"):
            with self.subTest(value=value):
                outcome = self.prepare(env_file="VM2API_GEMINI_HOST=%s\n" % value, arch="arm64",
                                       put=dict(left, **{"vm2api-gemini.service": self.UNIT}))
                self.assertNotIn("rc=", outcome.result.stdout)
                self.assertEqual(outcome.systemctl, ["daemon-reload"])
                self.assertEqual(outcome.agw, [])
                self.assertEqual(outcome.unit_files, {"vm2api-gemini.service": self.UNIT})
                self.assertIn("仅支持 Linux amd64", outcome.result.stdout)


class ControlContainerTests(unittest.TestCase):
    def name(self, env_file: str = "", env: dict[str, str] | None = None) -> str:
        outcome = run('INSTALL_DIR="$TEST_ROOT"; control_container', env_file=env_file, env=env)
        self.assertEqual(outcome.result.returncode, 0, outcome.result.stderr)
        return outcome.result.stdout.strip()

    def test_default_is_the_compose_service(self):
        self.assertEqual(self.name(), "vm2api")

    def test_the_env_file_names_the_container(self):
        self.assertEqual(self.name("VM2API_CONTAINER_NAME=vm2api-gemini\n"), "vm2api-gemini")

    def test_the_shell_environment_wins(self):
        self.assertEqual(self.name("VM2API_CONTAINER_NAME=from-file\n", {"VM2API_CONTAINER_NAME": "from-shell"}), "from-shell")


if __name__ == "__main__":
    unittest.main()
