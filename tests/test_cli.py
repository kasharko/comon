import subprocess
import sys
import unittest


class CliTests(unittest.TestCase):
    def run_python(self, *args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, *args],
            check=False,
            capture_output=True,
            text=True,
            timeout=10,
        )

    def test_imports_are_idle(self) -> None:
        result = self.run_python(
            "-c",
            """
import asyncio
import sys
import threading
from unittest.mock import patch

def audit(event, args):
    if event.startswith(("socket.", "subprocess.", "os.fork", "os.spawn")):
        raise AssertionError(event)

sys.addaudithook(audit)
with patch.object(threading.Thread, "start", side_effect=AssertionError), \\
     patch.object(asyncio.BaseEventLoop, "create_task", side_effect=AssertionError):
    import comon, comon.interchange, comon.cli, comon.probes, comon.service, comon.__main__
""",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual((result.stdout, result.stderr), ("", ""))

    def test_help(self) -> None:
        result = self.run_python("-m", "comon", "--help")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("demo", result.stdout)
        self.assertIn("CoMon", result.stdout)
        self.assertIn("comon", result.stdout)

    def test_demo(self) -> None:
        result = self.run_python("-m", "comon", "demo")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            result.stdout.splitlines(),
            [
                "Synthetic demo (offline)",
                "Connection time = 10 ms",
                "Total time = 30 ms",
            ],
        )

    def test_reject_target(self) -> None:
        result = self.run_python("-m", "comon", "demo", "--target", "example.invalid")
        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stdout, "")
