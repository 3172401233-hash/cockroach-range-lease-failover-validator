import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from range_lease_failover.cli import main


ROOT = Path(__file__).resolve().parents[1]


class CliTests(unittest.TestCase):
    def test_module_entry_help(self):
        completed = subprocess.run(
            [sys.executable, "-m", "range_lease_failover", "--help"],
            cwd=ROOT,
            text=True,
            capture_output=True,
            timeout=10,
            check=False,
        )
        self.assertEqual(completed.returncode, 0, msg=completed.stderr)
        self.assertIn("campaign", completed.stdout)
        self.assertIn("narrative", completed.stdout)

    def test_quick_cli_writes_json_report(self):
        with tempfile.NamedTemporaryFile(suffix=".json", delete=False) as handle:
            output_path = handle.name
        try:
            exit_code = main(
                [
                    "--quick",
                    "--fail-on-failure",
                    "--output",
                    output_path,
                ]
            )
            self.assertEqual(exit_code, 0)
            with open(output_path, encoding="utf-8") as handle:
                report = json.load(handle)
            self.assertTrue(report["gates"]["passed"])
        finally:
            Path(output_path).unlink(missing_ok=True)


if __name__ == "__main__":
    unittest.main()
