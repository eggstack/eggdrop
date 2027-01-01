"""Run the bounded sustained installed-wheel fixture in isolated interpreters."""
import json
from pathlib import Path
import subprocess
import sys
import unittest


class SustainedLoad(unittest.TestCase):
    def test_sustained_load_all_adapters(self):
        fixture = Path(__file__).resolve().parents[1] / "qualification" / "soak.py"
        for adapter in ("asgi", "threaded-asgi", "wsgi", "rsgi"):
            with self.subTest(adapter=adapter):
                result = subprocess.run(
                    [sys.executable, "-I", str(fixture), "--adapter", adapter],
                    capture_output=True, text=True, timeout=120,
                )
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                record = json.loads(result.stdout)
                self.assertEqual(record["adapter"], adapter)
                self.assertEqual(record["bursts"], 20)
                self.assertEqual(record["concurrency"], 4)
                self.assertEqual(record["unexpected_errors"], 0)
                self.assertEqual(record["expected_wire_503"], 21)
                self.assertEqual(record["application_counts"][:4], [0, 4, 109, 109])
                print("EGGDROP_SOAK " + json.dumps(record, sort_keys=True), flush=True)
