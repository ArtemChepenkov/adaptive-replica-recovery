"""Exercise actual campaign calibration functions with fake external probes."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


SOURCE = Path(__file__).with_name("run-final-experiments.sh").read_text()
FUNCTIONS = SOURCE[SOURCE.index("validate_profile() {"):SOURCE.index("run_final_case() {")]


class CampaignCalibrationRetryTest(unittest.TestCase):
    def run_calibration(self, failures):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            scripts = root / "infrastructure/scripts"
            scripts.mkdir(parents=True)
            (root / "calibration").mkdir()
            (scripts / "apply-profile.sh").write_text(
                '#!/bin/bash\ntest -f "$TEST_ROOT/passed"\n')
            (scripts / "calibrate-disk.sh").write_text(
                '#!/bin/bash\n'
                'n=$(cat "$TEST_ROOT/count" 2>/dev/null || echo 0)\n'
                'n=$((n+1)); echo "$n" > "$TEST_ROOT/count"\n'
                'mkdir "$2"; echo "$n" > "$2/attempt"\n'
                'echo "{\\\"attempt\\\":$n}"\n'
                'if (( n <= FAILURES )); then exit 1; fi\n'
                'touch "$TEST_ROOT/passed"\n')
            env = {**os.environ, "TEST_ROOT": folder, "FAILURES": str(failures)}
            result = subprocess.run(
                ["bash", "-c", 'set -euo pipefail\nROOT="$TEST_ROOT"; '
                 'evidence="$TEST_ROOT"\n' + FUNCTIONS +
                 '\nif validate_profile_with_retry disk-constrained; then exit 0; else exit 1; fi'],
                env=env, capture_output=True, text=True)
            attempts = int((root / "count").read_text())
            first = (root / "calibration/disk-constrained/disk/attempt").read_text()
            retry = root / "calibration/disk-constrained-retry-1/disk/attempt"
            second = retry.read_text() if retry.exists() else None
            return result, attempts, first, second

    def test_transient_failure_retries_and_preserves_both_attempts(self):
        result, attempts, first, second = self.run_calibration(1)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual((attempts, first.strip(), second.strip()), (2, "1", "2"))

    def test_two_failures_remain_rejected_and_retry_is_bounded(self):
        result, attempts, _, second = self.run_calibration(2)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(attempts, 2)
        self.assertEqual(second.strip(), "2")

    def test_success_does_not_repeat_probe(self):
        result, attempts, _, second = self.run_calibration(0)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(attempts, 1)
        self.assertIsNone(second)


if __name__ == "__main__":
    unittest.main()
