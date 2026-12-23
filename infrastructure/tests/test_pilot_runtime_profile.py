"""Exercise the runtime's actual shell guard, without Docker or external services."""
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

RUNTIME = Path(__file__).with_name('acceptance-runtime.sh')


@unittest.skipUnless(sys.platform.startswith('linux'), 'Actual shell guard is exercised on Linux/WSL')
class PilotRuntimeProfileTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.case = self.root / 'results' / 'pilot-one'
        self.case.mkdir(parents=True)
        self.runtime = self.case / 'runtime'
        self.profile = self.case / 'pilot-actuator.json'
        self.profile.write_text('{}', encoding='utf-8')

    def call(self, profile=None, schema='2', runtime=None):
        return subprocess.run(['bash', '-c',
            'source "$1"; export ACCEPTANCE_SCHEMA_VERSION="$2"; acceptance_pilot_profile "$3" "$4" "$5"',
            'guard', str(RUNTIME), schema, str(self.root), str(runtime or self.runtime),
            str(self.profile if profile is None else profile)], capture_output=True, text=True, timeout=5)

    def test_normal_runtime_does_not_enable_a_profile(self):
        result = self.call(profile='', schema='1')
        self.assertEqual(0, result.returncode)
        self.assertEqual('', result.stdout)

    def test_explicit_owned_profile_returns_only_its_canonical_path(self):
        result = self.call()
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertEqual(str(self.profile.resolve()), result.stdout.strip())
        self.assertFalse(self.runtime.exists())

    def test_legacy_schema_cannot_mount_a_pilot(self):
        self.assertEqual(2, self.call(schema='1').returncode)

    def test_missing_file_is_rejected(self):
        self.profile.unlink()
        self.assertEqual(2, self.call().returncode)

    def test_symlink_is_rejected_even_when_target_is_owned(self):
        alias = self.case / 'alias.json'
        alias.symlink_to(self.profile)
        self.assertEqual(2, self.call(profile=alias).returncode)

    def test_another_case_cannot_supply_the_profile(self):
        other = self.root / 'results' / 'other' / 'pilot-actuator.json'
        other.parent.mkdir()
        other.write_text('{}', encoding='utf-8')
        self.assertEqual(2, self.call(profile=other).returncode)

    def test_runtime_outside_results_is_rejected(self):
        self.assertEqual(2, self.call(runtime=self.root / 'unrelated' / 'runtime').returncode)

    def test_oversized_profile_is_rejected_before_startup(self):
        self.profile.write_bytes(b' ' * 65537)
        self.assertEqual(2, self.call().returncode)


if __name__ == '__main__':
    unittest.main()
