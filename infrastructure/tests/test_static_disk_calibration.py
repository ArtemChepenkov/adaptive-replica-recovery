import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

SPEC = importlib.util.spec_from_file_location('static_disk', Path(__file__).resolve().parents[1] / 'scripts/calibrate-static-disk.py')
disk = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(disk)


class Engine:
    def __init__(self, ignore_caps=False, reject_caps=False):
        self.containers, self.volumes, self.commands = {}, {}, []
        self.ignore_caps, self.reject_caps = ignore_caps, reject_caps

    def __call__(self, command, **kwargs):
        args = command[1:]
        self.commands.append(args)
        def result(value='', code=0, error=''):
            return subprocess.CompletedProcess(command, code, value, error)
        if args[:2] == ['image', 'inspect']:
            return result('[{"Id":"sha256:local-image"}]')
        if args[0] == 'version':
            return result('{"Server":{"Version":"29.9.3"}}')
        if args[:2] == ['volume', 'create']:
            owner = args[3].split('=', 1)[1]
            self.volumes[args[-1]] = {'Labels': {disk.LABEL: owner}}
            return result(args[-1])
        if args[:2] in (['volume', 'inspect'], ['container', 'inspect']) or args[0] == 'inspect':
            data = self.volumes if args[0] == 'volume' else self.containers
            if args[-1] not in data:
                return result('[]', 1, 'No such ' + ('volume' if args[0] == 'volume' else 'container'))
            return result(json.dumps([data[args[-1]]]))
        if args[0] == 'run':
            name, owner = args[args.index('--name')+1], args[args.index('--label')+1].split('=', 1)[1]
            if self.reject_caps and '--device-read-bps' in args:
                return result('', 1, 'kernel does not support requested startup device throttle')
            self.containers[name] = {'Config': {'Labels': {disk.LABEL: owner}},
                                     'HostConfig': {'NanoCpus': 1000000000, 'NetworkMode': 'none'}}
            return result(name)
        if args[0] == 'rm':
            self.containers.pop(args[-1], None)
            return result(args[-1])
        if args[:2] == ['volume', 'rm']:
            self.volumes.pop(args[-1], None)
            return result(args[-1])
        if args[0] == 'exec':
            name, command = args[1], args[2:]
            if command[0] == 'python3':
                return result('False' if 'os.access' in command[-1] else '{"device":"8:16","bootId":"boot"}')
            if command[0] == 'cat':
                path = command[-1]
                if path.endswith('/uevent'):
                    return result('DEVNAME=sdb\n')
                if path.endswith('/io.max'):
                    return result('8:16 rbps=4194304 wbps=2097152' if name.endswith('-capped') and not self.ignore_caps else '')
                if path.endswith('/io.stat'):
                    return result('8:16 rbytes=1048576 wbytes=1048576')
            if 'fio' in command:
                direction = next(x.split('=', 1)[1] for x in command if x.startswith('--rw='))
                rate = (4 if direction == 'read' else 2) if name.endswith('-capped') else 100
                return result(json.dumps({'jobs': [{'error': 0, direction: {'bw_bytes': rate*disk.MIB, 'runtime': 10000}}]}))
        raise AssertionError('Unexpected command ' + repr(args))


class StaticDiskCalibrationTest(unittest.TestCase):
    def test_partial_or_failed_fio_is_rejected(self):
        for reading in ({'jobs': []}, {'jobs': [{'error': 1}]},
                        {'jobs': [{'error': 0, 'read': {'bw_bytes': 4000, 'runtime': 1000}}]},
                        {'jobs': [{'error': 0, 'read': {'bw_bytes': float('nan'), 'runtime': 10000}}]}):
            with self.subTest(reading=reading), self.assertRaises((ValueError, KeyError)):
                disk.measurement(json.dumps(reading), 'read', 10)

    def test_readback_uses_exact_data_device_not_another_device(self):
        raw = '8:0 rbps=4194304 wbps=2097152\n8:16 rbps=max wbps=max'
        self.assertEqual('max', disk.io_limits(raw, '8:16')['rbps'])
        self.assertIsNone(disk.io_limits(raw, '8:32'))
        self.assertIsNone(disk.io_limits(raw + '\n8:16 rbps=123', '8:16'))

    def test_slow_baseline_does_not_prove_a_cap(self):
        baseline = {d: {'meanMiBps': 2} for d in ('read', 'write')}
        capped = {'read': {'meanMiBps': 4}, 'write': {'meanMiBps': 2}}
        checks = disk.assess(baseline, capped, {'read': 4, 'write': 2})
        self.assertFalse(any(c['passed'] for c in checks.values()))

    def test_measured_startup_cap_preserves_readonly_runtime_distinction_and_cleans(self):
        with tempfile.TemporaryDirectory() as directory:
            engine = Engine()
            probe = disk.Probe(Path(directory), engine)
            result = probe.run('local:test', {'read': 4, 'write': 2}, 10)
            self.assertEqual('MEASURED', result['status'])
            self.assertFalse(result['runtimeIoMaxWritable'])
            self.assertFalse(result['kafkaTopologyAdmitted'])
            self.assertTrue(result['staticStartupReadbackVerified'])
            starts = [c for c in engine.commands if c[0] == 'run']
            self.assertEqual(2, len(starts))
            self.assertNotIn('--device-read-bps', starts[0])
            self.assertIn('/dev/sdb:4194304', starts[1])
            self.assertIn('/dev/sdb:2097152', starts[1])
            self.assertTrue(all('--pull=never' in c for c in starts))
            self.assertTrue(probe.cleanup()['success'])
            self.assertFalse(engine.containers or engine.volumes)
            self.assertTrue((Path(directory)/'capped-read-io-stat.json').is_file())

    def test_requested_limits_without_actual_readback_are_not_admitted(self):
        with tempfile.TemporaryDirectory() as directory:
            engine = Engine(ignore_caps=True)
            probe = disk.Probe(Path(directory), engine)
            with self.assertRaisesRegex(disk.NotAdmitted, 'not confirmed'):
                probe.run('local:test', {'read': 4, 'write': 2}, 10)
            self.assertTrue(probe.cleanup()['success'])
            fio_calls = [c for c in engine.commands if c[0] == 'exec' and 'fio' in c and c[1].endswith('-capped')]
            self.assertEqual([], fio_calls)

    def test_kernel_startup_rejection_is_distinct_from_measurement_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            probe = disk.Probe(Path(directory), Engine(reject_caps=True))
            with self.assertRaisesRegex(disk.NotAdmitted, 'Docker rejected startup-only'):
                probe.run('local:test', {'read': 4, 'write': 2}, 10)
            self.assertTrue(probe.cleanup()['success'])

    def test_foreign_resource_is_not_removed(self):
        with tempfile.TemporaryDirectory() as directory:
            engine = Engine()
            probe = disk.Probe(Path(directory), engine)
            engine.containers[probe.names[0]] = {'Config': {'Labels': {disk.LABEL: 'foreign'}}}
            self.assertFalse(probe.cleanup()['success'])
            self.assertIn(probe.names[0], engine.containers)
            self.assertFalse(any(c[0] == 'rm' for c in engine.commands))

    def test_daemon_error_is_not_treated_as_absence(self):
        with tempfile.TemporaryDirectory() as directory:
            def unavailable(command, **kwargs):
                return subprocess.CompletedProcess(command, 1, '', 'daemon unavailable')
            probe = disk.Probe(Path(directory), unavailable)
            self.assertFalse(probe.cleanup()['success'])

    def test_device_or_cgroup_not_exposed_is_not_admitted(self):
        for unavailable_path in ('/sys/dev/block/8:16/uevent', '/sys/fs/cgroup/io.max'):
            with self.subTest(path=unavailable_path), tempfile.TemporaryDirectory() as directory:
                engine = Engine()
                def missing(command, **kwargs):
                    if command[-1] == unavailable_path:
                        return subprocess.CompletedProcess(command, 1, '', 'No such file or directory')
                    return engine(command, **kwargs)
                probe = disk.Probe(Path(directory), missing)
                with self.assertRaises(disk.NotAdmitted):
                    probe.run('local:test', {'read': 4, 'write': 2}, 10)
                self.assertTrue(probe.cleanup()['success'])


if __name__ == '__main__':
    unittest.main()
