import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

module_path = Path(__file__).resolve().parents[1] / 'scripts/lab-resources.py'
spec = importlib.util.spec_from_file_location('lab_resources', module_path)
lab = importlib.util.module_from_spec(spec)
spec.loader.exec_module(lab)


def reply(text='', code=0):
    return subprocess.CompletedProcess([], code, text, '')


class LabResourcesTest(unittest.TestCase):
    def test_capabilities_accepts_engine_prefixed_network_capability(self):
        data, _ = lab.profile('normal')
        info = {'HostConfig': {'CapAdd': ['CAP_NET_ADMIN']}}
        details = {'profile': data, 'brokers': {'broker-4': {'containerId': '4' * 64}}}
        with patch.object(lab, 'network_owner', return_value=None), patch.object(lab, 'qdiscs', return_value=[]), \
                patch.object(lab, 'execute', return_value=reply('[]')):
            lab.capabilities(details, {'broker-4': info})

    def test_read_only_disk_capability_requires_supported_engine_update(self):
        data, _ = lab.profile('disk-constrained')
        target = {'containerId': '4' * 64, 'devicePath': '/dev/sdf',
                  'privateCgroup': True, 'ioMaxWritable': False}
        details = {'profile': data, 'brokers': {'broker-4': target}}
        info = {'HostConfig': {'CapAdd': ['CAP_NET_ADMIN']}}

        def execute(container, *args, **kwargs):
            if args[0] == 'ip':
                return reply('[]')
            return reply('io cpu memory')

        with patch.object(lab, 'network_owner', return_value=None), patch.object(lab, 'qdiscs', return_value=[]), \
                patch.object(lab, 'execute', side_effect=execute), patch.object(lab, 'docker', return_value=reply('27.5.1')):
            with self.assertRaisesRegex(lab.Unsupported, '29.6'):
                lab.capabilities(details, {'broker-4': info})
        with patch.object(lab, 'network_owner', return_value=None), patch.object(lab, 'qdiscs', return_value=[]), \
                patch.object(lab, 'execute', side_effect=execute), patch.object(lab, 'docker', return_value=reply('29.9.3')):
            lab.capabilities(details, {'broker-4': info})

    def test_waits_until_all_live_kafka_peers_no_longer_report_stopped_broker(self):
        brokers = {f'broker-{index}': {'Id': str(index) * 64, 'State': {'Running': True}}
                   for index in (1, 2, 6)}
        live = ('ID  HOST      PORT  RACK    STATE     ENDPOINT_TYPE\n'
                '1   broker-1  9092  zone-a  unfenced  broker\n'
                '2   broker-2  9092  zone-b  unfenced  broker')
        stale = live + '\n6   broker-6  9092  zone-c  unfenced  broker'
        with patch.object(lab, 'execute', side_effect=[reply(live), reply(), reply(stale), reply(live)]) as execute, \
                patch.object(lab.time, 'sleep'):
            lab.wait_for_broker_fencing(brokers, 'broker-6')
        self.assertEqual([call.args[0] for call in execute.call_args_list], ['1' * 64] + ['2' * 64] * 3)

    def test_bad_profile_and_unknown_fault_are_rejected_before_docker(self):
        with patch.object(lab, 'docker') as docker:
            for name in ('../normal', 'normal;true', 'missing-profile'):
                with self.assertRaises(ValueError):
                    lab.profile(name)
            with self.assertRaises(ValueError):
                lab.fault('apply', 'RUN_SHELL', 'broker-4')
            with self.assertRaises(ValueError):
                lab.main(['profile', 'apply'])
            docker.assert_not_called()

    def test_fencing_timeout_reports_the_failed_probe(self):
        brokers = {f'broker-{index}': {'Id': str(index) * 64, 'State': {'Running': True}}
                   for index in (1, 6)}
        with patch.object(lab, 'execute', side_effect=subprocess.TimeoutExpired('docker exec', 12)), \
                patch.object(lab.time, 'monotonic', side_effect=[0, 0, 121]), patch.object(lab.time, 'sleep'):
            with self.assertRaisesRegex(RuntimeError, 'probe timed out after 12'):
                lab.wait_for_broker_fencing(brokers, 'broker-6')

    def test_fencing_command_failure_keeps_exit_code_and_stderr(self):
        brokers = {f'broker-{index}': {'Id': str(index) * 64, 'State': {'Running': True}}
                   for index in (1, 6)}
        failed = subprocess.CompletedProcess([], 1, '1 broker-1 9092 zone-a unfenced broker', 'probe failed')
        with patch.object(lab, 'execute', return_value=failed), \
                patch.object(lab.time, 'monotonic', side_effect=[0, 0, 121]), patch.object(lab.time, 'sleep'):
            with self.assertRaisesRegex(RuntimeError, 'exit=1.*probe failed'):
                lab.wait_for_broker_fencing(brokers, 'broker-6')

    def test_fencing_budget_covers_sequential_jvms_on_constrained_brokers(self):
        brokers = {f'broker-{index}': {'Id': str(index) * 64, 'State': {'Running': True}}
                   for index in range(1, 7)}
        live = '\n'.join(f'{index} broker-{index} 9092 zone-a unfenced broker' for index in range(1, 6))
        clock = [0]

        def execute(container, *args, timeout, **kwargs):
            duration = 15 if container == '4' * 64 else 10
            if timeout < duration:
                clock[0] += timeout
                raise subprocess.TimeoutExpired('docker exec', timeout)
            clock[0] += duration
            return reply(live)

        with patch.object(lab, 'execute', side_effect=execute) as probe, \
                patch.object(lab.time, 'monotonic', side_effect=lambda: clock[0]), \
                patch.object(lab.time, 'sleep', side_effect=lambda seconds: clock.__setitem__(0, clock[0] + seconds)):
            lab.wait_for_broker_fencing(brokers, 'broker-6')
        self.assertEqual([call.args[0] for call in probe.call_args_list], [str(index) * 64 for index in range(1, 6)])

    def test_restart_fault_observation_is_captured_before_start_and_health_wait(self):
        identifier = '4' * 64
        infos = {'broker-4': {'Id': identifier, 'State': {'Running': True}}}
        details = {'brokers': {'broker-4': {'containerId': identifier}}}
        calls, running = [], [False]
        def docker(*args, **kwargs):
            calls.append(args[0])
            if args[0] == 'start': running[0] = True
            if args[0] == 'inspect':
                return reply(json.dumps([{'State': {'Running': running[0], 'Health': {'Status': 'healthy'}}}]))
            return reply()
        timestamp = '2026-10-31T12:00:00.123456Z'
        def clock():
            calls.append('observed')
            return timestamp
        with patch.object(lab, 'containers', return_value=infos), patch.object(lab, 'metadata', return_value=details), \
                patch.object(lab, 'capabilities'), patch.object(lab, 'save_originals'), \
                patch.object(lab, 'docker', docker), patch.object(lab, 'observed_now', clock):
            result = lab.fault('apply', 'RESTART_BROKER', 'broker-4')
            self.assertEqual(result['faultObservedAt'], timestamp)
            self.assertLess(calls.index('observed'), calls.index('start'))

    def test_domain_observation_uses_first_confirmed_target_and_records_each_target(self):
        infos = {f'broker-{number}': {'Id': str(number) * 64, 'State': {'Running': True},
                  'Config': {'Env': ['BROKER_RACK=' + ('zone-a' if number in (1, 4) else 'zone-b')]}}
                 for number in (1, 2, 4)}
        details = {'brokers': {name: {'containerId': info['Id']} for name, info in infos.items()}}
        times = ['2026-10-31T12:00:00Z', '2026-10-31T12:00:02Z']
        with patch.object(lab, 'containers', return_value=infos), patch.object(lab, 'metadata', return_value=details), \
                patch.object(lab, 'capabilities'), patch.object(lab, 'save_originals'), patch.object(lab, 'set_network'), \
                patch.object(lab, 'execute', return_value=reply()), patch.object(lab, 'observed_now', side_effect=times):
            result = lab.fault('apply', 'ISOLATE_DOMAIN', 'zone-a')
            self.assertEqual(result['faultObservedAt'], times[0])
            self.assertEqual([item['observedAt'] for item in result['targetObservations']], times)

    def test_resource_fault_observation_follows_verified_profile_apply(self):
        infos = {'broker-4': {'Id': '4' * 64}}
        details = {'brokers': {'broker-4': {'containerId': '4' * 64}}}
        calls = []
        with patch.object(lab, 'containers', return_value=infos), patch.object(lab, 'metadata', return_value=details), \
                patch.object(lab, 'capabilities'), patch.object(lab, 'admission'), \
                patch.object(lab, 'apply_profile', side_effect=lambda *args: calls.append('apply-confirmed') or {}), \
                patch.object(lab, 'observed_now', side_effect=lambda: calls.append('observed') or '2026-10-31T12:00:00Z'):
            result = lab.fault('apply', 'LIMIT_NETWORK', 'broker-4')
            self.assertEqual(calls, ['apply-confirmed', 'observed'])
            self.assertEqual(result['faultObservedAt'], '2026-10-31T12:00:00Z')

    def test_dev_topology_does_not_start_old_final_members_and_pending_identity_is_exact(self):
        infos = [{'Id': str(index) * 64, 'Config': {'Labels': {
            'com.docker.compose.project': lab.PROJECT, 'com.docker.compose.service': f'broker-{index}'}}}
                 for index in range(1, 7)]
        def docker(*args, **kwargs):
            return reply(' '.join(info['Id'] for info in infos)) if args[0] == 'ps' else reply(json.dumps(infos))
        with patch.dict(lab.os.environ, {'LAB_BROKER_IDS': '1,2,3,4'}), patch.object(lab, 'docker', docker), \
                patch.object(lab, 'read_state', return_value={'brokers': {'broker-6': {'containerId': '6' * 64}}}):
            self.assertEqual(set(lab.containers()), {'broker-1', 'broker-2', 'broker-3', 'broker-4'})
            self.assertEqual(set(lab.containers(True)), {'broker-1', 'broker-2', 'broker-3', 'broker-4', 'broker-6'})
        with patch.dict(lab.os.environ, {'LAB_BROKER_IDS': '1,2,3,4'}), patch.object(lab, 'docker', docker), \
                patch.object(lab, 'read_state', return_value={'brokers': {'broker-6': {'containerId': 'a' * 64}}}):
            self.assertNotIn('broker-6', lab.containers(True))

    def test_cleanup_refuses_a_foreign_ingress_filter(self):
        with patch.object(lab, 'qdiscs', return_value=[{'kind': 'ingress', 'dev': 'eth0'}]), \
                patch.object(lab, 'owns_ingress', return_value=False), patch.object(lab, 'execute') as execute:
            with self.assertRaisesRegex(lab.Unsupported, 'Unmanaged ingress'):
                lab.clear_network('a' * 64)
            execute.assert_not_called()

    def test_ingress_uses_queued_ifb_shaping_instead_of_packet_policing(self):
        target = {'containerId': 'a' * 64, 'interfaces': ['eth0', 'eth1']}
        network = {'egressMbit': None, 'ingressMbit': 100, 'delayMs': 0, 'jitterMs': 0, 'lossPercent': 0}
        calls = []
        with patch.object(lab, 'clear_network'), \
                patch.object(lab, 'record_ifb_intent', side_effect=lambda container, interface: calls.append(('intent', interface))), \
                patch.object(lab, 'execute', side_effect=lambda container, *args, **kwargs: calls.append(args) or reply()):
            lab.set_network(target, network)
        for number in ('0', '1'):
            interface = 'recovery-ifb' + number
            self.assertLess(calls.index(('intent', interface)), calls.index(('ip', 'link', 'add', interface, 'type', 'ifb')))
            self.assertTrue(any(args[:3] == ('tc', 'class', 'replace') and interface in args for args in calls))
            self.assertTrue(any('mirred' in args and interface in args for args in calls))
        self.assertFalse(any('police' in args for args in calls))

    def test_cleanup_removes_only_journaled_ifb_after_ingress_redirect(self):
        entry = {'containerId': 'a' * 64, 'ownedIfb': ['recovery-ifb0']}
        state = {'brokers': {'broker-4': entry}}
        qdiscs = [{'kind': 'htb', 'root': True, 'dev': 'recovery-ifb0', 'handle': lab.ROOT_HANDLE},
                  {'kind': 'ingress', 'dev': 'eth0'}]
        with patch.object(lab, 'network_owner', return_value=entry), patch.object(lab, 'qdiscs', return_value=qdiscs), \
                patch.object(lab, 'owns_ingress', return_value=True), patch.object(lab, 'execute', return_value=reply()) as execute, \
                patch.object(lab, 'read_state', return_value=state), patch.object(lab, 'write_state') as write:
            lab.clear_network('a' * 64)
            self.assertEqual(execute.call_args_list[0].args[1:], ('tc', 'qdisc', 'del', 'dev', 'eth0', 'ingress'))
            self.assertEqual(execute.call_args_list[-1].args[1:], ('ip', 'link', 'del', 'dev', 'recovery-ifb0'))
            self.assertEqual(entry['ownedIfb'], [])
            write.assert_called_once()

    def test_read_only_cgroup_uses_engine_api_and_checks_kernel_limits(self):
        target = {'containerId': 'a' * 64, 'device': '8:80', 'devicePath': '/dev/sdf',
                  'privateCgroup': True, 'ioMaxWritable': False}
        with patch.object(lab, 'execute', side_effect=[reply(), reply('8:80 rbps=4194304 wbps=2097152\n')]), \
                patch.object(lab, 'engine_update') as update:
            lab.set_disk(target, {'readMiBps': 4, 'writeMiBps': 2})
            update.assert_called_once_with('a' * 64, {
                'BlkioDeviceReadBps': [{'Path': '/dev/sdf', 'Rate': 4194304}],
                'BlkioDeviceWriteBps': [{'Path': '/dev/sdf', 'Rate': 2097152}]})
        with patch.object(lab, 'execute', return_value=reply()), patch.object(lab, 'engine_update'):
            with self.assertRaisesRegex(lab.Unsupported, 'does not confirm'):
                lab.set_disk(target, {'readMiBps': 4, 'writeMiBps': 2})

    def test_engine_api_removes_disk_limit_using_kernel_unlimited_value(self):
        target = {'containerId': 'a' * 64, 'device': '8:80', 'devicePath': '/dev/sdf',
                  'privateCgroup': True, 'ioMaxWritable': False}
        with patch.object(lab, 'execute', side_effect=[reply('8:80 rbps=4194304 wbps=2097152\n'), reply()]), \
                patch.object(lab, 'engine_update') as update:
            lab.set_disk(target, {'readMiBps': None, 'writeMiBps': None})
            self.assertEqual(update.call_args.args[1]['BlkioDeviceReadBps'][0]['Rate'], 2 ** 64 - 1)
            self.assertEqual(update.call_args.args[1]['BlkioDeviceWriteBps'][0]['Rate'], 2 ** 64 - 1)

    def test_cleanup_clears_disk_limit_before_restarting_stopped_broker(self):
        identifier = '4' * 64
        state = {'brokers': {'broker-4': {
            'containerId': identifier, 'devicePath': '/dev/sdf',
            'resources': {'NanoCpus': 1000000000, 'CpuPeriod': 0, 'CpuQuota': 0,
                          'BlkioDeviceReadBps': [], 'BlkioDeviceWriteBps': []}}}}
        infos = {'broker-4': {'Id': identifier, 'State': {'Running': False}}}
        with patch.object(lab, 'containers', return_value=infos), patch.object(lab, 'read_state', return_value=state), \
                patch.object(lab, 'execute') as execute, patch.object(lab, 'engine_update') as update:
            lab.cleanup('reset-resources')
            execute.assert_not_called()
            self.assertEqual(update.call_args.args[1]['BlkioDeviceReadBps'],
                             [{'Path': '/dev/sdf', 'Rate': 2 ** 64 - 1}])

    def test_normal_resolves_own_stopped_broker_from_journal_without_entering_dead_namespace(self):
        data, digest = lab.profile('normal')
        data['brokers'] = ['broker-2', 'broker-3']
        old = {'containerId': '2' * 64, 'device': '8:80', 'devicePath': '/dev/sdf',
               'interfaces': ['eth0'], 'ioMaxWritable': False, 'privateCgroup': True}
        infos = {'broker-2': {'Id': '2' * 64, 'State': {'Running': False}},
                 'broker-3': {'Id': '3' * 64, 'State': {'Running': True}, 'HostConfig': {'CgroupnsMode': 'private'}}}
        def execute(container, *args, **kwargs):
            self.assertEqual(container, '3' * 64)
            if args[0] == 'python3': return reply('{"device":"8:80","bootId":"boot"}')
            if args[0] == 'ip': return reply('[{"ifname":"eth0"}]')
            if args[0] == 'cat': return reply('DEVNAME=sdf\n')
            return reply(code=1)
        with patch.object(lab, 'read_state', return_value={'brokers': {'broker-2': old}}), \
                patch.object(lab, 'docker', return_value=reply('daemon')), patch.object(lab, 'execute', execute):
            details = lab.metadata(data, digest, infos)
            self.assertTrue(details['brokers']['broker-2']['deferred'])
            self.assertEqual(details['hostIdentity']['bootId'], 'boot')

    def test_journal_is_cleared_only_after_restored_resources_and_no_reassignments_are_verified(self):
        info = {'Id': '4' * 64, 'State': {'Running': True, 'Health': {'Status': 'healthy'}},
                'HostConfig': {'NanoCpus': 1000000000}}
        old = {'containerId': '4' * 64, 'device': '8:80', 'resources': {'NanoCpus': 1000000000}, 'ioMax': ''}
        with patch.object(lab, 'containers', return_value={'broker-4': info}), \
                patch.object(lab, 'read_state', return_value={'brokers': {'broker-4': old}}), \
                patch.object(lab, 'qdiscs', return_value=[]), patch.object(lab, 'execute') as execute, \
                patch.object(lab, 'write_state') as write:
            execute.side_effect = [reply('No partition reassignments found.'), reply()]
            lab.cleanup('reassignments')
            write.assert_called_once_with({'schemaVersion': 1, 'brokers': {}})
        with patch.object(lab, 'containers', return_value={'broker-4': info}), \
                patch.object(lab, 'read_state', return_value={'brokers': {'broker-4': old}}), \
                patch.object(lab, 'qdiscs', return_value=[{'handle': lab.ROOT_HANDLE}]), \
                patch.object(lab, 'execute', return_value=reply('No partition reassignments found.')), \
                patch.object(lab, 'write_state') as write:
            with self.assertRaises(RuntimeError):
                lab.cleanup('reassignments')
            write.assert_not_called()

    def test_cleanup_health_recovers_an_own_stop_that_finishes_after_start_phase(self):
        identifier = '4' * 64
        stopped = {'Id': identifier, 'State': {'Running': False}}
        healthy = {'Id': identifier, 'State': {'Running': True, 'Health': {'Status': 'healthy'}},
                   'HostConfig': {'NanoCpus': 1000000000}}
        old = {'containerId': identifier, 'device': '8:80', 'resources': {'NanoCpus': 1000000000}, 'ioMax': ''}
        state = {'brokers': {'broker-4': old}, 'cleanupRestartRequested': True}
        with patch.object(lab, 'containers', side_effect=[{'broker-4': stopped}, {'broker-4': stopped}, {'broker-4': healthy}]), \
                patch.object(lab, 'read_state', return_value=state), patch.object(lab, 'qdiscs', return_value=[]), \
                patch.object(lab, 'execute', return_value=reply()), patch.object(lab, 'docker') as docker, \
                patch.object(lab.time, 'sleep'):
            lab.cleanup('health')
            docker.assert_called_once_with('start', identifier)

    def test_writable_own_cgroup_must_confirm_actual_io_values(self):
        target = {'containerId': 'a' * 64, 'device': '8:80', 'devicePath': '/dev/sdf',
                  'privateCgroup': True, 'ioMaxWritable': True}
        with patch.object(lab, 'execute', side_effect=[reply(), reply(), reply('8:80 rbps=4194304 wbps=2097152\n')]) as execute:
            lab.set_disk(target, {'readMiBps': 4, 'writeMiBps': 2})
            self.assertIn('8:80 rbps=4194304 wbps=2097152', execute.call_args_list[1].args)
        with patch.object(lab, 'execute', side_effect=[reply(), reply(), reply()]):
            with self.assertRaisesRegex(lab.Unsupported, 'does not confirm'):
                lab.set_disk(target, {'readMiBps': 4, 'writeMiBps': 2})

    def test_calibration_admission_invalidates_changed_profiles_or_container_identity(self):
        data, digest = lab.profile('network-constrained')
        details = {'profile': data, 'profileSha256': digest, 'hostIdentity': {'bootId': 'boot'},
                   'brokers': {'broker-4': {'containerId': 'a' * 64, 'device': '8:80'}}}
        with tempfile.TemporaryDirectory() as temporary, patch.object(lab, 'ADMISSION_ROOT', Path(temporary)):
            with self.assertRaisesRegex(lab.Unsupported, 'missing'):
                lab.admission(details)
            path = Path(temporary) / data['name'] / 'admission.json'
            path.parent.mkdir()
            proof = {'schemaVersion': 1, 'profile': data['name'], **{key: details[key] for key in
                     ('profileSha256', 'hostIdentity', 'brokers')},
                     'success': True,
                     'network': {'success': True, 'matchedTarget': True, 'runtimeSeconds': 60, 'checks': [
                         {'broker': 'broker-4', 'direction': direction, 'targetMbit': 100, 'passed': True, 'runtimeSeconds': 60}
                         for direction in ('ingress', 'egress')]}}
            path.write_text(json.dumps(proof))
            lab.admission(details)
            proof['profileSha256'] = 'changed'
            path.write_text(json.dumps(proof))
            with self.assertRaisesRegex(lab.Unsupported, 'hash'):
                lab.admission(details)

    def test_success_flags_without_measured_target_coverage_do_not_admit_a_profile(self):
        data, digest = lab.profile('network-constrained')
        details = {'profile': data, 'profileSha256': digest, 'hostIdentity': {'bootId': 'boot'},
                   'brokers': {'broker-4': {'containerId': 'a' * 64, 'device': '8:80'}}}
        with tempfile.TemporaryDirectory() as temporary, patch.object(lab, 'ADMISSION_ROOT', Path(temporary)):
            path = Path(temporary) / data['name'] / 'admission.json'
            path.parent.mkdir()
            path.write_text(json.dumps({'schemaVersion': 1, 'profile': data['name'], 'success': True,
                **{key: details[key] for key in ('profileSha256', 'hostIdentity', 'brokers')},
                'network': {'success': True, 'matchedTarget': True, 'runtimeSeconds': 60, 'checks': []}}))
            with self.assertRaisesRegex(lab.Unsupported, 'coverage'):
                lab.admission(details)


if __name__ == '__main__':
    unittest.main()
