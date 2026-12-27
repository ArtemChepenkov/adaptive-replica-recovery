"""Real POSIX pipes/HTTP with an explicitly fake Kafka Admin JSONL helper."""
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

SOURCE = Path(__file__).with_name('fast_recovery_observer.py')
spec = importlib.util.spec_from_file_location('observer_lifecycle_subject', SOURCE)
observer = importlib.util.module_from_spec(spec)
spec.loader.exec_module(observer)

FAKE_HELPER = '''#!/usr/bin/env python3
import json, os, sys, time
from pathlib import Path
base = Path(__file__).parent
(base/'worker.pid').write_text(str(os.getpid()))
mode = (base/'mode').read_text()
print(json.dumps({'schemaVersion':1,'ready':mode!='bad-ready'}),flush=True)
for line in sys.stdin:
    q = json.loads(line)
    with (base/'requests.jsonl').open('a') as log:
        log.write(json.dumps(q)+'\\n')
    if mode=='malformed':
        print('{bad json',flush=True)
        continue
    if mode=='timeout':
        time.sleep(2.3)
    if mode=='inflight' and q['replicas']:
        (base/'inflight').touch()
        time.sleep(.5)
    configs = {str(b):{'leaderRate':1048576,'followerRate':1048576,
        'leaderSource':'DYNAMIC_BROKER_CONFIG','followerSource':'DYNAMIC_BROKER_CONFIG'} for b in q['brokerIds']}
    if mode=='five-brokers':
        configs.pop('6',None)
    replicas = [dict(r,sizeBytes=100 if r['brokerId']==1 else 0,present=r['brokerId']==1) for r in q['replicas']]
    print(json.dumps({'schemaVersion':1,'requestId':q['requestId'],'complete':mode!='incomplete',
        'brokerConfigs':configs if mode!='incomplete' else {},'replicas':replicas,'errors':[]}),flush=True)
'''


def control():
    target = {'rateBytesPerSecond': 1048576, 'concurrency': 2}
    return {'coordinatedControl': {'schemaVersion': 2, 'executionId': 'owned',
        'applied': target, 'activeMovements': 1,
        'lastAction': {'executionId': 'owned', 'status': 'CONFIRMED', 'actionGeneration': 1,
            'target': target, 'brokerStatuses': {str(i): 'CONFIRMED' for i in range(1, 7)}}},
        'coordinatedTaskEvents': {'schemaVersion': 1, 'executionId': 'owned', 'clockId': 'owned:cc',
            'monotonicOriginNanos': 0, 'firstRetainedSequence': 0, 'droppedEvents': 0, 'truncated': False,
            'currentManagerC': 2, 'currentConfirmedAdmissionC': 2, 'nextSequence': 1,
            'events': [{'sequence': 0, 'taskId': 0, 'kind': 'ADMITTED', 'activeBefore': 0,
                'activeAfter': 1, 'topic': 'data', 'partition': 0, 'sourceBroker': 1, 'targetBrokers': [2]}]}}


@unittest.skipUnless(os.name == 'posix', 'Real pipe lifecycle runs under Linux/WSL')
class FastObserverLifecycleTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix='task15-observer-fake-')
        self.addCleanup(self.temporary.cleanup)
        self.base = Path(self.temporary.name)
        self.helper = self.base/'fake-java'
        self.helper.write_text(FAKE_HELPER)
        self.helper.chmod(0o700)
        self.errors = (self.base/'stderr.log').open('wb')
        self.addCleanup(self.errors.close)

    def worker(self, mode):
        (self.base/'mode').write_text(mode)
        worker = observer.AdminWorker([str(self.helper)], self.errors)
        self.addCleanup(lambda: self.reap(worker.process))
        return worker

    @staticmethod
    def reap(process):
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=2)

    def wait_file(self, name, timeout=5):
        deadline = time.monotonic()+timeout
        while time.monotonic() < deadline:
            if (self.base/name).exists():
                return
            time.sleep(.01)
        self.fail('Missing lifecycle witness: '+name)

    def assert_helper_gone(self):
        pid = int((self.base/'worker.pid').read_text())
        with self.assertRaises(ProcessLookupError):
            os.kill(pid, 0)

    def test_normal_eof_closes_and_reaps_helper(self):
        worker = self.worker('normal')
        self.assertTrue(worker.query(1, [1, 2, 3, 4, 5, 6], [])['complete'])
        started = time.monotonic()
        self.assertEqual(worker.close(), 0)
        self.assertLess(time.monotonic()-started, 2)
        self.assertTrue(worker.process.stdin.closed)
        self.assertTrue(worker.process.stdout.closed)
        self.assert_helper_gone()

    def test_bad_ready_initialization_never_leaks_helper(self):
        (self.base/'mode').write_text('bad-ready')
        with self.assertRaises(ValueError):
            observer.AdminWorker([str(self.helper)], self.errors)
        self.assert_helper_gone()

    def test_timeout_and_malformed_response_cannot_be_reused(self):
        for mode in ('timeout', 'malformed'):
            with self.subTest(mode=mode):
                (self.base/'requests.jsonl').unlink(missing_ok=True)
                worker = self.worker(mode)
                with self.assertRaises(observer.WorkerProtocolError):
                    worker.query(1, [1], [])
                with self.assertRaises(observer.WorkerProtocolError):
                    worker.query(2, [1], [])
                worker.close()
                self.assertIsNotNone(worker.process.poll(), 'Poisoned helper must be reaped after close')
                self.assertEqual(len((self.base/'requests.jsonl').read_text().splitlines()), 1)

    def cli(self, mode, statuses=None, max_output_mib=None):
        (self.base/'mode').write_text(mode)
        replies = iter(statuses or [])
        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                reply = next(replies, control())
                delay = 0
                if isinstance(reply, tuple): delay, reply = reply
                self.send_response(200)
                self.send_header('Content-Type', 'application/json')
                self.end_headers()
                time.sleep(delay)
                try: self.wfile.write(json.dumps(reply).encode())
                except BrokenPipeError: pass  # expected when the timed-out client closes its socket
            def log_message(self, *_):
                pass
        server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(lambda: (server.shutdown(), server.server_close(), thread.join(timeout=2)))
        output = self.base/'output'
        output.mkdir()
        command = [sys.executable, str(SOURCE), '--cc-url',
            f'http://127.0.0.1:{server.server_port}/recovery_control', '--bootstrap', 'FAKE_KAFKA',
            '--java', str(self.helper), '--classpath', 'FAKE_CLASSPATH', '--output', str(output),
            '--origin', str(time.monotonic_ns()), '--clock-id', 'owned:collector']
        if max_output_mib is not None:
            command.extend(['--max-output-mib', str(max_output_mib)])
        process = subprocess.Popen(command,
            stdout=self.errors, stderr=self.errors)
        self.addCleanup(lambda: self.reap(process))
        return process, output

    def test_default_output_budget_stays_32_mib_and_still_closes_helper(self):
        document = control()
        document['paddingForOutputBudgetTest'] = 'x' * 700000
        with patch(__name__ + '.control', return_value=document):
            process, output = self.cli('normal')
            self.assertNotEqual(process.wait(timeout=25), 0)
        summary = json.loads((output/'observer-summary.json').read_text())
        self.assertEqual(summary['maxOutputBytes'], 32*1024*1024)
        self.assertIn('output bound exceeded', summary['failure'])
        self.assertFalse(summary['passed'])
        self.assertTrue(summary['helperClosed'])
        self.assertLessEqual((output/observer.RAW_FILE).stat().st_size, 32*1024*1024)
        self.assertGreater((output/observer.RAW_FILE).stat().st_size, 30*1024*1024)
        self.assert_helper_gone()

    def test_declared_128_mib_budget_can_cross_32_mib_then_stop_cleanly(self):
        document = control()
        document['paddingForOutputBudgetTest'] = 'x' * 700000
        with patch(__name__ + '.control', return_value=document):
            process, output = self.cli('normal', max_output_mib=128)
            deadline = time.monotonic()+25
            while time.monotonic() < deadline:
                self.assertIsNone(process.poll(), 'Declared budget must allow more than 32 MiB')
                path = output/observer.RAW_FILE
                if path.exists() and path.stat().st_size > 32*1024*1024:
                    break
                time.sleep(.02)
            else:
                self.fail('No observation output beyond the legacy budget')
            (output/'observer.stop').touch()
            self.assertEqual(process.wait(timeout=6), 0)
        summary = json.loads((output/'observer-summary.json').read_text())
        self.assertEqual(summary['maxOutputBytes'], 128*1024*1024)
        self.assertTrue(summary['passed'])
        self.assertTrue(summary['helperClosed'])
        self.assertLessEqual((output/observer.RAW_FILE).stat().st_size, 128*1024*1024)
        self.assertEqual(summary['targetPeriodNanos'], 250000000)
        self.assert_helper_gone()

    def test_helper_ready_is_insufficient_without_complete_six_broker_warmup(self):
        process, output = self.cli('incomplete')
        self.assertNotEqual(process.wait(timeout=8), 0)
        self.assertFalse((output/'observer-ready.json').exists())
        summary = json.loads((output/'observer-summary.json').read_text())
        self.assertFalse(summary['passed'])
        self.assertIn('warmup', summary['failure'].lower())
        requests = [json.loads(line) for line in (self.base/'requests.jsonl').read_text().splitlines()]
        self.assertEqual(len(requests), 3)
        self.assertTrue(all(q['brokerIds'] == [1, 2, 3, 4, 5, 6] for q in requests))
        self.assert_helper_gone()

    def test_stop_during_inflight_read_publishes_no_late_sample(self):
        process, output = self.cli('inflight')
        self.wait_file('inflight')
        ready = json.loads((output/'observer-ready.json').read_text())
        self.assertTrue(ready['warmupResponses'][-1]['complete'])
        (output/'observer.stop').touch()
        self.assertEqual(process.wait(timeout=6), 0)
        self.assertEqual((output/observer.RAW_FILE).read_text(), '')
        summary = json.loads((output/'observer-summary.json').read_text())
        self.assertTrue(summary['passed'])
        self.assertTrue(summary['helperClosed'])
        self.assertEqual(summary['samples'], 0)
        self.assertEqual(summary['validSamples'], 0)
        self.assert_helper_gone()

    def test_complete_reply_from_only_five_brokers_cannot_admit_observer(self):
        process, output = self.cli('five-brokers')
        self.assertNotEqual(process.wait(timeout=8), 0)
        self.assertFalse((output/'observer-ready.json').exists())
        self.assertIn('warmup', json.loads((output/'observer-summary.json').read_text())['failure'].lower())
        self.assert_helper_gone()

    def test_unpublished_control_action_and_ledger_become_valid_without_observer_restart(self):
        no_action, no_ledger = control(), control()
        no_action['coordinatedControl']['lastAction'] = None
        no_ledger['coordinatedTaskEvents'] = None
        process, output = self.cli('normal', [{'coordinatedControl': None}, no_action, no_ledger])
        deadline = time.monotonic()+8
        while time.monotonic() < deadline:
            self.assertIsNone(process.poll(), 'Observer crashed while control was not published')
            path = output/observer.RAW_FILE
            rows = [json.loads(line) for line in path.read_text().split('\n')[:-1]] if path.exists() else []
            if len(rows) >= 4 and 'unavailable' not in rows[-1]:
                break
            time.sleep(.02)
        else:
            self.fail('No valid measurement after unpublished control/action/ledger')
        ready = json.loads((output/'observer-ready.json').read_text())
        self.assertTrue(ready['warmupResponses'][-1]['complete'])
        self.assertEqual(len(ready['warmupResponses'][-1]['brokerConfigs']), 6)
        self.assertTrue(all('unavailable' in row for row in rows[:3]))
        self.assertTrue(rows[-1]['kafka']['complete'])
        self.assertIsNone(observer.validated_sample(rows[-1], 'owned:collector').get('unavailable'))
        (output/'observer.stop').touch()
        self.assertEqual(process.wait(timeout=6), 0)
        summary = json.loads((output/'observer-summary.json').read_text())
        self.assertTrue(summary['passed'])
        self.assertTrue(summary['helperClosed'])
        self.assertGreaterEqual(summary['validSamples'], 1)
        self.assertGreaterEqual(summary['sampleErrors'], 3)
        self.assert_helper_gone()

    def test_timed_out_cc_http_read_does_not_poison_the_untouched_admin_protocol(self):
        process, output = self.cli('normal', [(1.2, control())])
        deadline = time.monotonic()+8
        while time.monotonic() < deadline:
            self.assertIsNone(process.poll(), 'A transient CC read killed the observer')
            path = output/observer.RAW_FILE
            rows = [json.loads(line) for line in path.read_text().split('\n')[:-1]] if path.exists() else []
            if len(rows) >= 2 and 'unavailable' not in rows[-1]: break
            time.sleep(.02)
        else: self.fail('No fresh observation after the CC timeout')
        self.assertIn('unavailable', rows[0])
        observer.validated_sample(rows[-1], 'owned:collector')
        (output/'observer.stop').touch()
        self.assertEqual(process.wait(timeout=6), 0)
        summary = json.loads((output/'observer-summary.json').read_text())
        self.assertTrue(summary['passed'])
        self.assertGreaterEqual(summary['validSamples'], 1)
        self.assert_helper_gone()


if __name__ == '__main__':
    unittest.main()
