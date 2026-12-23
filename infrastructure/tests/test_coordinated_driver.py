"""Offline collector/driver checks; no Docker, Kafka or network calls."""
import importlib.util
import json
from pathlib import Path
import pytest
import subprocess
import sys
import os
import io
import hashlib

MODULE = Path(__file__).with_name("coordinated-collect.py")


@pytest.fixture
def collector():
    spec = importlib.util.spec_from_file_location("coordinated_collect", MODULE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_offline_plan_requires_fresh_owned_output_and_known_case(collector, tmp_path):
    root = tmp_path / "project"
    root.mkdir()
    output = root / "results" / "new"
    plan = collector.plan("all", output, root)
    assert plan["cases"] == list(collector.CASES)
    assert plan["serial"] is True and not output.exists()
    with pytest.raises(ValueError):
        collector.plan("wrong", output, root)
    with pytest.raises(ValueError):
        collector.plan("stale", tmp_path / "elsewhere", root)
    output.mkdir(parents=True)
    with pytest.raises(ValueError):
        collector.plan("stale", output, root)


def test_confirmation_alone_creates_no_readback_or_effect(collector, tmp_path):
    row = {"observerElapsedNanos": 10, "body": {"coordinatedControl": {
        "executionId": "e", "lastAction": {"executionId": "e", "actionGeneration": 1,
        "status": "CONFIRMED", "coordinate": "RATE", "confirmedElapsedNanos": 4},
        "applied": {"rateBytesPerSecond": 2, "concurrency": 1}}}}
    (tmp_path / "control-samples.jsonl").write_text(json.dumps(row) + "\n")
    evidence = collector.collect("rate-up-down", tmp_path)
    assert len(evidence["actions"]) == 1
    assert evidence["readbacks"] == [] and evidence["effects"] == []
    assert evidence["cleanup"]["foreignChangesPreserved"] is False


ARCHIVED_V2_REQUEST = '{"source":"cruise-control","severity":"INFO","timestamp":"2026-12-02T05:21:39.099896095Z","message":"RECOVERY_REQUEST_ACCEPTED 8bfe1ad8-d28b-4412-a221-33fef4ecd603"}'
ARCHIVED_EXPERIMENT = 'a74a043c-aae9-4404-82c0-a0ee1ecbe51a'
ARCHIVED_EXECUTION = '8bfe1ad8-d28b-4412-a221-33fef4ecd603'


def owned_execution_artifacts(directory, experiment=ARCHIVED_EXPERIMENT, execution=ARCHIVED_EXECUTION, schema=2):
    marker = 'RECOVERY_REQUEST_ACCEPTED' if schema == 2 else 'RECOVERY_TASK'
    (directory/'accepted.json').write_text(json.dumps({'id': experiment, 'state': 'CREATED'}))
    # ExperimentRecord's envelope stays schema1; its spec selects the V2 protocol.
    (directory/'experiment.json').write_text(json.dumps({'id': experiment, 'schemaVersion': 1,
        'spec': {'schemaVersion': schema}}))
    (directory/'events.log').write_text(json.dumps({'source': 'cruise-control', 'severity': 'INFO',
        'message': marker+' '+execution})+'\n')


def test_archived_v2_request_marker_binds_own_execution_without_discarding_its_actions(collector, tmp_path):
    owned_execution_artifacts(tmp_path)
    (tmp_path/'events.log').write_text(ARCHIVED_V2_REQUEST+'\n')
    (tmp_path/'execution-context.json').write_text(json.dumps({'environment': 'REAL_KAFKA', 'composeProject': 'owned-lab'}))
    action = {'executionId': ARCHIVED_EXECUTION, 'actionGeneration': 1, 'coordinate': 'RATE', 'status': 'CONFIRMED'}
    (tmp_path/'control-samples.jsonl').write_text(json.dumps({'body': {'coordinatedControl': {
        'executionId': ARCHIVED_EXECUTION, 'lastAction': action}}})+'\n')
    evidence = collector.collect('rate-up-down', tmp_path)
    assert evidence['executionId'] == ARCHIVED_EXECUTION
    assert evidence['experimentId'] == ARCHIVED_EXPERIMENT
    assert evidence['actions'] == [action]
    assert evidence['executionIdentity']['markers'] == ['RECOVERY_REQUEST_ACCEPTED']


@pytest.mark.parametrize('bad', ['foreign-accepted', 'foreign-event-scope', 'foreign-task', 'conflicting-markers',
    'duplicate-mismatched', 'malformed-marker', 'embedded-marker', 'wrong-source', 'wrong-severity', 'non-json',
    'missing-events', 'missing-spec-schema', 'foreign-action'])
def test_owned_v2_execution_identity_rejects_cross_scope_or_malformed_artifacts(collector, tmp_path, bad):
    owned_execution_artifacts(tmp_path)
    (tmp_path/'execution-context.json').write_text(json.dumps({'environment': 'REAL_KAFKA', 'composeProject': 'owned-lab'}))
    record = json.loads((tmp_path/'events.log').read_text())
    if bad == 'foreign-accepted': (tmp_path/'accepted.json').write_text('{"id":"foreign"}')
    if bad == 'foreign-event-scope': record['experimentId'] = 'foreign'
    if bad == 'foreign-task': record['executionId'] = 'foreign'
    if bad == 'malformed-marker': record['message'] += ' trailing-data'
    if bad == 'embedded-marker': record['message'] = 'log text '+record['message']
    if bad == 'wrong-source': record['source'] = 'foreign'
    if bad == 'wrong-severity': record['severity'] = 'ERROR'
    if bad == 'missing-spec-schema': (tmp_path/'experiment.json').write_text(json.dumps({'id': ARCHIVED_EXPERIMENT, 'schemaVersion': 1, 'spec': {}}))
    (tmp_path/'events.log').write_text(json.dumps(record)+'\n')
    if bad in ('foreign-task', 'foreign-action'):
        action = {'executionId': 'foreign' if bad == 'foreign-action' else ARCHIVED_EXECUTION,
                  'actionGeneration': 1, 'coordinate': 'RATE', 'status': 'CONFIRMED'}
        (tmp_path/'control-samples.jsonl').write_text(json.dumps({'body': {'coordinatedControl': {
            'executionId': ARCHIVED_EXECUTION, 'lastAction': action}}})+'\n')
    if bad in ('conflicting-markers', 'duplicate-mismatched'):
        duplicate = dict(record, message=('RECOVERY_TASK foreign' if bad == 'conflicting-markers' else record['message']), experimentId='foreign')
        with (tmp_path/'events.log').open('a') as file: file.write(json.dumps(duplicate)+'\n')
    if bad == 'non-json': (tmp_path/'events.log').write_text('RECOVERY_REQUEST_ACCEPTED '+ARCHIVED_EXECUTION)
    if bad == 'missing-events': (tmp_path/'events.log').unlink()
    with pytest.raises(ValueError): collector.collect('rate-up-down', tmp_path)


def test_v2_same_execution_in_both_supported_markers_and_exact_replay_is_one_scope(collector, tmp_path):
    owned_execution_artifacts(tmp_path)
    (tmp_path/'execution-context.json').write_text(json.dumps({'environment': 'REAL_KAFKA', 'composeProject': 'owned-lab'}))
    request = json.loads(ARCHIVED_V2_REQUEST)
    request['experimentId'] = ARCHIVED_EXPERIMENT
    legacy = dict(request, message='RECOVERY_TASK '+ARCHIVED_EXECUTION)
    (tmp_path/'events.log').write_text('\n'.join(json.dumps(row) for row in (request, request, legacy)))
    evidence = collector.collect('rate-up-down', tmp_path)
    assert evidence['executionId'] == ARCHIVED_EXECUTION
    assert evidence['executionIdentity']['markers'] == ['RECOVERY_REQUEST_ACCEPTED', 'RECOVERY_TASK']


def controller_cleanup_artifacts(directory, execution=ARCHIVED_EXECUTION):
    if not (directory/'cleanup.json').exists():
        (directory/'cleanup.json').write_text(json.dumps({'attempts': [{'verified': True}, {'verified': True}], 'foreignChangesPreserved': True}))
    (directory/'cleanup-resets-observer-end.txt').write_text('100')
    (directory/'cleanup-observer-end.txt').write_text('120')
    (directory/'control-after-cleanup-sample.json').write_text(json.dumps({'observerElapsedNanos': 110,
        'body': {'coordinatedControl': {'executionId': execution, 'phase': 'STOPPED'}}}))


@pytest.mark.parametrize('bad', [None, 'missing', 'foreign', 'error', 'stopping', 'before-resets', 'after-cleanup', 'missing-reset-time',
    'one-reset', 'reset-failed', 'foreign-configs'])
def test_collector_requires_fresh_owned_stopped_controller_not_only_successful_lab_reset(collector, tmp_path, bad):
    owned_execution_artifacts(tmp_path)
    (tmp_path/'execution-context.json').write_text(json.dumps({'environment': 'REAL_KAFKA', 'composeProject': 'owned-lab'}))
    (tmp_path/'cleanup.json').write_text(json.dumps({'attempts': [{'verified': True}, {'verified': True}], 'foreignChangesPreserved': True}))
    controller_cleanup_artifacts(tmp_path)
    path = tmp_path/'control-after-cleanup-sample.json'
    value = json.loads(path.read_text())
    if bad == 'foreign': value['body']['coordinatedControl']['executionId'] = 'old-execution'
    if bad == 'error': value['body']['coordinatedControl']['phase'] = 'CONTROL_ERROR'
    if bad == 'stopping': value['body']['coordinatedControl']['phase'] = 'STOPPING'
    if bad == 'before-resets': value['observerElapsedNanos'] = 99
    if bad == 'after-cleanup': value['observerElapsedNanos'] = 121
    path.write_text(json.dumps(value))
    if bad == 'missing': path.unlink()
    if bad == 'missing-reset-time': (tmp_path/'cleanup-resets-observer-end.txt').unlink()
    cleanup = json.loads((tmp_path/'cleanup.json').read_text())
    if bad == 'one-reset': cleanup['attempts'].pop()
    if bad == 'reset-failed': cleanup['attempts'][-1]['verified'] = False
    if bad == 'foreign-configs': cleanup['foreignChangesPreserved'] = False
    (tmp_path/'cleanup.json').write_text(json.dumps(cleanup))
    result = collector.collect('rate-up-down', tmp_path)
    assert result['controllerCleanup']['verified'] is (bad is None)


def test_effect_requires_three_same_group_measured_samples_on_each_side(collector, tmp_path):
    samples = []
    for sequence, sampled in enumerate([1, 2, 3, 5, 6, 7, 8]):
        action = None if sampled < 5 else {"executionId": "e", "actionGeneration": 1,
            "coordinate": "RATE", "status": "CONFIRMED", "confirmedElapsedNanos": 4,
            "before": {"rateBytesPerSecond": 1, "concurrency": 1}, "target": {"rateBytesPerSecond": 2, "concurrency": 1}}
        samples.append({"observerElapsedNanos": sequence, "body": {"coordinatedControl": {
            "executionId": "e", "lastAction": action,
            "applied": {"rateBytesPerSecond": 1 if sampled < 4 else 2, "concurrency": 1},
            "progress": {"measured": True, "sampledElapsedNanos": sampled,
                         "netBytesPerSecond": 10 if sampled < 4 else 20, "taskGroupId": "group"}}}})
    target = tmp_path / "control-samples.jsonl"
    target.write_text("\n".join(json.dumps(row) for row in samples))
    evidence = collector.collect("rate-up-down", tmp_path)
    assert len(evidence["effects"]) == 1
    assert evidence["effects"][0]["clockDomain"] == "CC"
    # First post-confirm sample is fenced because its interval may straddle the action.
    samples[-1]["body"]["coordinatedControl"]["progress"]["taskGroupId"] = "other"
    target.write_text("\n".join(json.dumps(row) for row in samples))
    assert collector.collect("rate-up-down", tmp_path)["effects"] == []


def test_duplicate_samples_and_unknown_ledger_never_prove_draining(collector, tmp_path):
    point = {"observerElapsedNanos": 1, "body": {"coordinatedControl": {
        "executionId": "e", "activeMovements": 3, "applied": {"concurrency": 1}}}}
    (tmp_path / "control-samples.jsonl").write_text((json.dumps(point) + "\n") * 2)
    evidence = collector.collect("draining", tmp_path)
    assert evidence["admissionSamples"] == []
    assert evidence["starts"] == []
    assert "TASK_LEDGER_UNAVAILABLE" in evidence["qualityFlags"]


@pytest.mark.parametrize('bad', [None, 'straddling', 'duplicate', 'foreign-execution', 'wrong-generation', 'unmeasured', 'nonfinite', 'pending-write', 'wrong-limits', 'clock-regression'])
def test_concurrency_progress_uses_measured_intervals_after_confirmation(collector, tmp_path, bad):
    action = {'executionId': 'e', 'actionGeneration': 1, 'coordinate': 'CONCURRENCY', 'status': 'CONFIRMED',
              'confirmedElapsedNanos': 4, 'before': {'rateBytesPerSecond': 2, 'concurrency': 1},
              'target': {'rateBytesPerSecond': 2, 'concurrency': 2}}
    points = []
    for sampled in (3, 5, 6):
        points.append({'executionId': 'e', 'lastAction': action.copy(), 'applied': action['target'].copy(),
                       'progress': {'measured': True, 'sampledElapsedNanos': sampled,
                                    'netBytesPerSecond': 10, 'taskGroupId': 'group'}})
    if bad == 'straddling': points = points[:2]
    if bad == 'duplicate': points[-1]['progress']['sampledElapsedNanos'] = 5
    if bad == 'foreign-execution': points[-1]['executionId'] = 'old'
    if bad == 'wrong-generation': points[-1]['lastAction']['actionGeneration'] = 2
    if bad == 'unmeasured': points[-1]['progress']['measured'] = False
    if bad == 'nonfinite': points[-1]['progress']['netBytesPerSecond'] = float('nan')
    if bad == 'pending-write': points[-1]['lastAction']['status'] = 'APPLYING'
    if bad == 'wrong-limits': points[-1]['applied']['concurrency'] = 3
    if bad == 'clock-regression': points[-1]['progress']['sampledElapsedNanos'] = 2
    rows = [{'body': {'coordinatedControl': point}} for point in points]
    (tmp_path/'control-samples.jsonl').write_text('\n'.join(json.dumps(row) for row in rows))
    progress = collector.collect('concurrency-up-down', tmp_path).get('concurrencyProgress', [])
    if bad is None:
        assert len(progress) == 1
        assert progress[0]['executionId'] == 'e' and progress[0]['actionGeneration'] == 1
        assert progress[0]['intervalStartElapsedNanos'] == 5 and progress[0]['observedElapsedNanos'] == 6
        assert progress[0]['netBytesPerSecond'] == 10 and progress[0]['clockDomain'] == 'CC'
    else:
        assert progress == []


def legacy_artifacts(directory):
    for method, experiment, execution, adaptive in [('FIXED', 'fixed-run', 'fixed-task', False),
                                                   ('LEGACY_AIMD', 'aimd-run', 'aimd-task', True)]:
        part = directory/method
        part.mkdir()
        spec = {'schemaVersion': 1, 'recovery': {'adaptiveThrottleEnabled': adaptive}}
        data = {'input.json': spec, 'accepted.json': {'id': experiment},
                'experiment.json': {'id': experiment, 'schemaVersion': 1, 'state': 'COMPLETED', 'spec': spec},
                'legacy-result.json': {'case': 'legacy-'+method, 'experimentId': experiment,
                                       'schemaVersion': 1, 'finalState': 'COMPLETED'},
                'cleanup.json': {'attempts': [{'verified': True}, {'verified': True}], 'foreignChangesPreserved': True}}
        for name, value in data.items(): (part/name).write_text(json.dumps(value))
        (part/'events.log').write_text(json.dumps({'message': 'RECOVERY_TASK '+execution})+'\n')
        (part/'control-samples.jsonl').write_text(json.dumps({'body': {'coordinatedControl': None}})+'\n')
        (part/'legacy-check-exit-code.txt').write_text('0\n')


def test_legacy_collects_distinct_experiment_and_execution_ids_from_each_own_run(collector, tmp_path):
    legacy_artifacts(tmp_path)
    evidence = collector.collect('legacy', tmp_path)
    assert evidence['experimentIds'] == {'FIXED': 'fixed-run', 'LEGACY_AIMD': 'aimd-run'}
    assert evidence['executionIds'] == {'FIXED': 'fixed-task', 'LEGACY_AIMD': 'aimd-task'}
    assert all(row['identityVerified'] for row in evidence['legacyResults'])
    assert evidence['v2OwnerAcquired'] is False
    paths = {row['path'] for row in evidence['rawSources']}
    assert {'FIXED/events.log', 'LEGACY_AIMD/events.log', 'FIXED/experiment.json', 'LEGACY_AIMD/experiment.json'} <= paths
    checker = MODULE.with_name('coordinated-check.py')
    (tmp_path/'evidence.json').write_text(json.dumps(evidence))
    command = [sys.executable, str(checker), '--case', 'legacy', '--evidence', str(tmp_path)]
    result = subprocess.run(command, capture_output=True, text=True)
    assert result.returncode == 0, result.stdout + result.stderr
    evidence['executionIds']['FIXED'] = 'aimd-task'
    (tmp_path/'evidence.json').write_text(json.dumps(evidence))
    assert subprocess.run(command, capture_output=True).returncode != 0


@pytest.mark.parametrize('bad', ['swapped-task-map-and-rows', 'swapped-experiment-map-and-rows', 'missing-map', 'changed-events'])
def test_legacy_checker_rebinds_ids_to_hashed_method_artifacts(collector, tmp_path, bad):
    legacy_artifacts(tmp_path)
    evidence = collector.collect('legacy', tmp_path)
    if bad.startswith('swapped'):
        mapping, key = ('executionIds', 'executionId') if bad.startswith('swapped-task') else ('experimentIds', 'experimentId')
        original = evidence[mapping].copy()
        for row in evidence['legacyResults']:
            other = 'LEGACY_AIMD' if row['method'] == 'FIXED' else 'FIXED'
            row[key] = evidence[mapping][row['method']] = original[other]
    if bad == 'missing-map': evidence.pop('executionIds')
    if bad == 'changed-events':
        events = tmp_path/'FIXED/events.log'
        events.write_text(json.dumps({'message': 'RECOVERY_TASK foreign-task'})+'\n')
        # Even a new raw hash does not authorize relabelling the same result.
        for raw in evidence['rawSources']:
            if raw['path'] == 'FIXED/events.log': raw['sha256'] = hashlib.sha256(events.read_bytes()).hexdigest()
    (tmp_path/'evidence.json').write_text(json.dumps(evidence))
    result = subprocess.run([sys.executable, str(MODULE.with_name('coordinated-check.py')),
                             '--case', 'legacy', '--evidence', str(tmp_path)], capture_output=True, text=True)
    assert result.returncode == 2, result.stdout + result.stderr


def test_legacy_v2_owner_and_failed_cleanup_are_failures(collector, tmp_path):
    legacy_artifacts(tmp_path)
    (tmp_path/'FIXED/control-samples.jsonl').write_text(json.dumps(
        {'body': {'coordinatedControl': {'executionId': 'fixed-task'}}})+'\n')
    evidence = collector.collect('legacy', tmp_path)
    assert evidence['v2OwnerAcquired'] is True
    spec = importlib.util.spec_from_file_location('legacy_checker', MODULE.with_name('coordinated-check.py'))
    checker = importlib.util.module_from_spec(spec); spec.loader.exec_module(checker)
    assert 'LEGACY_SILENTLY_USED_V2' in checker.check_case('legacy', evidence)['reasons']
    evidence['v2OwnerAcquired'] = False
    evidence['legacyResults'][0]['cleanup']['attempts'].pop()
    assert 'LEGACY_RUN_CLEANUP_UNVERIFIED' in checker.check_case('legacy', evidence)['reasons']


@pytest.mark.parametrize('bad', ['foreign-report', 'foreign-accepted', 'foreign-experiment', 'duplicate-task',
                               'missing-task', 'reused-task', 'reused-experiment', 'wrong-mode', 'missing-observations'])
def test_legacy_rejects_missing_or_cross_bound_run_identities(collector, tmp_path, bad):
    legacy_artifacts(tmp_path)
    part = tmp_path/'FIXED'
    names = {'foreign-report': ('legacy-result.json', 'experimentId'), 'foreign-accepted': ('accepted.json', 'id'),
             'foreign-experiment': ('experiment.json', 'id')}
    if bad in names:
        name, key = names[bad]
        document = json.loads((part/name).read_text()); document[key] = 'aimd-run'
        (part/name).write_text(json.dumps(document))
    if bad == 'duplicate-task':
        with (part/'events.log').open('a') as file: file.write(json.dumps({'message': 'RECOVERY_TASK other'})+'\n')
    if bad == 'missing-task': (part/'events.log').write_text('')
    if bad == 'reused-task': (part/'events.log').write_bytes((tmp_path/'LEGACY_AIMD/events.log').read_bytes())
    if bad == 'reused-experiment':
        for name, key in [('accepted.json', 'id'), ('experiment.json', 'id'), ('legacy-result.json', 'experimentId')]:
            document = json.loads((part/name).read_text()); document[key] = 'aimd-run'
            (part/name).write_text(json.dumps(document))
    if bad == 'wrong-mode':
        document = json.loads((part/'experiment.json').read_text()); document['spec']['recovery']['adaptiveThrottleEnabled'] = True
        (part/'experiment.json').write_text(json.dumps(document))
    if bad == 'missing-observations': (part/'control-samples.jsonl').write_text('')
    with pytest.raises(ValueError): collector.collect('legacy', tmp_path)


def source_restart_artifacts(directory):
    context = {'environment': 'REAL_KAFKA', 'composeProject': 'owned-lab'}
    spec = {'schemaVersion': 2, 'measurement': {'horizon': '180s'}}
    before = {'id': 'container', 'startedAt': '2026-12-02T00:00:00Z', 'pid': 100, 'running': True, 'composeProject': 'owned-lab'}
    source = {'schemaVersion': 2, 'loadSessionId': 'load-session', 'sourceInstanceId': 'source-process',
              'snapshotSequence': 10, 'sourceElapsedNanos': 20*10**9}
    files = {'execution-context.json': context, 'input.json': spec, 'accepted.json': {'id': 'experiment'},
        'experiment.json': {'id': 'experiment', 'schemaVersion': 1, 'state': 'FAILED', 'reason': 'EXECUTION_FAILED', 'spec': spec,
            'recoveryStartedAt': '2026-12-02T00:00:01Z', 'timeline': {'horizon': '180s',
                'faultConfirmed': {'elapsedNanos': 10*10**9}, 'measurementStopped': {'elapsedNanos': 30*10**9}}},
        'summary-api.json': {'experimentId': 'experiment', 'finalState': 'FAILED', 'reason': 'EXECUTION_FAILED'},
        'measurement-summary-api.json': {'experimentId': 'experiment', 'horizonSeconds': 180,
            'coveredDurationSeconds': 20, 'missingDurationSeconds': 160, 'lifecycleComplete': False},
        'source-before-restart.json': source, 'container-before-restart.json': before,
        'container-after-restart.json': {**before, 'startedAt': '2026-12-02T00:01:00Z', 'pid': 200},
        'source-after-restart-status.json': {'state': 'IDLE', 'runId': None, 'cleanupComplete': True},
        'source-after-restart-response.json': {'httpStatus': 409},
        'source-restart-injection.json': {'kind': 'ACTUAL_GENERATOR_RESTART', 'experimentId': 'experiment',
            'executionId': 'e', 'activeMovements': 2, 'observerBeforeElapsedNanos': 20, 'observerAfterElapsedNanos': 30}}
    for name, value in files.items(): (directory/name).write_text(json.dumps(value))
    (directory/'terminal-observer.txt').write_text('31')
    (directory/'source-samples.jsonl').write_text(json.dumps({'observerElapsedNanos': 10, 'body': source})+'\n')
    (directory/'events.log').write_text(json.dumps({'source': 'cruise-control', 'severity': 'INFO', 'message': 'RECOVERY_REQUEST_ACCEPTED e'})+'\n'+json.dumps(
        {'severity': 'ERROR', 'message': 'IllegalStateException: LOAD_GENERATOR_NOT_RUNNING_OR_REPLACED: IDLE'})+'\n')


def test_source_restart_uses_real_process_change_and_marks_new_source_unavailable(collector, tmp_path):
    source_restart_artifacts(tmp_path)
    evidence = collector.collect('source-restart', tmp_path)
    for key in ('sourceRestartProcessChanged', 'sourceBeforeRestartKnown', 'sourceUnavailableAfterRestart',
                'restartFailedClosed', 'restartHorizonPreserved', 'restartSourcesNotMixed', 'restartFailureReasonObserved'):
        assert evidence[key] is True, key
    assert evidence['watchdogTimedOut'] is False
    assert evidence['sourceRestartIdentities']['before']['sourceInstanceId'] == 'source-process'
    assert evidence['sourceRestartIdentities']['after'] is None


@pytest.mark.parametrize('before,after,changed', [
    ('2026-12-03T18:54:22.201353745Z', '2026-12-03T19:01:22.382231691Z', True),
    ('2026-12-02T00:00:00.000000001Z', '2026-12-02T00:00:00.000000002Z', True),
    ('2026-12-02T00:00:00.000000002Z', '2026-12-02T00:00:00.000000001Z', False),
    ('2026-12-02T00:00:00.1Z', '2026-12-02T00:00:00.100000000Z', False),
    ('2026-12-02T00:00:00.000000001Z', '2026-12-02T01:00:00.000000002+01:00', True),
    ('2026-12-02T00:00:00Z', '2026-12-02T01:00:00+01:00', False),
    ('2026-12-02T00:00:00Z', 'invalid', False),
    ('2026-12-02T00:00:00Z', '2026-12-02T00:00:00.1234567890Z', False),
])
def test_source_restart_compares_docker_nanoseconds_without_truncation(collector, tmp_path, before, after, changed):
    source_restart_artifacts(tmp_path)
    for name, stamp in (('container-before-restart.json', before), ('container-after-restart.json', after)):
        path = tmp_path/name
        document = json.loads(path.read_text())
        document['startedAt'] = stamp
        path.write_text(json.dumps(document))
    assert collector.collect('source-restart', tmp_path)['sourceRestartProcessChanged'] is changed


@pytest.mark.parametrize('bad', [None, 'missing-timeline', 'full-horizon', 'timeout', 'unrelated-http-status'])
def test_restart_expected_summary_503_keeps_raw_failure_and_requires_independent_early_timeline(collector, tmp_path, bad):
    source_restart_artifacts(tmp_path)
    for endpoint in ('summary', 'measurement-summary'):
        (tmp_path/(endpoint+'-api.json')).write_text(json.dumps({'status': 503, 'detail': 'Results unavailable'}))
        (tmp_path/(endpoint+'-api-response.json')).write_text(json.dumps({'httpStatus': 503, 'experimentId': 'experiment'}))
    record = json.loads((tmp_path/'experiment.json').read_text())
    if bad == 'missing-timeline': record.pop('timeline')
    if bad == 'full-horizon': record['timeline']['measurementStopped']['elapsedNanos'] = 190*10**9
    if bad == 'timeout': record['reason'] = 'TIMEOUT'
    if bad == 'unrelated-http-status':
        (tmp_path/'summary-api-response.json').write_text(json.dumps({'httpStatus': 500, 'experimentId': 'experiment'}))
    (tmp_path/'experiment.json').write_text(json.dumps(record))
    evidence = collector.collect('source-restart', tmp_path)
    assert evidence['restartFailedClosed'] is (bad is None)
    if bad is None:
        assert evidence['restartHorizonPreserved'] is True
        assert evidence['restartSummaryAvailability']['horizonEvidence'] == 'PERSISTED_RUNNER_TIMELINE'
        assert evidence['restartSummaryAvailability']['measurementSummaryHttpStatus'] == 503
        assert json.loads((tmp_path/'measurement-summary-api.json').read_text())['status'] == 503


@pytest.mark.parametrize('bad,key', [('same-process', 'sourceRestartProcessChanged'), ('foreign-project', 'sourceRestartProcessChanged'),
    ('missing-before-source', 'sourceBeforeRestartKnown'), ('new-session-hidden', 'sourceUnavailableAfterRestart'),
    ('not-409', 'sourceUnavailableAfterRestart'), ('timeout', 'restartFailedClosed'), ('completed', 'restartFailedClosed'),
    ('foreign-experiment', 'restartFailedClosed'), ('no-active-recovery', 'restartFailedClosed'),
    ('shortened-horizon', 'restartHorizonPreserved'), ('successful-horizon', 'restartFailedClosed'),
    ('mixed-source', 'restartSourcesNotMixed'), ('unrelated-error', 'restartFailureReasonObserved'), ('watchdog', 'watchdogTimedOut')])
def test_source_restart_rejects_substitutions_missing_data_and_timeouts(collector, tmp_path, bad, key):
    source_restart_artifacts(tmp_path)
    def update(name, **changes):
        document = json.loads((tmp_path/name).read_text()); document.update(changes)
        (tmp_path/name).write_text(json.dumps(document))
    if bad == 'same-process': (tmp_path/'container-after-restart.json').write_bytes((tmp_path/'container-before-restart.json').read_bytes())
    if bad == 'foreign-project': update('container-after-restart.json', composeProject='another-lab')
    if bad == 'missing-before-source': (tmp_path/'source-before-restart.json').unlink()
    if bad == 'new-session-hidden': update('source-after-restart-status.json', state='RUNNING', runId='new-session')
    if bad == 'not-409': update('source-after-restart-response.json', httpStatus=200)
    if bad == 'timeout': update('summary-api.json', reason='TIMEOUT')
    if bad == 'completed': update('experiment.json', state='COMPLETED')
    if bad == 'foreign-experiment': update('accepted.json', id='foreign')
    if bad == 'no-active-recovery': update('source-restart-injection.json', activeMovements=0)
    if bad == 'shortened-horizon': update('input.json', measurement={'horizon': '20s'})
    if bad == 'successful-horizon': update('measurement-summary-api.json', lifecycleComplete=True, missingDurationSeconds=0, coveredDurationSeconds=180)
    if bad == 'mixed-source':
        with (tmp_path/'source-samples.jsonl').open('a') as file:
            file.write(json.dumps({'body': {'loadSessionId': 'foreign', 'sourceInstanceId': 'new-source'}})+'\n')
    if bad == 'unrelated-error': (tmp_path/'events.log').write_text(json.dumps({'source': 'cruise-control', 'severity': 'INFO', 'message': 'RECOVERY_REQUEST_ACCEPTED e'})+'\n'+json.dumps({'severity': 'ERROR', 'message': 'disk full'})+'\n')
    if bad == 'watchdog': (tmp_path/'watchdog.txt').write_text('deadline')
    if bad == 'foreign-experiment':
        with pytest.raises(ValueError): collector.collect('source-restart', tmp_path)
        return
    evidence = collector.collect('source-restart', tmp_path)
    assert evidence[key] is (bad == 'watchdog'), key


def source_lost_artifacts(collector, directory):
    import yaml
    config = yaml.safe_load((collector.ROOT/'infrastructure/scenarios/coordinated-v2/acceptance.yaml').read_text())
    (directory/'input.json').write_text(json.dumps(config))
    (directory/'experiment.json').write_text(json.dumps({'id': 'experiment', 'state': 'COMPLETED'}))
    def write(name, data): (directory/name).write_text('\n'.join(json.dumps(row) for row in data))
    def source(t):
        return {'loadSessionId': 'session', 'sourceInstanceId': 'source', 'snapshotSequence': t,
            'sourceElapsedNanos': t*10**9, 'epochs': [{'sequence': i, 'startElapsedNanos': i*2*10**9,
            'endElapsedNanos': (i+1)*2*10**9, 'aggregates': {'completed': 100, 'successful': 100, 'errors': 0, 'p99Ms': 10}}
            for i in range(1, t//2)]}
    write('injections.jsonl', [{'kind': kind, 'observerElapsedNanos': t*10**9} for t, kind in
        [(2, 'CC_ONLY_SOURCE_LOST'), (20, 'CC_ONLY_FRESH_RESTORED')]])
    write('proxy-response-samples.jsonl', [{'observerElapsedNanos': t*10**9, 'httpStatus': 503} for t in (3, 11, 19)])
    write('source-samples.jsonl', [{'observerElapsedNanos': t*10**9, 'body': source(t)} for t in (0, 6, 12, 18, 22, 28)])
    limits = lambda r, c: {'rateBytesPerSecond': r, 'concurrency': c}
    fallback = {'executionId': 'e', 'actionGeneration': 2, 'coordinate': 'RATE', 'status': 'CONFIRMED',
        'confirmedElapsedNanos': 8*10**9, 'before': limits(4*1024**2, 2), 'target': limits(1024**2, 1), 'brokerStatuses': {'1': 'CONFIRMED'}}
    growth = {**fallback, 'actionGeneration': 3, 'confirmedElapsedNanos': 29*10**9, 'before': limits(1024**2, 1), 'target': limits(2*1024**2, 1)}
    write('control-samples.jsonl', [{'observerElapsedNanos': t*10**9, 'body': {'coordinatedControl': {
        'executionId': 'e', 'phase': phase, 'lastAction': action}}} for t, phase, action in
        [(0, 'TRACKING', {**growth, 'actionGeneration': 1, 'confirmedElapsedNanos': 0}), (10, 'METRICS_STALE', fallback), (18, 'METRICS_STALE', fallback), (30, 'TRACKING', growth)]])
    write('readback-samples.jsonl', [{'executionId': 'e', 'actionGeneration': 2, 'observerElapsedNanos': 10*10**9,
        'concurrency': 1, 'brokers': {'1': {'leaderRate': 1024**2, 'followerRate': 1024**2}}}])


def test_source_lost_is_actual_http_failure_while_direct_measurements_advance(collector, tmp_path):
    source_lost_artifacts(collector, tmp_path)
    evidence = collector.collect('source-lost', tmp_path)
    assert evidence['lostSourceHttpFailureObserved'] is True
    assert evidence['measurementSourceContinuous'] is True and evidence['growthWhileSourceLost'] is False
    assert evidence['fallbackReadbackVerified'] is True and evidence['freshEpochsBeforeGrowth'] >= 2
    assert evidence['sourceLossExperimentCompleted'] is True


@pytest.mark.parametrize('monotonic_delta,wall_seconds,expected', [
    (16*10**9-1, 100000, False), (16*10**9, 0, True), (18*10**9, 0, True)])
def test_source_outage_cannot_end_early_due_to_bash_clock_or_timestamp_overhead(tmp_path, monotonic_delta, wall_seconds, expected):
    # Execute the shipped restore branch in a disposable shell, with a jumped
    # Bash timer and an independent fake observer clock; no Docker or real clock changes.
    source = MODULE.with_name('coordinated-acceptance.sh').read_text(encoding='utf-8')
    begin = source.index('        local restore_observed\n')
    end = source.index('\n      fi\n    elif', begin)
    branch = source[begin:end]
    shell = Path('C:/Program Files/Git/bin/bash.exe') if os.name == 'nt' else Path('/bin/bash')
    script = '''set -e
proof=$1
stale_start=1000000000
source_hold_nanos=16000000000
restored=false
SECONDS=$2
observer_now=$3
elapsed() { printf '%s\\n' "$observer_now"; }
acceptance_slo_fresh() { touch "$proof/restored"; }
jq() { return 0; }
restore_branch() {
''' + branch + '\n}\nrestore_branch\nprintf "%s\\n" "$restored"\n'
    result = subprocess.run([str(shell), '-c', script, 'test', str(tmp_path).replace('\\','/'),
                             str(wall_seconds), str(10**9+monotonic_delta)], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    assert (tmp_path/'restored').exists() is expected
    assert result.stdout.strip() == str(expected).lower()


@pytest.mark.parametrize('bad,key', [('cached-200', 'lostSourceHttpFailureObserved'), ('mixed-200', 'lostSourceHttpFailureObserved'), ('short-outage', 'lostSourceHttpFailureObserved'),
    ('frozen-direct', 'measurementSourceContinuous'), ('changed-source', 'measurementSourceContinuous'),
    ('no-readback', 'fallbackReadbackVerified'), ('late-readback', 'fallbackReadbackVerified'),
    ('old-epochs', 'freshEpochsBeforeGrowth'), ('future-epochs', 'freshEpochsBeforeGrowth'),
    ('unhealthy-epochs', 'freshEpochsBeforeGrowth'), ('changed-after-restore', 'freshEpochsBeforeGrowth'), ('timeout', 'sourceLossExperimentCompleted')])
def test_source_lost_rejects_cached_substitution_and_incomplete_recovery(collector, tmp_path, bad, key):
    source_lost_artifacts(collector, tmp_path)
    def change_rows(name, change):
        file = tmp_path/name; data = [json.loads(line) for line in file.read_text().splitlines()]
        for row in data: change(row)
        file.write_text('\n'.join(json.dumps(row) for row in data))
    if bad == 'cached-200': change_rows('proxy-response-samples.jsonl', lambda row: row.update(httpStatus=200))
    if bad == 'mixed-200':
        change_rows('proxy-response-samples.jsonl', lambda row: row.update(httpStatus=200 if row['observerElapsedNanos'] == 11*10**9 else 503))
    if bad == 'short-outage': change_rows('proxy-response-samples.jsonl', lambda row: row.update(observerElapsedNanos=3*10**9))
    if bad == 'frozen-direct': change_rows('source-samples.jsonl', lambda row: row['body'].update(snapshotSequence=1, sourceElapsedNanos=1))
    if bad == 'changed-source':
        change_rows('source-samples.jsonl', lambda row: row['body'].update(sourceInstanceId='other' if row['observerElapsedNanos'] == 12*10**9 else 'source'))
    if bad == 'no-readback': (tmp_path/'readback-samples.jsonl').unlink()
    if bad == 'late-readback':
        change_rows('readback-samples.jsonl', lambda row: row.update(observerElapsedNanos=20*10**9+75_339_778))
    if bad == 'old-epochs': change_rows('source-samples.jsonl', lambda row: row['body'].update(epochs=[]))
    if bad == 'future-epochs':
        change_rows('source-samples.jsonl', lambda row: [epoch.update(endElapsedNanos=1000*10**9) for epoch in row['body']['epochs']])
    if bad == 'unhealthy-epochs':
        change_rows('source-samples.jsonl', lambda row: [epoch['aggregates'].update(errors=100) for epoch in row['body']['epochs']])
    if bad == 'changed-after-restore':
        change_rows('source-samples.jsonl', lambda row: row['body'].update(sourceInstanceId='new-source' if row['observerElapsedNanos'] == 28*10**9 else 'source'))
    if bad == 'timeout': (tmp_path/'experiment.json').write_text(json.dumps({'state': 'FAILED'}))
    evidence = collector.collect('source-lost', tmp_path)
    assert not evidence.get(key), key


def test_render_rate_only_fixes_concurrency_and_legacy_remains_schema1(collector, tmp_path, capsys):
    output = collector.ROOT / 'results' / ('offline-' + tmp_path.name)
    assert collector.main(['render', '--case', 'rate-up-down', '--output', str(output)]) == 0
    spec = json.loads(capsys.readouterr().out)
    control = spec['recovery']['control']
    assert control['mode'] == 'COORDINATED_RATE_ONLY'
    assert control['concurrency']['min'] == control['concurrency']['initial'] == control['concurrency']['max']
    for method in ('FIXED', 'LEGACY_AIMD'):
        assert collector.main(['render', '--case', 'legacy', '--legacy-mode', method, '--output', str(output)]) == 0
        legacy = json.loads(capsys.readouterr().out)
        assert legacy['schemaVersion'] == 1 and 'control' not in legacy['recovery']


@pytest.mark.parametrize('beta', [0.5, 0.7, 0.9])
def test_technical_rate_steps_revision_returns_to_minimum_in_one_protective_action(collector, tmp_path, capsys, beta):
    import math
    import yaml
    original = yaml.safe_load((collector.ROOT/'infrastructure/scenarios/coordinated-v2/acceptance.yaml').read_text())
    original['recovery']['control']['throttle']['decreaseFactor'] = beta
    profile = tmp_path/'profile.yaml'
    profile.write_text(yaml.safe_dump(original))
    output = collector.ROOT/'results'/('offline-rate-steps-'+tmp_path.name)
    assert collector.main(['render', '--case', 'rate-up-down', '--profile', str(profile), '--output', str(output)]) == 0
    rendered = json.loads(capsys.readouterr().out)
    throttle = rendered['recovery']['control']['throttle']
    minimum, maximum = throttle['minBytesPerSecond'], throttle['maxBytesPerSecond']
    assert maximum == min(original['recovery']['control']['throttle']['maxBytesPerSecond'], math.floor(minimum/beta))
    assert maximum > minimum
    # This is the actual decreasedRate bound, including the maximum-decrease clamp.
    assert max(minimum, maximum-min(maximum, throttle['maxDecreaseStepBytesPerSecond']), math.floor(maximum*beta)) == minimum
    assert throttle['decreaseFactor'] == beta
    assert rendered['name'].endswith('rate-steps-r2')
    assert rendered['slo'] == original['slo']
    assert rendered['recovery']['control']['observation'] == original['recovery']['control']['observation']
    assert rendered['recovery']['control']['reaction'] == original['recovery']['control']['reaction']


def test_profile_rejects_drain_over_source_bound_and_timeout_shorter_than_h(collector):
    import yaml
    profile = yaml.safe_load((collector.ROOT/'infrastructure/scenarios/coordinated-v2/acceptance.yaml').read_text())
    profile['measurement']['cohortDrainTimeout']='31s'
    with pytest.raises(ValueError): collector.validate_profile(profile)
    profile['measurement']['cohortDrainTimeout']='30s'
    profile['timeout']='180s'
    with pytest.raises(ValueError): collector.validate_profile(profile)


def test_offline_plan_and_help_do_not_invoke_docker(collector, tmp_path):
    shell = Path('C:/Program Files/Git/bin/bash.exe') if os.name == 'nt' else Path('/bin/bash')
    script = MODULE.with_name('coordinated-acceptance.sh')
    environment = dict(os.environ, PYTHON=sys.executable.replace('\\', '/'))
    output = collector.ROOT / 'results' / ('plan-' + tmp_path.name)
    help_reply = subprocess.run([str(shell), str(script), '--help'], capture_output=True, text=True, env=environment)
    assert help_reply.returncode == 0 and '--plan' in help_reply.stdout
    assert 'source-lost' in help_reply.stdout and 'source-restart' in help_reply.stdout
    reply = subprocess.run([str(shell), str(script), '--case', 'all', '--output', str(output).replace('\\', '/'), '--plan'],
                           capture_output=True, text=True, env=environment)
    assert reply.returncode == 0, reply.stderr
    assert json.loads(reply.stdout)['serial'] is True and not output.exists()
    assert {'source-lost', 'source-restart'} <= set(json.loads(reply.stdout)['cases'])
    for revision in ('r1', 'r2'):
        isolated = subprocess.run([str(shell), str(script), '--case', 'concurrency-up-down', '--output', str(output).replace('\\', '/'),
                                  '--plan', '--concurrency-revision', revision], capture_output=True, text=True, env=environment)
        assert isolated.returncode == 0, isolated.stderr
        assert json.loads(isolated.stdout)['concurrencyRevision'] == revision and not output.exists()
    source = subprocess.run([str(shell), str(script), '--case', 'source-lost', '--output', str(output).replace('\\', '/'),
                             '--plan', '--source-revision', 'r1'], capture_output=True, text=True, env=environment)
    assert source.returncode == 0, source.stderr
    assert json.loads(source.stdout)['sourceRevision'] == 'r1' and not output.exists()
    conflict = subprocess.run([str(shell), str(script), '--case', 'conflict', '--output', str(output).replace('\\', '/'),
                               '--plan', '--conflict-revision', 'r1'], capture_output=True, text=True, env=environment)
    assert conflict.returncode == 0, conflict.stderr
    assert json.loads(conflict.stdout)['conflictRevision'] == 'r1' and not output.exists()
    invalid = subprocess.run([str(shell), str(script), '--case', 'stale', '--output', str(output).replace('\\', '/'), '--plan', '--payload-mib', '0'],
                             capture_output=True, text=True, env=environment)
    assert invalid.returncode == 2 and not output.exists()


def test_proxy_passes_actual_post_barrier_and_caches_only_cc_v2_path(tmp_path):
    runtime = MODULE.with_name('acceptance-runtime.sh').read_text(encoding='utf-8')
    marker = 'cat > "$runtime/slo/proxy.py" <<\'PYTHON\'\n'
    proxy = runtime.split(marker, 1)[1].split('\nPYTHON', 1)[0]
    proxy = proxy.rsplit("ThreadingHTTPServer(('0.0.0.0', 8082), Proxy).serve_forever()", 1)[0]
    namespace = {}
    exec(compile(proxy, 'runtime-slo-proxy.py', 'exec'), namespace)
    namespace['Path'] = lambda name: tmp_path / Path(name).name
    requests = []
    response = [b'{"sequence":1}']

    class Upstream:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def read(self, *args): return response[0]

    def upstream(request, **kwargs):
        requests.append(request)
        return Upstream()

    namespace['urlopen'] = upstream

    def request(path, method='GET', body=b''):
        handler = namespace['Proxy'].__new__(namespace['Proxy'])
        handler.path, handler.headers = path, {'Content-Length': str(len(body))}
        handler.rfile, handler.wfile = io.BytesIO(body), io.BytesIO()
        status = []
        handler.send_response = lambda code: status.append(code)
        handler.send_error = lambda code, *args: status.append(code)
        handler.send_header = lambda *args: None
        handler.end_headers = lambda: None
        handler.forward(method)
        return status[0], handler.wfile.getvalue()

    assert request('/unknown')[0] == 404
    payload = b'{"actionGeneration":12}'
    assert request('/api/load/v2/barriers', 'POST', payload)[0] == 200
    assert requests[-1].method == 'POST' and requests[-1].data == payload
    (tmp_path / 'cached').touch()
    assert request('/api/load/v2/metrics/current') == (200, response[0])
    count = len(requests)
    response[0] = b'{"sequence":2}'
    assert request('/api/load/v2/metrics/current') == (200, b'{"sequence":1}')
    assert len(requests) == count
    assert request('/api/load/metrics/current') == (200, b'{"sequence":2}')
    (tmp_path / 'unavailable').touch()
    assert request('/api/load/v2/metrics/current')[0] == 503
    assert request('/api/load/v2/barriers', 'POST', payload)[0] == 503


def test_missing_broker_readback_or_wrong_capacity_is_not_verified(collector, tmp_path):
    action = {'executionId':'e','actionGeneration':1,'coordinate':'RATE','status':'CONFIRMED',
              'confirmedElapsedNanos':1,'target':{'rateBytesPerSecond':2,'concurrency':1},
              'brokerStatuses':{'1':'CONFIRMED','2':'CONFIRMED'}}
    (tmp_path/'control-samples.jsonl').write_text(json.dumps({'body':{'coordinatedControl':{'executionId':'e','lastAction':action}}}))
    file=tmp_path/'readback-samples.jsonl'
    row={'executionId':'e','actionGeneration':1,'concurrency':1,'controlReadbackConsistent':True,
         'managerReadback':{'schemaVersion':1,'executionId':'e','currentManagerC':1,'currentConfirmedAdmissionC':1},'rawConfigs':{
         '1':'leader.replication.throttled.rate=2 follower.replication.throttled.rate=2'}}
    file.write_text(json.dumps(row))
    assert collector.collect('rate-up-down',tmp_path)['readbacks'][0]['verified'] is False
    row['rawConfigs']['2']='leader.replication.throttled.rate=2 follower.replication.throttled.rate=1'
    file.write_text(json.dumps(row))
    assert collector.collect('rate-up-down',tmp_path)['readbacks'][0]['verified'] is False
    row['rawConfigs']['2']='leader.replication.throttled.rate=2 follower.replication.throttled.rate=2'
    file.write_text(json.dumps(row))
    assert collector.collect('rate-up-down',tmp_path)['readbacks'][0]['verified'] is True
    row['controlReadbackConsistent']=False
    file.write_text(json.dumps(row))
    assert collector.collect('rate-up-down',tmp_path)['readbacks'][0]['verified'] is False


def test_global_concurrency_readback_ignores_per_broker_caps_and_applied_oracle(collector,tmp_path):
    action={'executionId':'e','actionGeneration':1,'coordinate':'CONCURRENCY','status':'CONFIRMED',
            'confirmedElapsedNanos':1,'before':{'rateBytesPerSecond':2,'concurrency':1},
            'target':{'rateBytesPerSecond':2,'concurrency':2},'brokerStatuses':{'1':'CONFIRMED'}}
    (tmp_path/'control-samples.jsonl').write_text(json.dumps({'body':{'coordinatedControl':{'executionId':'e','lastAction':action}}}))
    sample={'executionId':'e','actionGeneration':1,'concurrency':6,'controlReadbackConsistent':True,
            'executorStateDiagnostic':{'minimumConcurrentPartitionMovementsPerBroker':6,'maximumConcurrentPartitionMovementsPerBroker':6},
            'managerReadback':{'schemaVersion':1,'executionId':'e','currentManagerC':2,'currentConfirmedAdmissionC':2},
            'rawConfigs':{'1':'leader.replication.throttled.rate=2 follower.replication.throttled.rate=2'}}
    file=tmp_path/'readback-samples.jsonl'; file.write_text(json.dumps(sample))
    result=collector.collect('concurrency-up-down',tmp_path)['readbacks'][0]
    assert result['verified'] is True and result['concurrency']==2
    sample['managerReadback']['currentManagerC']=3
    file.write_text(json.dumps(sample))
    assert collector.collect('concurrency-up-down',tmp_path)['readbacks'][0]['verified'] is False
    sample['managerReadback'].update(currentManagerC=2,executionId='old-execution')
    file.write_text(json.dumps(sample))
    assert collector.collect('concurrency-up-down',tmp_path)['readbacks'][0]['verified'] is False
    sample.pop('managerReadback')
    file.write_text(json.dumps(sample))
    assert collector.collect('concurrency-up-down',tmp_path)['readbacks'][0]['verified'] is False


def event(sequence, kind, task, before, after, cap):
    return {'sequence': sequence, 'elapsedNanos': sequence + 10, 'kind': kind, 'taskId': task,
            'topic': 'test', 'partition': task, 'sourceBroker': 1, 'targetBrokers': [2],
            'activeBefore': before, 'activeAfter': after, 'actualManagerC': cap,
            'confirmedAdmissionC': cap, 'effectiveAdmissionC': cap}


def ledger(first, next_sequence, events, finalized=False):
    return {'schemaVersion': 1, 'executionId': 'e', 'clockId': 'e:coordinated', 'monotonicOriginNanos': 123,
            'firstRetainedSequence': first, 'nextSequence': next_sequence, 'droppedEvents': first,
            'truncated': first > 0, 'finalized': finalized, 'events': events}


def test_actual_archived_ledger_v1_is_complete_without_hiding_its_stop_cancellations(collector):
    recorded = json.loads((MODULE.parent/'fixtures/coordinated-task-events-v1-rate02.json').read_text())
    frame = recorded['coordinatedTaskEvents']
    assert frame['schemaVersion'] == 1
    result = collector._admission_ledger([{'body': {'coordinatedTaskEvents': frame}}], frame['executionId'], [])
    assert result['admissionLedgerComplete'] is True
    # The source capture failed; this protocol test must preserve its DEAD transitions.
    assert result['activeTasksAborted'] is True
    assert result['naturalDrainObserved'] is False


@pytest.mark.parametrize('version', [2, 3, True, None])
def test_ledger_rejects_unsupported_versions_instead_of_assuming_v2_compatibility(collector, version):
    frame = ledger(0, 0, [], True)
    frame['schemaVersion'] = version
    result = collector._admission_ledger([{'body': {'coordinatedTaskEvents': frame}}], 'e', [])
    assert result['admissionLedgerComplete'] is False


@pytest.mark.parametrize('missing', ['schemaVersion', 'currentManagerC', 'currentConfirmedAdmissionC', 'future-version'])
def test_manager_readback_v1_never_invents_missing_global_caps_from_applied(collector, tmp_path, missing):
    action = {'executionId':'e','actionGeneration':1,'coordinate':'CONCURRENCY','status':'CONFIRMED',
        'confirmedElapsedNanos':1,'before':{'rateBytesPerSecond':2,'concurrency':1},
        'target':{'rateBytesPerSecond':2,'concurrency':2},'brokerStatuses':{'1':'CONFIRMED'}}
    (tmp_path/'control-samples.jsonl').write_text(json.dumps({'body':{'coordinatedControl':{
        'executionId':'e','lastAction':action,'applied':action['target']}}}))
    sample = {'executionId':'e','actionGeneration':1,'concurrency':2,'controlReadbackConsistent':True,
        'managerReadback':{'schemaVersion':1,'executionId':'e','currentManagerC':2,'currentConfirmedAdmissionC':2},
        'rawConfigs':{'1':'leader.replication.throttled.rate=2 follower.replication.throttled.rate=2'}}
    file = tmp_path/'readback-samples.jsonl'; file.write_text(json.dumps(sample))
    assert collector.collect('concurrency-up-down', tmp_path)['readbacks'][0]['verified'] is True
    if missing == 'future-version': sample['managerReadback']['schemaVersion'] = 2
    else: sample['managerReadback'].pop(missing)
    file.write_text(json.dumps(sample))
    assert collector.collect('concurrency-up-down', tmp_path)['readbacks'][0]['verified'] is False


def test_ledger_merges_bounded_tails_and_replays_actual_draining(collector, tmp_path):
    events = [event(0,'ADMITTED',1,0,1,2),event(1,'ADMITTED',2,1,2,2),
              event(2,'COMPLETED',1,2,1,1),event(3,'COMPLETED',2,1,0,1)]
    samples = [{'body': {'coordinatedControl': {'executionId':'e'}, 'coordinatedTaskEvents': frame}}
               for frame in [ledger(0,2,events[:2]),ledger(1,4,events[1:],True)]]
    (tmp_path/'control-samples.jsonl').write_text('\n'.join(json.dumps(s) for s in samples))
    evidence = collector.collect('draining',tmp_path)
    assert evidence['admissionLedgerComplete'] is True
    assert evidence['activeTasksAborted'] is False
    assert evidence['naturalDrainObserved'] is True
    assert evidence['starts'][1]['activeBefore'] == 1
    assert any(s['activeMovements']>s['appliedConcurrency'] for s in evidence['admissionSamples'])


@pytest.mark.parametrize('bad', ['gap','overlap','identity','unfinalized'])
def test_ledger_gaps_conflicts_identity_and_unfinalized_never_prove_complete(collector, tmp_path, bad):
    events=[event(0,'ADMITTED',1,0,1,1),event(1,'COMPLETED',1,1,0,1)]
    frame=ledger(0,2,events,True)
    earlier=ledger(0,1,events[:1])
    if bad=='gap': frame['events']=events[1:]; frame['firstRetainedSequence']=frame['droppedEvents']=1; frame['truncated']=True
    if bad=='overlap': earlier['events']=[{**events[0],'activeAfter':99}]
    if bad=='identity': frame['clockId']='other:coordinated'
    if bad=='unfinalized': frame['finalized']=False
    frames=[frame] if bad=='gap' else [earlier,frame]
    (tmp_path/'control-samples.jsonl').write_text('\n'.join(json.dumps({'body':{'coordinatedControl':{'executionId':'e'},'coordinatedTaskEvents':f}}) for f in frames))
    assert collector.collect('draining',tmp_path)['admissionLedgerComplete'] is False


def test_stale_requires_actual_cached_proxy_readback_and_independent_advancing_measurements(collector, tmp_path):
    import yaml
    config=yaml.safe_load((collector.ROOT/'infrastructure/scenarios/coordinated-v2/acceptance.yaml').read_text())
    (tmp_path/'input.json').write_text(json.dumps(config))
    def write(name,data): (tmp_path/name).write_text('\n'.join(json.dumps(r) for r in data))
    def body(sequence):
        return {'loadSessionId':'session','sourceInstanceId':'source','snapshotSequence':sequence,'sourceElapsedNanos':sequence*10**9,
                'epochs':[{'sequence':i,'startElapsedNanos':i*2*10**9} for i in range(1,8)]}
    write('proxy-samples.jsonl',[{'observerElapsedNanos':t*10**9,'body':body(1)} for t in (2,10,18)])
    write('source-samples.jsonl',[{'observerElapsedNanos':t*10**9,'body':body(t)} for t in (6,12,18,24,26)])
    limits=lambda r,c:{'rateBytesPerSecond':r,'concurrency':c}
    fallback={'executionId':'e','actionGeneration':2,'coordinate':'RATE','status':'CONFIRMED','confirmedElapsedNanos':8*10**9,
              'before':limits(4*1024**2,2),'target':limits(1024**2,1),'brokerStatuses':{'1':'CONFIRMED'}}
    growth={**fallback,'actionGeneration':3,'confirmedElapsedNanos':25*10**9,'before':limits(1024**2,1),'target':limits(2*1024**2,1)}
    controls=[{'observerElapsedNanos':t*10**9,'body':{'coordinatedControl':{'executionId':'e',
               'phase':phase,'lastAction':action}}} for t,phase,action in
              [(0,'TRACKING',{**growth,'actionGeneration':1}),(10,'METRICS_STALE',fallback),(18,'METRICS_STALE',fallback),(28,'TRACKING',growth)]]
    write('control-samples.jsonl',controls)
    write('injections.jsonl',[{'kind':'CC_ONLY_FRESH_RESTORED','observerElapsedNanos':20*10**9}])
    write('readback-samples.jsonl',[{'executionId':'e','actionGeneration':2,'observerElapsedNanos':10*10**9,
          'concurrency':1,'brokers':{'1':{'leaderRate':1024**2,'followerRate':1024**2}}}])
    evidence=collector.collect('stale',tmp_path)
    assert evidence['cachedHttp200Observed'] is True
    assert evidence['growthOnDuplicate'] is False
    assert evidence['fallbackReadbackVerified'] is True
    assert evidence['measurementSourceContinuous'] is True
    assert evidence['freshEpochsBeforeGrowth']>=2
    write('source-samples.jsonl',[{'observerElapsedNanos':t*10**9,'body':body(1)} for t in (6,12,18)])
    assert collector.collect('stale',tmp_path)['measurementSourceContinuous'] is False


def test_conflict_requires_nearby_actual_slo_evidence_even_when_all_requests_error(collector, tmp_path):
    config={'slo':{'produceP99Ms':1,'maxErrorRate':.01},'recovery':{'control':{'throttle':{'minBytesPerSecond':1},'concurrency':{'min':1}}}}
    (tmp_path/'input.json').write_text(json.dumps(config))
    (tmp_path/'control-samples.jsonl').write_text(json.dumps({'observerElapsedNanos':10**9,'body':{'coordinatedControl':{
         'executionId':'e','phase':'CONSTRAINT_CONFLICT','applied':{'rateBytesPerSecond':1,'concurrency':1},'activeMovements':1}}}))
    assert collector.collect('conflict',tmp_path)['conflictSample']['sloViolated'] is None
    sample={'observerElapsedNanos':2*10**9,'body':{'slo':{'completed':10,'errors':10,'p99Ms':None}}}
    (tmp_path/'source-samples.jsonl').write_text(json.dumps(sample))
    assert collector.collect('conflict',tmp_path)['conflictSample']['sloViolated'] is True


def lifecycle_capsule(root):
    source=root/'src/Worker.java'; source.parent.mkdir(parents=True); source.write_text('final class Worker {}')
    report=root/'results/unit.xml'; report.parent.mkdir()
    report.write_text('<testsuite name="WorkerTest" failures="0" errors="0"><testcase name="stopsBlockedWorker"/><testcase name="fencesLateReply"/></testsuite>')
    sha=lambda p: hashlib.sha256(p.read_bytes()).hexdigest()
    proof={'schemaVersion':1,'provenance':'DETERMINISTIC_COMPONENT_TESTS',
           'sourceSha256':{'src/Worker.java':sha(source)},'reports':[{'path':'results/unit.xml','sha256':sha(report),
           'suite':'WorkerTest','testNames':['stopsBlockedWorker','fencesLateReply']}],
           'claims':{'stoppedDuringPendingIo':True,'lateWritesAfterStop':0,'oldCallbackFenced':True,'workersStopped':True}}
    file=root/'lifecycle-proof.json'; file.write_text(json.dumps(proof))
    return file,proof


def test_lifecycle_capsule_copies_passed_proof_but_keeps_claims_distinct_from_physical(collector,tmp_path):
    file,proof=lifecycle_capsule(tmp_path)
    verified=collector.verify_lifecycle_proof(file,tmp_path)
    assert verified['verification']['verified'] is True
    case=tmp_path/'results/physical'; case.mkdir()
    copied=collector.copy_lifecycle_proof(file,case,tmp_path)
    assert copied['provenance']=='DETERMINISTIC_COMPONENT_TESTS'
    assert copied['reports'][0]['path']=='lifecycle-reports/report-00.xml'
    assert (case/copied['reports'][0]['path']).is_file()
    assert 'workersStopped' not in copied and copied['claims']['workersStopped'] is True
    with pytest.raises(ValueError): collector.copy_lifecycle_proof(file,case,tmp_path)


@pytest.mark.parametrize('bad',['changed-source','changed-report','outside-source','outside-report','failed-test','missing-test'])
def test_stale_or_unrelated_lifecycle_proof_is_rejected(collector,tmp_path,bad):
    file,proof=lifecycle_capsule(tmp_path)
    if bad=='changed-source': (tmp_path/'src/Worker.java').write_text('different source')
    if bad=='changed-report': (tmp_path/'results/unit.xml').write_text('different report')
    if bad=='outside-source': proof['sourceSha256']={'../outside.java':'0'*64}
    if bad=='outside-report': proof['reports'][0]['path']='../outside.xml'
    if bad=='failed-test':
        report=tmp_path/'results/unit.xml'; report.write_text('<testsuite name="WorkerTest" failures="1"><testcase name="stopsBlockedWorker"><failure/></testcase><testcase name="fencesLateReply"/></testsuite>')
        proof['reports'][0]['sha256']=hashlib.sha256(report.read_bytes()).hexdigest()
    if bad=='missing-test': proof['reports'][0]['testNames']=['notActuallyRun']
    file.write_text(json.dumps(proof))
    with pytest.raises(ValueError): collector.verify_lifecycle_proof(file,tmp_path)


def test_mixed_stop_proof_requires_separate_physical_restart_and_same_observer_clock(collector,tmp_path,monkeypatch):
    file,proof=lifecycle_capsule(tmp_path)
    monkeypatch.setattr(collector,'ROOT',tmp_path)
    case=tmp_path/'results/physical'; case.mkdir()
    collector.copy_lifecycle_proof(file,case,tmp_path)
    context={'environment':'REAL_KAFKA','composeProject':'task14-owned','observerClockId':'owned:collector','observerMonotonicOriginNanos':123}
    (case/'execution-context.json').write_text(json.dumps(context))
    owned_execution_artifacts(case, experiment='one', execution='first')
    current=json.loads((case/'experiment.json').read_text()); current['state']='CANCELLED'
    (case/'experiment.json').write_text(json.dumps(current))
    (case/'stop.json').write_text('{"id":"one","state":"STOPPING"}')
    evidence=collector.collect('stop-restart',case)
    assert evidence['deterministicLifecycleProof']['verified'] is True
    assert evidence['physicalStopObserved'] is True
    assert evidence['nextExecutionStartedAfterCleanup'] is False
    assert 'workersStopped' not in evidence and 'lateWritesAfterStop' not in evidence
    assert any(r['path']=='lifecycle-reports/report-00.xml' for r in evidence['rawSources'])
    (case/'cleanup.json').write_text(json.dumps({'attempts':[{'verified':True},{'verified':True}], 'foreignChangesPreserved':True}))
    controller_cleanup_artifacts(case, execution='first')
    (case/'cleanup-observer-end.txt').write_text('100')
    restart=case/'restart'; restart.mkdir()
    (restart/'request-observer-before.txt').write_text('101')
    owned_execution_artifacts(restart, experiment='two', execution='second')
    current=json.loads((restart/'experiment.json').read_text()); current['recoveryStartedAt']='1990-01-01T00:00:00Z'
    (restart/'experiment.json').write_text(json.dumps(current))
    controller_cleanup_artifacts(restart, execution='second')
    (restart/'execution-context.json').write_text(json.dumps(context))
    evidence=collector.collect('stop-restart',case)
    assert evidence['nextExecutionStartedAfterCleanup'] is True
    assert evidence['nextExecutionCleanupVerified'] is True
    followup_cleanup = json.loads((restart/'cleanup.json').read_text())
    for broken in ({**followup_cleanup, 'attempts': [{'verified': True}]},
                   {**followup_cleanup, 'attempts': [{'verified': True}, {'verified': False}]},
                   {**followup_cleanup, 'foreignChangesPreserved': False}):
        (restart/'cleanup.json').write_text(json.dumps(broken))
        assert collector.collect('stop-restart',case)['nextExecutionCleanupVerified'] is False
    (restart/'cleanup.json').write_text(json.dumps(followup_cleanup))
    context['observerMonotonicOriginNanos']=124
    (restart/'execution-context.json').write_text(json.dumps(context))
    assert collector.collect('stop-restart',case)['nextExecutionStartedAfterCleanup'] is False


def partial_capsule(root):
    lifecycle,proof=lifecycle_capsule(root)
    artifact=root/'results/partial-apply'; artifact.mkdir()
    report=artifact/'TEST-WorkerTest.xml'; report.write_bytes((root/'results/unit.xml').read_bytes())
    evidence={'schemaVersion':2,'case':'partial-apply','environment':'FAKE_BACKEND','provenance':'DETERMINISTIC_COMPONENT_TESTS',
        'sourceSha256':proof['sourceSha256'],'rawSources':[{'path':report.name,'sha256':hashlib.sha256(report.read_bytes()).hexdigest()}],
        'partialApplyObserved':True,'confirmedUnifiedLimits':False,'secondWriteWhilePending':False,'blockedUntilCleanup':True}
    file=artifact/'evidence.json'; file.write_text(json.dumps(evidence))
    return file,evidence


def test_fake_partial_copy_preserves_referenced_raw_reports_and_current_source_binding(collector,tmp_path):
    file,evidence=partial_capsule(tmp_path)
    case=tmp_path/'results/fresh-case'; case.mkdir()
    copied=collector.copy_partial_evidence(file,case,tmp_path)
    assert copied['environment']=='FAKE_BACKEND'
    assert copied['verification']['sourceHashesMatch'] is True
    assert json.loads((case/'evidence.json').read_text())['rawSources']==evidence['rawSources']
    for row in copied['rawSources']:
        assert hashlib.sha256((case/row['path']).read_bytes()).hexdigest()==row['sha256']
    with pytest.raises(ValueError): collector.copy_partial_evidence(file,case,tmp_path)


@pytest.mark.parametrize('bad',['changed-source','changed-raw','outside-raw','duplicate-raw','self-overwrite'])
def test_fake_partial_rejects_stale_or_unsafe_raw_artifacts(collector,tmp_path,bad):
    file,evidence=partial_capsule(tmp_path)
    if bad=='changed-source': (tmp_path/'src/Worker.java').write_text('changed')
    if bad=='changed-raw': (file.parent/'TEST-WorkerTest.xml').write_text('changed')
    if bad=='outside-raw': evidence['rawSources'][0]['path']='../unit.xml'
    if bad=='duplicate-raw': evidence['rawSources'].append(evidence['rawSources'][0].copy())
    if bad=='self-overwrite': evidence['rawSources'][0]['path']='evidence.json'
    file.write_text(json.dumps(evidence))
    with pytest.raises(ValueError): collector.verify_partial_evidence(file,tmp_path)


def stop_ledger_result(collector, frames):
    return collector._admission_ledger([{'body': {'coordinatedTaskEvents': frame}} for frame in frames], 'e', [])


def drained_then_cancelled_frame(cause='USER_REQUEST'):
    events = [event(0, 'ADMITTED', 1, 0, 1, 2), event(1, 'ADMITTED', 2, 1, 2, 2),
              event(2, 'COMPLETED', 1, 2, 1, 1), event(3, 'DEAD', 2, 1, 0, 1)]
    frame = ledger(0, 4, events, True)
    frame['stopMark'] = {'elapsedNanos': 13, 'beforeSequence': 3, 'cause': cause}
    return frame


def test_user_stop_after_real_natural_drain_preserves_all_cancellations_but_does_not_veto_control(collector):
    frame = drained_then_cancelled_frame()
    earlier = ledger(0, 2, frame['events'][:2])
    result = stop_ledger_result(collector, [earlier, frame])
    assert result['admissionLedgerComplete'] is True
    assert result['naturalDrainObserved'] is True
    assert result['activeTasksAborted'] is False
    assert result['rawActiveTasksAborted'] is True
    assert result['abortDuringControlEvents'] == 0
    assert result['postStopEventCounts'] == {'ABORTING': 0, 'ABORTED': 0, 'DEAD': 1, 'COMPLETED': 0}
    assert result['admissionStopMark'] == frame['stopMark']
    assert result['admissionTaskEvents'] == frame['events']
    assert result['admissionTaskEvents'][-1]['kind'] == 'DEAD'
    assert len(result['admissionSamples']) == 8


@pytest.mark.parametrize('boundary', ['missing', 'internal'])
def test_missing_or_internal_boundary_cannot_explain_away_cancellations(collector, boundary):
    frame = drained_then_cancelled_frame('INTERNAL')
    if boundary == 'missing':
        frame.pop('stopMark')
    result = stop_ledger_result(collector, [frame])
    assert result['admissionLedgerComplete'] is True
    assert result['activeTasksAborted'] is True
    assert result['naturalDrainObserved'] is False
    assert result['rawActiveTasksAborted'] is True
    assert result['abortDuringControlEvents'] == 1


@pytest.mark.parametrize('foreign', ['executionId', 'clockId', 'monotonicOriginNanos', 'embeddedIdentity'])
def test_foreign_stop_scope_cannot_explain_cancellations(collector, foreign):
    frame = drained_then_cancelled_frame()
    earlier = ledger(0, 2, frame['events'][:2])
    if foreign == 'monotonicOriginNanos':
        frame[foreign] += 1
    elif foreign == 'embeddedIdentity':
        frame['stopMark']['executionId'] = 'foreign'
    else:
        frame[foreign] = 'foreign'
    result = stop_ledger_result(collector, [earlier, frame])
    assert result['admissionLedgerComplete'] is False
    assert result['naturalDrainObserved'] is not True


@pytest.mark.parametrize('kind', ['COMPLETED', 'DEAD'])
def test_post_stop_crossing_cannot_be_claimed_as_natural_c_drain(collector, kind):
    frame = drained_then_cancelled_frame()
    frame['stopMark']['beforeSequence'] = 2
    frame['stopMark']['elapsedNanos'] = 12
    frame['events'][2]['kind'] = kind
    result = stop_ledger_result(collector, [frame])
    assert result['admissionLedgerComplete'] is True
    assert result['activeTasksAborted'] is False
    assert result['naturalDrainObserved'] is False
    assert result['postStopEventCounts'][kind] >= 1


def test_admission_after_stop_is_contradictory_even_when_task_later_completes(collector):
    frame = drained_then_cancelled_frame()
    frame['stopMark'].update(beforeSequence=1, elapsedNanos=11)
    result = stop_ledger_result(collector, [frame])
    assert result['admissionLedgerComplete'] is False
    assert result['naturalDrainObserved'] is not True


@pytest.mark.parametrize('kind', ['DEAD', 'ABORTED', 'ABORTING'])
def test_user_stop_never_hides_an_abort_during_control(collector, kind):
    events = [event(0, 'ADMITTED', 1, 0, 1, 3), event(1, 'ADMITTED', 2, 1, 2, 3),
              event(2, 'ADMITTED', 3, 2, 3, 3)]
    if kind == 'ABORTING':
        events += [event(3, 'ABORTING', 1, 3, 3, 1), event(4, 'ABORTED', 1, 3, 2, 1)]
    elif kind == 'ABORTED':
        events += [event(3, 'ABORTING', 1, 3, 3, 1), event(4, 'ABORTED', 1, 3, 2, 1)]
    else:
        events += [event(3, 'DEAD', 1, 3, 2, 1)]
    seq = len(events)
    events += [event(seq, 'COMPLETED', 2, 2, 1, 1), event(seq + 1, 'DEAD', 3, 1, 0, 1)]
    frame = ledger(0, len(events), events, True)
    # ABORTING is before stop even when its matching terminal ABORTED is after stop.
    boundary = 4 if kind == 'ABORTING' else seq + 1
    frame['stopMark'] = {'beforeSequence': boundary, 'elapsedNanos': boundary + 10, 'cause': 'USER_REQUEST'}
    result = stop_ledger_result(collector, [frame])
    assert result['admissionLedgerComplete'] is True
    assert result['activeTasksAborted'] is True
    assert result['naturalDrainObserved'] is False
    assert result['abortDuringControlEvents'] > 0


@pytest.mark.parametrize('mutation', ['replace', 'disappear', 'retroactive', 'afterFinalized',
                                     'beforeSequence', 'timeBefore', 'timeAfter', 'unknownCause', 'boolSequence'])
def test_stop_boundary_must_be_single_immutable_and_ordered_in_the_cc_clock(collector, mutation):
    frame = drained_then_cancelled_frame()
    earlier = ledger(0, 3, frame['events'][:3])
    earlier['stopMark'] = dict(frame['stopMark'])
    if mutation == 'replace':
        frame['stopMark']['cause'] = 'INTERNAL'
    elif mutation == 'disappear':
        frame.pop('stopMark')
    elif mutation == 'retroactive':
        earlier.pop('stopMark')
        frame['stopMark'].update(beforeSequence=2, elapsedNanos=12)
    elif mutation == 'afterFinalized':
        earlier = ledger(0, 0, [], True)
        frame = ledger(0, 0, [], True)
        frame['stopMark'] = {'elapsedNanos': 0, 'beforeSequence': 0, 'cause': 'USER_REQUEST'}
    elif mutation == 'beforeSequence':
        frame['stopMark']['beforeSequence'] = 5
        earlier.pop('stopMark')
    elif mutation == 'timeBefore':
        frame['stopMark']['elapsedNanos'] = 11
        earlier.pop('stopMark')
    elif mutation == 'timeAfter':
        frame['stopMark']['elapsedNanos'] = 14
        earlier.pop('stopMark')
    elif mutation == 'unknownCause':
        frame['stopMark']['cause'] = 'HORIZON_GUESSED_FROM_RUNNER_CLOCK'
        earlier.pop('stopMark')
    elif mutation == 'boolSequence':
        frame['stopMark']['beforeSequence'] = True
        earlier.pop('stopMark')
    result = stop_ledger_result(collector, [earlier, frame])
    assert result['admissionLedgerComplete'] is False
    assert result['naturalDrainObserved'] is not True
