"""Independent fresh Kafka observations; synthetic clocks never become CC clocks."""
import copy
import importlib.util
import json
from pathlib import Path

import pytest


@pytest.fixture
def observer():
    spec = importlib.util.spec_from_file_location('fast_observer', Path(__file__).with_name('fast_recovery_observer.py'))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize('bad', ['0', '-1', '64', '129', '1.5', 'True', ''])
def test_output_budget_cli_rejects_undeclared_or_malformed_choices(observer, bad, capsys, tmp_path):
    arguments = ['--cc-url', 'http://127.0.0.1:1/recovery_control', '--bootstrap', 'FAKE_KAFKA',
                 '--java', 'fake-java', '--classpath', 'fake-libs', '--output', str(tmp_path),
                 '--origin', '0', '--clock-id', 'fake:collector', '--max-output-mib', bad]
    with pytest.raises(SystemExit) as exited:
        observer.main(arguments)
    assert exited.value.code == 2
    error = capsys.readouterr().err
    assert '--max-output-mib' in error
    assert 'invalid choice' in error or 'invalid int value' in error


def control(generation=1, rate=1000):
    return {'coordinatedControl': {'schemaVersion': 2, 'executionId': 'execution', 'phase': 'OBSERVING',
        'applied': {'rateBytesPerSecond': rate, 'concurrency': 1}, 'activeMovements': 1,
        'lastAction': {'executionId': 'execution', 'actionGeneration': generation, 'status': 'CONFIRMED',
            'target': {'rateBytesPerSecond': rate, 'concurrency': 1}, 'brokerStatuses': {'1': 'CONFIRMED', '2': 'CONFIRMED'}}},
        'coordinatedTaskEvents': {'schemaVersion': 1, 'executionId': 'execution', 'clockId': 'execution:coordinated',
            'monotonicOriginNanos': 900, 'firstRetainedSequence': 0, 'nextSequence': 1, 'droppedEvents': 0,
            'truncated': False, 'currentManagerC': 1, 'currentConfirmedAdmissionC': 1, 'events': [
                {'sequence': 0, 'kind': 'ADMITTED', 'taskId': 7, 'topic': 'data', 'partition': 0,
                 'sourceBroker': 1, 'targetBrokers': [2], 'activeBefore': 0, 'activeAfter': 1}]}}


def sample(sequence=1, generation=1, rate=1000, backlog=100000):
    start = sequence * 250_000_000
    doc = control(generation, rate)
    return {'schemaVersion': 1, 'provenance': 'INDEPENDENT_KAFKA_ADMIN', 'observerClockId': 'lab:collector',
        'sequence': sequence, 'times': {'controlBeforeStartNanos': start, 'controlBeforeEndNanos': start + 1_000_000,
            'kafkaStartNanos': start + 2_000_000, 'kafkaEndNanos': start + 3_000_000,
            'controlAfterStartNanos': start + 4_000_000, 'controlAfterEndNanos': start + 5_000_000},
        'controlBefore': doc, 'controlAfter': copy.deepcopy(doc),
        'kafka': {'schemaVersion': 1, 'requestId': sequence, 'complete': True, 'errors': [],
            'brokerConfigs': {str(b): {'leaderRate': rate, 'followerRate': rate,
                'leaderSource': 'DYNAMIC_BROKER_CONFIG', 'followerSource': 'DYNAMIC_BROKER_CONFIG'} for b in (1, 2)},
            'replicas': [{'brokerId': 1, 'topic': 'data', 'partition': 0, 'sizeBytes': 1000000, 'present': True},
                {'brokerId': 2, 'topic': 'data', 'partition': 0, 'sizeBytes': 1000000-backlog, 'present': True}]}}


def actions():
    return [{'executionId': 'execution', 'actionGeneration': 2, 'coordinate': 'RATE', 'status': 'CONFIRMED',
        'confirmedElapsedNanos': 10**12, 'before': {'rateBytesPerSecond': 1000, 'concurrency': 1},
        'target': {'rateBytesPerSecond': 2000, 'concurrency': 1}, 'brokerStatuses': {'1': 'CONFIRMED', '2': 'CONFIRMED'}}]


def short_step():
    return [sample(i, 1, 1000, 100000-i*250) for i in range(1, 6)] + [
        sample(i, 2, 2000, 98750-(i-5)*500) for i in range(6, 11)]


def test_short_step_has_real_three_before_and_three_after_without_clock_relabeling(observer):
    result = observer.observations(short_step(), actions(), 'execution', 'lab:collector')
    assert len(result['effects']) == 1
    effect = result['effects'][0]
    assert effect['clockDomain'] == 'COLLECTOR'
    assert effect['kind'] == 'ACTIVE_REPLICA_BACKLOG_CHANGE'
    assert len(effect['beforeSamples']) == len(effect['afterSamples']) == 3
    assert effect['beforeValue'] == 1000
    assert effect['afterValue'] == 2000
    assert observer.valid_effect(effect, actions()[0])
    assert result['readbacks'][-1]['verified'] is True
    # CC elapsed is deliberately unrelated to this observer's monotonic clock.
    assert effect['confirmationBracket']['upperElapsedNanos'] < actions()[0]['confirmedElapsedNanos']


@pytest.mark.parametrize('bad', ['generation-crossing', 'foreign-execution', 'applying', 'missing-broker',
    'inherited-default', 'unequal-rates', 'manager-disagrees', 'helper-id', 'missing-replica', 'missing-source',
    'negative-size', 'failed-query', 'clock-order', 'duplicate-replica', 'ledger-gap', 'active-count', 'task-change'])
def test_independent_sample_rejects_stale_inconsistent_or_incomplete_facts(observer, bad):
    value = sample()
    if bad == 'generation-crossing': value['controlAfter']['coordinatedControl']['lastAction']['actionGeneration'] = 2
    if bad == 'foreign-execution': value['controlAfter']['coordinatedControl']['executionId'] = 'other'
    if bad == 'applying': value['controlBefore']['coordinatedControl']['lastAction']['status'] = 'APPLYING'
    if bad == 'missing-broker': value['kafka']['brokerConfigs'].pop('2')
    if bad == 'inherited-default': value['kafka']['brokerConfigs']['1']['leaderSource'] = 'DEFAULT_CONFIG'
    if bad == 'unequal-rates': value['kafka']['brokerConfigs']['1']['followerRate'] += 1
    if bad == 'manager-disagrees': value['controlAfter']['coordinatedTaskEvents']['currentManagerC'] = 2
    if bad == 'helper-id': value['kafka']['requestId'] = 19
    if bad == 'missing-replica': value['kafka']['replicas'].pop()
    if bad == 'missing-source': value['kafka']['replicas'][0].update(present=False, sizeBytes=0)
    if bad == 'negative-size': value['kafka']['replicas'][1]['sizeBytes'] = -1
    if bad == 'failed-query': value['kafka']['complete'] = False
    if bad == 'clock-order': value['times']['kafkaEndNanos'] = value['times']['kafkaStartNanos'] - 1
    if bad == 'duplicate-replica': value['kafka']['replicas'].append(value['kafka']['replicas'][0])
    if bad == 'ledger-gap': value['controlAfter']['coordinatedTaskEvents']['firstRetainedSequence'] = 1
    if bad == 'active-count': value['controlBefore']['coordinatedControl']['activeMovements'] = 2
    if bad == 'task-change': value['controlAfter']['coordinatedTaskEvents']['events'][0]['taskId'] = 8
    with pytest.raises(ValueError):
        observer.validated_sample(value, 'lab:collector')


def test_missing_target_is_zero_only_after_successful_real_log_directory_read(observer):
    value = sample()
    value['kafka']['replicas'][1].update(present=False, sizeBytes=0)
    assert observer.validated_sample(value, 'lab:collector')['remainingBytes'] == 1000000


@pytest.mark.parametrize('bad', ['reused-sequence', 'clock-regression', 'only-two-after', 'same-progress',
    'group-change', 'sample-crosses-action', 'foreign-clock'])
def test_effect_requires_fresh_compatible_intervals_and_real_change(observer, bad):
    values = short_step()
    if bad == 'reused-sequence':
        values[5:] = [copy.deepcopy(values[5]) for _ in values[5:]]
    if bad == 'clock-regression': values[-1]['times'] = copy.deepcopy(values[0]['times'])
    if bad == 'only-two-after': values = values[:8]
    if bad == 'same-progress':
        for value in values[5:]: value['kafka']['replicas'][1]['sizeBytes'] = 1000000-(100000-value['sequence']*250)
    if bad == 'group-change':
        for value in values[5:]:
            for key in ('controlBefore', 'controlAfter'): value[key]['coordinatedTaskEvents']['events'][0]['taskId'] = 8
    if bad == 'sample-crosses-action':
        for value in values[5:]: value['controlBefore'] = control(1, 1000)
    if bad == 'foreign-clock':
        for value in values[5:]: value['observerClockId'] = 'foreign'
    assert observer.observations(values, actions(), 'execution', 'lab:collector')['effects'] == []


@pytest.mark.parametrize('bad', ['one-sample', 'wrong-median', 'cross-boundary', 'wrong-generation', 'wrong-clock', 'fabricated-progress'])
def test_checker_validates_new_clock_proof_instead_of_trusting_a_measured_flag(observer, bad):
    effect = observer.observations(short_step(), actions(), 'execution', 'lab:collector')['effects'][0]
    if bad == 'one-sample': effect['afterSamples'] = effect['afterSamples'][:1]
    if bad == 'wrong-median': effect['afterValue'] += 1
    if bad == 'cross-boundary': effect['confirmationBracket']['upperElapsedNanos'] = effect['afterSamples'][-1]['queryEndElapsedNanos']
    if bad == 'wrong-generation': effect['afterSamples'][0]['actionGeneration'] = 1
    if bad == 'wrong-clock': effect['afterSamples'][0]['observerClockId'] = 'another'
    if bad == 'fabricated-progress': effect['afterSamples'][0]['netBytesPerSecond'] += 999
    assert not observer.valid_effect(effect, actions()[0])


def test_observer_records_crossing_generation_as_actions_but_not_verified_readback(observer):
    values = short_step()
    values[5]['controlBefore'] = control(1, 1000)
    result = observer.observations(values, actions(), 'execution', 'lab:collector')
    assert all(r['actionGeneration'] != 2 or r['sequence'] != 6 for r in result['readbacks'])
    assert {r['body']['coordinatedControl']['lastAction']['actionGeneration'] for r in
        observer.control_rows(values, 'execution', 'lab:collector')} == {1, 2}


def load_script(name):
    spec = importlib.util.spec_from_file_location(name.replace('-', '_'), Path(__file__).with_name(name+'.py'))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def archived_independent_run(directory):
    context = {'environment': 'REAL_KAFKA', 'composeProject': 'lab', 'observerClockId': 'lab:collector'}
    documents = {'execution-context.json': context, 'accepted.json': {'id': 'experiment'},
        'experiment.json': {'id': 'experiment', 'spec': {'schemaVersion': 2}}}
    for name, value in documents.items(): (directory/name).write_text(json.dumps(value))
    (directory/'events.log').write_text(json.dumps({'source': 'cruise-control', 'severity': 'INFO',
        'message': 'RECOVERY_REQUEST_ACCEPTED execution'})+'\n')
    values = short_step()
    for value in values:
        for side in ('controlBefore', 'controlAfter'):
            action = value[side]['coordinatedControl']['lastAction']
            if action['actionGeneration'] == 2:
                value[side]['coordinatedControl']['lastAction'] = copy.deepcopy(actions()[0])
            else: action.update(coordinate='FALLBACK', before=None, confirmedElapsedNanos=1)
    (directory/'independent-kafka-samples.jsonl').write_text(''.join(json.dumps(v)+'\n' for v in values))
    receipt = {'schemaVersion': 1, 'provenance': 'INDEPENDENT_KAFKA_ADMIN', 'observerClockId': 'lab:collector',
        'passed': True, 'helperClosed': True, 'helperExitCode': 0, 'stopRequested': True, 'samples': len(values)}
    (directory/'observer-summary.json').write_text(json.dumps(receipt))


def test_collector_captures_fast_actions_without_reordering_the_old_cc_progress_ledger(tmp_path):
    archived_independent_run(tmp_path)
    collector, checker = load_script('coordinated-collect'), load_script('coordinated-check')
    evidence = collector.collect('rate-up-down', tmp_path)
    assert evidence['independentObserver']['healthy'] is True
    assert len(evidence['effects']) == 1
    assert checker._rate_effect(evidence, actions()[0])
    assert evidence['admissionLedgerComplete'] is False  # no fabricated ledger from external samples
    checker._verify_independent_sources(evidence, tmp_path)


@pytest.mark.parametrize('bad', ['control-none', 'action-none', 'ledger-none', 'not-an-object'])
def test_initial_unpublished_control_is_expected_unavailability(observer, bad):
    value = control()
    if bad == 'control-none': value['coordinatedControl'] = None
    if bad == 'action-none': value['coordinatedControl']['lastAction'] = None
    if bad == 'ledger-none': value['coordinatedTaskEvents'] = None
    if bad == 'not-an-object': value = None
    with pytest.raises(ValueError): observer.control_state(value)


@pytest.mark.parametrize('half', ['before', 'after', 'wide'])
def test_successful_control_half_preserves_action_even_without_a_usable_kafka_interval(observer, half):
    value = sample(1, 2, 2000)
    if half == 'before':
        value.pop('controlAfter')
        value['times'].pop('controlAfterEndNanos')
    if half == 'after':
        value.pop('controlBefore')
        value['times'].pop('controlBeforeEndNanos')
    if half == 'wide':
        for key in ('kafkaEndNanos', 'controlAfterStartNanos', 'controlAfterEndNanos'):
            value['times'][key] += 2_100_000_000
    history = observer.control_rows([value], 'execution', 'lab:collector')
    assert history
    assert all(r['body']['coordinatedControl']['lastAction']['actionGeneration'] == 2 for r in history)
    with pytest.raises(ValueError): observer.validated_sample(value, 'lab:collector')


def test_slow_but_ordered_query_is_unknown_not_a_clock_regression(observer):
    values = short_step()
    wide = sample(11, 2, 2000)
    for key in ('kafkaEndNanos', 'controlAfterStartNanos', 'controlAfterEndNanos'):
        wide['times'][key] += 2_100_000_000
    result = observer.observations(values+[wide], actions(), 'execution', 'lab:collector')
    assert result['fatal'] is None
    assert result['invalidSamples'] == 1
    assert len(result['effects']) == 1
    assert len(result['readbacks']) == len(values)


def test_real_clock_regression_in_a_partial_frame_is_still_fatal(observer):
    values = short_step()
    partial = sample(11, 2, 2000)
    partial['times'] = {key: value for key, value in sample(1)['times'].items() if key.startswith('controlBefore')}
    partial.pop('controlAfter')
    result = observer.observations(values+[partial], actions(), 'execution', 'lab:collector')
    assert result['fatal'] == 'OBSERVER_CLOCK_INVALID'
    assert result['readbacks'] == result['effects'] == []


def test_unknown_missing_action_generation_cannot_be_hidden_by_a_consistent_manifest(tmp_path):
    archived_independent_run(tmp_path)
    path = tmp_path/'independent-kafka-samples.jsonl'
    values = [json.loads(line) for line in path.read_text().splitlines()]
    for value in values:
        for side in ('controlBefore', 'controlAfter'):
            action = value[side]['coordinatedControl']['lastAction']
            if action['actionGeneration'] == 2: action['actionGeneration'] = 3
    path.write_text(''.join(json.dumps(v)+'\n' for v in values))
    collector, checker = load_script('coordinated-collect'), load_script('coordinated-check')
    evidence = collector.collect('rate-up-down', tmp_path)
    with pytest.raises(ValueError, match='generation'):
        checker._verify_independent_sources(evidence, tmp_path)


@pytest.mark.parametrize('bad', ['effect', 'readback', 'receipt', 'raw-hash-missing', 'omitted-action', 'changed-action'])
def test_checker_rederives_external_proof_from_hashed_original_measurements(tmp_path, bad):
    archived_independent_run(tmp_path)
    collector, checker = load_script('coordinated-collect'), load_script('coordinated-check')
    evidence = collector.collect('rate-up-down', tmp_path)
    if bad == 'effect': evidence['effects'][0]['afterValue'] += 1
    if bad == 'readback': evidence['readbacks'][0]['verified'] = False
    if bad == 'receipt':
        receipt = json.loads((tmp_path/'observer-summary.json').read_text())
        receipt['helperClosed'] = False
        (tmp_path/'observer-summary.json').write_text(json.dumps(receipt))
    if bad == 'raw-hash-missing':
        evidence['rawSources'] = [r for r in evidence['rawSources'] if r['path'] != 'independent-kafka-samples.jsonl']
    if bad == 'omitted-action':
        evidence['actions'] = [a for a in evidence['actions'] if a['actionGeneration'] != 2]
        evidence['effects'] = []
    if bad == 'changed-action': evidence['actions'][0]['reason'] = 'invented'
    with pytest.raises(ValueError): checker._verify_independent_sources(evidence, tmp_path)
