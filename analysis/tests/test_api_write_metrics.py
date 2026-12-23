import copy
import json
from pathlib import Path
import shutil

import pytest

from analysis.coordinated_metrics import analyze_run, api_write_telemetry, metrics_table, pending_measurements
from analysis.acceptance_actions import analyze_actions


def counters(attempts=1, resources=5, operations=10, sync=0, completed=1, failed=0):
    return dict(invocationAttempts=attempts, resourceOperations=resources, configOperations=operations,
                synchronousFailures=sync, asyncCompletedBatches=completed, asyncFailedBatches=failed)


def sample(elapsed, writes, phase='TRACKING', execution='exec'):
    return dict(runnerElapsedNanos=elapsed, controlStatus=dict(executionId=execution,
                phase=phase, configWrites=writes))


def final_artifact(writes, *, runner='run', execution='exec'):
    return dict(schemaVersion=1,runnerExperimentId=runner,executionId=execution,
                controlStatus=dict(schemaVersion=2,executionId=execution,phase='STOPPED',applied=None,configWrites=writes),
                interpretation='POST_CLEANUP_CONTROL_DIAGNOSTIC_NOT_MEASUREMENT_SAMPLE')


def test_old_absent_telemetry_is_unknown_not_zero_or_action_count():
    events=[dict(action=dict(executionId='exec',actionGeneration=n,status='CONFIRMED')) for n in range(5)]
    result=api_write_telemetry([sample(0,None)],events=events)
    assert result['value'] is None and result['status']=='NOT_INSTRUMENTED'
    assert pending_measurements(result)['apiWriteCount']['value'] is None


def test_genuine_zero_is_final_zero_and_cannot_turn_into_number_of_c_actions():
    events=[dict(action=dict(executionId='exec',coordinate='CONCURRENCY')) for _ in range(5)]
    result=api_write_telemetry([sample(0,counters(0,0,0,completed=0),'STOPPED')],events=events)
    assert result['value']==result['finalCount']==0 and result['status']=='MEASURED_FINAL'
    assert result['countIsLowerBound'] is False


def test_one_batch_is_one_invocation_not_five_resources_or_ten_config_ops():
    result=api_write_telemetry([sample(0,counters(),'STOPPED')])
    assert result['value']==1 and result['counters']['resourceOperations']==5
    assert result['scope']=='API_INVOCATIONS_NOT_WIRE_RPC'


def test_cumulative_terminal_counter_includes_restore_instead_of_poll_deltas():
    rows=[sample(0,counters(3,5,10,completed=3)),sample(1,counters(5,9,18,completed=5),'STOPPED')]
    result=api_write_telemetry(rows)
    assert result['value']==result['finalCount']==5
    assert result['readoutCoverage']['tailObserved'] is True


@pytest.mark.parametrize('tail',[dict(runnerElapsedNanos=1,controlStatus=None),sample(1,None,'STOPPED')])
def test_missing_tail_does_not_promote_earlier_stopped_snapshot_to_final_total(tail):
    result=api_write_telemetry([sample(0,counters(),'STOPPED'),tail])
    assert result['value']==1 and result['finalCount'] is None
    assert result['status']=='OBSERVED_PARTIAL' and result['countIsLowerBound'] is True
    assert 'TELEMETRY_TAIL_MISSING' in result['reasons']


def test_nonterminal_or_unsettled_outcomes_are_explicit_partial_observations():
    for row in (sample(0,counters()),sample(0,counters(2,5,10,completed=1),'STOPPED')):
        result=api_write_telemetry([row])
        assert result['status']=='OBSERVED_PARTIAL' and result['finalCount'] is None


def test_counter_regression_and_foreign_execution_are_rejected_not_summed():
    for rows in ([sample(0,counters(2,5,10,completed=2)),sample(1,counters())],
                 [sample(0,counters()),sample(1,counters(),execution='foreign')]):
        with pytest.raises(ValueError):api_write_telemetry(rows)
    with pytest.raises(ValueError,match='execution'):
        api_write_telemetry([sample(0,counters())],expected_execution_id='other')
    with pytest.raises(ValueError,match='execution'):
        api_write_telemetry([sample(0,counters())],events=[dict(executionId='foreign')])


@pytest.mark.parametrize('bad', [dict(counters(),invocationAttempts=True),dict(counters(),invocationAttempts=-1),
    dict(counters(),resourceOperations=0),dict(counters(),configOperations=4),
    dict(counters(),synchronousFailures=1),dict(counters(),asyncFailedBatches=1),
    dict(counters(),invocationAttempts=0),dict(counters(),asyncCompletedBatches=None),
    {'invocationAttempts':1},dict(counters(),invocationAttempts='1')])
def test_malformed_counter_shapes_are_rejected(bad):
    with pytest.raises(ValueError):api_write_telemetry([sample(0,bad)])


def test_counter_outcome_growth_is_allowed_after_attempt_count_stays_constant():
    before=counters(1,5,10,completed=0)
    after=counters(1,5,10,completed=0,failed=1)
    result=api_write_telemetry([sample(0,before),sample(1,after,'STOPPED')])
    assert result['status']=='MEASURED_FINAL' and result['counters']['asyncFailedBatches']==1


@pytest.mark.parametrize('later',[counters(2,5,10,completed=1), counters(1,6,12), counters(2,6,10,completed=1)])
def test_impossible_resource_operation_deltas_are_rejected(later):
    with pytest.raises(ValueError,match='increments'):
        api_write_telemetry([sample(0,counters()),sample(1,later)])


def test_new_invocations_after_stopped_are_rejected_but_late_outcomes_can_settle():
    with pytest.raises(ValueError,match='after STOPPED'):
        api_write_telemetry([sample(0,counters(),'STOPPED'),sample(1,counters(2,6,12,completed=2),'STOPPED')])
    result=api_write_telemetry([sample(0,counters(completed=0),'STOPPED'),sample(1,counters(),'STOPPED')])
    assert result['status']=='MEASURED_FINAL'


def test_sample_time_order_is_required_and_no_input_is_mutated():
    rows=[sample(0,counters()),sample(1,counters(),'STOPPED')];before=copy.deepcopy(rows)
    api_write_telemetry(rows);assert rows==before
    with pytest.raises(ValueError):api_write_telemetry([rows[1],rows[0]])


def test_real_run_analyzer_and_csv_expose_count_status_and_execution_binding(tmp_path):
    run=tmp_path/'run';shutil.copytree(Path(__file__).resolve().parents[2]/'docs/experiments/coordinated-v2/example-result',run)
    path=run/'metrics-v2.jsonl';rows=[json.loads(line) for line in path.read_text().splitlines()]
    rows[-1]['controlStatus'].update(configWrites=counters(3,5,10,completed=3),phase='STOPPED')
    path.write_text(''.join(json.dumps(row)+'\n' for row in rows))
    report=analyze_run(run);assert report['apiWriteCount']==3
    assert report['apiWriteTelemetry']['status']=='MEASURED_FINAL'
    assert report['pendingMeasurements']['apiWriteCount']['status']=='MEASURED_FINAL'
    row=metrics_table(dict(schemaVersion=2,runs=[report]))[0]
    assert row['apiWriteCount']==3 and row['apiWriteFinalCount']==3
    assert row['apiWriteCountStatus']=='MEASURED_FINAL'
    assert row['apiWriteExecutionId']=='example-execution'


def test_acceptance_analyzer_optional_samples_preserve_old_api_and_bind_execution():
    evidence=dict(executionId='exec',case='rate-up-down',effects=[],admissionTaskEvents=[])
    assert analyze_actions(evidence,[])['apiWriteTelemetry']['status']=='NOT_INSTRUMENTED'
    report=analyze_actions(evidence,[],[sample(0,counters(),'STOPPED')])
    assert report['apiWriteCount']==1 and report['metrics']['apiWriteCount']['status']=='MEASURED_FINAL'
    with pytest.raises(ValueError):analyze_actions(evidence,[],[sample(0,counters(),execution='other')])


def test_post_cleanup_final_artifact_includes_restore_without_a_fake_measurement_timestamp():
    final=final_artifact(counters(3,7,14,completed=3))
    result=api_write_telemetry([sample(0,counters())],final_readout=final,expected_runner_experiment_id='run')
    assert result['status']=='MEASURED_FINAL' and result['finalCount']==3
    assert result['lastReadoutSource']=='FINAL_CONTROL_STATUS_ARTIFACT'
    assert result['lastObservationRunnerElapsedNanos'] is None
    assert result['readoutCoverage']['totalSamples']==result['readoutCoverage']['instrumentedSamples']==1


def test_final_artifact_without_counter_never_promotes_older_values_to_a_lifecycle_total():
    result=api_write_telemetry([sample(0,counters())],final_readout=final_artifact(None),expected_runner_experiment_id='run')
    assert result['status']=='OBSERVED_PARTIAL' and result['finalCount'] is None
    assert result['readoutCoverage']['finalArtifactPresent'] is True
    assert result['readoutCoverage']['finalArtifactInstrumented'] is False
    absent=api_write_telemetry([],final_readout=final_artifact(None),expected_runner_experiment_id='run')
    assert absent['status']=='NOT_INSTRUMENTED' and absent['value'] is None


@pytest.mark.parametrize('bad',[dict(final_artifact(counters()),runnerExperimentId='other'),
    dict(final_artifact(counters()),executionId='other'),dict(final_artifact(counters()),schemaVersion=2),
    dict(final_artifact(counters()),controlStatus=dict(schemaVersion=2,executionId='exec',phase='STOPPING',applied=None,configWrites=counters())),
    final_artifact(counters(2,5,10,completed=1))])
def test_foreign_malformed_or_unsettled_final_artifacts_are_rejected(bad):
    with pytest.raises(ValueError):
        api_write_telemetry([sample(0,counters())],final_readout=bad,expected_runner_experiment_id='run')


def test_run_final_artifact_never_extends_measurement_horizon_coverage_or_requests(tmp_path):
    run=tmp_path/'run';shutil.copytree(Path(__file__).resolve().parents[2]/'docs/experiments/coordinated-v2/example-result',run)
    before=analyze_run(run);artifact=final_artifact(counters(),runner=before['experimentId'],execution='example-execution')
    (run/'control-status-final.json').write_text(json.dumps(artifact))
    after=analyze_run(run)
    assert after['apiWriteTelemetry']['status']=='MEASURED_FINAL' and after['apiWriteCount']==1
    assert after['trace']==before['trace'] and after['measurement']==before['measurement'] and after['requests']==before['requests']
    assert metrics_table(dict(schemaVersion=2,runs=[after]))[0]['apiWriteReadoutSource']=='FINAL_CONTROL_STATUS_ARTIFACT'
