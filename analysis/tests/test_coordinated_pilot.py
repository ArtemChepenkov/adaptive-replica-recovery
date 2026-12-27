import math
import copy
import json
from pathlib import Path
import hashlib

import pytest

from analysis.coordinated_pilot import (effect_delay, pilot_actions, progress_observations,
    rate_effects, admission_ledger, concurrency_effects, source_quality, copy_duration, analyze_evidence, main)
from analysis.coordinated_pilot import _resource_audit, _input_binding


def test_confirmation_is_not_effect():
    samples = [(2, 1.0), (4, 1.0), (6, 2.0), (8, 2.0)]
    assert effect_delay(samples, 2, 1.0, 2.0, tolerance=.1) == 4


def test_one_target_observation_does_not_confirm_effect():
    assert effect_delay([(2, 1), (6, 2)], 2, 1, 2, .1) is None
    assert effect_delay([(2, 1), (4, 1)], 2, 1, 2, .1) is None
    assert effect_delay([], 2, 1, 2, .1) is None


def test_observations_before_confirmation_cannot_form_a_pair():
    assert effect_delay([(0, 2), (1, 2), (2, 1), (6, 2)], 2, 1, 2, .1) is None
    assert effect_delay([(1, 2), (2, 2), (3, 2)], 2, 1, 2, .1) == 0


def test_explicitly_missing_confirmation_does_not_become_zero_delay():
    assert effect_delay([(2, 2), (4, 2)], None, 1, 2, .1) is None


def test_unknown_or_out_of_band_sample_breaks_consecutive_pair():
    samples = [(2, 2), (3, None), (4, 2), (5, 1), (6, 2), (7, 2)]
    assert effect_delay(samples, 2, 1, 2, .1) == 4


def test_relative_tolerance_is_inclusive_and_supports_decrease():
    assert effect_delay([(6, 1.8), (8, 2.2)], 2, 1, 2, .1) == 4
    assert effect_delay([(2, 4), (6, 2.1), (8, 1.9)], 2, 4, 2, .1) == 4


def test_baseline_already_in_target_band_is_not_identifiable():
    assert effect_delay([(2, 2), (4, 2)], 2, 2, 2, .1) is None
    assert effect_delay([(2, 2), (4, 2)], 2, 1.8, 2, .1) is None


def test_zero_is_a_measurement_and_not_a_missing_value():
    assert effect_delay([(2, 0), (4, 0)], 2, 1, 0, .1) == 0
    assert effect_delay([(2, 0), (4, 0)], 2, 0, 0, .1) is None


def test_explicit_gap_bound_prevents_pairing_distant_samples():
    samples = [(2, 1), (6, 2), (10, 2), (12, 2)]
    assert effect_delay(samples, 2, 1, 2, .1, max_gap_s=2) == 8
    assert effect_delay(samples[:3], 2, 1, 2, .1, max_gap_s=2) is None


def test_negative_net_progress_is_preserved_as_outside_positive_target_band():
    assert effect_delay([(2, -.5), (4, -.1), (6, 2), (8, 2)], 2, 1, 2, .1) == 4


@pytest.mark.parametrize('samples', [
    [(2, 2), (2, 2)], [(4, 2), (2, 2)], [(-1, 2)],
    [(math.nan, 2)], [(math.inf, 2)], [(True, 2)],
    [(2, math.nan)], [(2, math.inf)], [(2, True)],
    [(2, 2), (4, 2), (3, 2)],
])
def test_invalid_observations_rejected_even_after_an_earlier_effect(samples):
    with pytest.raises(ValueError):
        effect_delay(samples, 2, 1, 2, .1)


@pytest.mark.parametrize(('field', 'value'), [
    ('confirmed_s', -1), ('confirmed_s', math.nan), ('confirmed_s', math.inf),
    ('baseline', -1), ('baseline', math.nan), ('baseline', True),
    ('target', -1), ('target', math.inf), ('target', '2'),
    ('tolerance', -.1), ('tolerance', math.nan), ('tolerance', False),
    ('max_gap_s', 0), ('max_gap_s', -1), ('max_gap_s', math.inf),
])
def test_invalid_bounds_rejected(field, value):
    arguments = dict(confirmed_s=2, baseline=1, target=2, tolerance=.1)
    arguments[field] = value
    with pytest.raises(ValueError):
        effect_delay([(2, 2), (4, 2)], **arguments)


def pilot_protocol():
    return dict(schemaVersion=1, revision='manual-test', scope='ACTUATOR_PILOT_NOT_ADAPTIVE_EFFICACY',
        stepHoldSeconds=30, rateStepsMiBps=[1, 2, 4, 1], concurrencySteps=[1, 2, 3, 1],
        fixedConcurrencyForRate=2, fixedRateMiBpsForConcurrency=1,
        effect=dict(relativeTolerance=.2, consecutiveSamples=2, maxSampleGapSeconds=2,
                    minBaselineSamples=3, progressWindowSeconds=4, progressSampleSeconds=1),
        controlQuality=dict(coverageMinRatio=.95, maxUnknownGapSeconds=6, minHealthyInteriorSeconds=30,
            unknownAfterDrainMax=0, maxSchedulingBacklogRequests=1, maxConsecutiveBacklogSnapshots=1),
        cases={'no-recovery': dict(payloadMiB=192, resourceProfile='normal')})


def action_controls(case='r-step'):
    protocol = pilot_protocol()
    axis = 'RATE' if case == 'r-step' else 'CONCURRENCY'
    before, rows = None, []
    for index in range(4):
        target = dict(rateBytesPerSecond=(protocol['rateStepsMiBps'][index] if axis=='RATE' else 1)*1048576,
                      concurrency=2 if axis=='RATE' else protocol['concurrencySteps'][index])
        # Deliberately disjoint CC and collector clocks.
        at = (1000+31*index)*10**9
        action = dict(executionId='execution', actionGeneration=index+1, coordinate='FALLBACK' if index==0 else axis,
            reason=f'ACTUATOR_PILOT_{axis}_STEP_{index}', status='CONFIRMED', before=before, target=target,
            decidedElapsedNanos=at, applyStartedElapsedNanos=at+200_000_000, confirmedElapsedNanos=at+10**9,
            brokerStatuses={'1':'CONFIRMED', '2':'CONFIRMED'})
        rows.append(dict(observerElapsedNanos=(index+1)*10**9,body=dict(coordinatedControl=dict(
            schemaVersion=2,executionId='execution',qualityFlags=['ACTUATOR_PILOT'],lastAction=action,effects=[]))))
        before=target
    rows[-1]['body']['coordinatedControl']['effects']=[dict(outcome='ACTUATOR_PILOT_COMPLETE',observedElapsedNanos=1124*10**9)]
    return rows


def independent_sample(sequence, generation=1, rate=1048576, backlog=500000, task=7):
    start = sequence*10**9
    control = dict(coordinatedControl=dict(schemaVersion=2,executionId='execution',activeMovements=1,
        applied=dict(rateBytesPerSecond=rate,concurrency=2),lastAction=dict(executionId='execution',
        actionGeneration=generation,status='CONFIRMED',target=dict(rateBytesPerSecond=rate,concurrency=2),
        brokerStatuses={'1':'CONFIRMED','2':'CONFIRMED'})),coordinatedTaskEvents=dict(schemaVersion=1,
        executionId='execution',clockId='execution:coordinated',monotonicOriginNanos=999999999999,
        firstRetainedSequence=0,nextSequence=1,droppedEvents=0,truncated=False,
        currentManagerC=2,currentConfirmedAdmissionC=2,events=[dict(sequence=0,kind='ADMITTED',
        taskId=task,topic='data',partition=0,sourceBroker=1,targetBrokers=[2],activeBefore=0,activeAfter=1)]))
    return dict(schemaVersion=1,provenance='INDEPENDENT_KAFKA_ADMIN',observerClockId='collector',sequence=sequence,
        times=dict(controlBeforeStartNanos=start,controlBeforeEndNanos=start+10_000_000,
            kafkaStartNanos=start+20_000_000,kafkaEndNanos=start+30_000_000,
            controlAfterStartNanos=start+40_000_000,controlAfterEndNanos=start+50_000_000),
        controlBefore=control,controlAfter=copy.deepcopy(control),kafka=dict(schemaVersion=1,requestId=sequence,
            complete=True,errors=[],brokerConfigs={str(b):dict(leaderRate=rate,followerRate=rate,
                leaderSource='DYNAMIC_BROKER_CONFIG',followerSource='DYNAMIC_BROKER_CONFIG') for b in (1,2)},
            replicas=[dict(brokerId=1,topic='data',partition=0,sizeBytes=1000000,present=True),
                      dict(brokerId=2,topic='data',partition=0,sizeBytes=1000000-backlog,present=True)]))


def test_pilot_holds_use_cc_clock_and_need_final_completion_effect():
    controls=action_controls()
    result=pilot_actions('r-step',controls,[],pilot_protocol())
    assert result['reasons']==[] and result['completeElapsedNanos']==1124*10**9
    assert result['stages'][0]['decisionToConfirmed']['seconds']==1
    controls[-1]['body']['coordinatedControl']['effects']=[]
    assert 'LAST_STEP_HOLD_NOT_CONFIRMED_BY_CC_COMPLETION' in pilot_actions('r-step',controls,[],pilot_protocol())['reasons']


def test_short_hold_and_foreign_or_changed_target_do_not_pass():
    controls=action_controls()
    controls[1]['body']['coordinatedControl']['lastAction']['decidedElapsedNanos']-=10**9
    assert 'SCRIPTED_STEP_HOLD_TOO_SHORT' in pilot_actions('r-step',controls,[],pilot_protocol())['reasons']
    controls=action_controls()
    controls[2]['body']['coordinatedControl']['lastAction']['target']['concurrency']=3
    with pytest.raises(ValueError,match='target'):
        pilot_actions('r-step',controls,[],pilot_protocol())


def test_rate_response_is_net_progress_ratio_not_rate_limit_and_clocks_stay_separate():
    raw=[independent_sample(t,backlog=500000-t*1000) for t in range(1,20)]
    raw += [independent_sample(t,2,2097152,481000-(t-19)*2000) for t in range(20,36)]
    observed=progress_observations(raw,'execution','collector',pilot_protocol()['effect'])
    actions=[row['body']['coordinatedControl']['lastAction'] for row in action_controls()[:2]]
    response=rate_effects(actions,observed,pilot_protocol()['effect'])[0]
    assert response['status']=='OBSERVED_PROPORTIONAL_RESPONSE'
    assert response['cohortComparisons'][0]['baselineNetBytesPerSecond']==1000
    assert response['cohortComparisons'][0]['targetNetBytesPerSecond']==2000
    assert response['effectDelayIntervalSeconds']['lower']==pytest.approx(4.015)
    assert response['effectDelayIntervalSeconds']['upper']==pytest.approx(4.985)
    assert response['configReadbackDelayIntervalSeconds']['lower']==pytest.approx(.01)


def test_twelve_second_progress_requires_full_window_after_each_generation():
    definition=dict(pilot_protocol()['effect'],progressWindowSeconds=12)
    raw=[independent_sample(t,backlog=500000-t*1000) for t in range(1,18)]
    raw += [independent_sample(t,2,2097152,483000-(t-17)*2000) for t in range(18,36)]
    observed=progress_observations(raw,'execution','collector',definition)
    first=[point for point in observed['progress'] if point['actionGeneration']==1]
    second=[point for point in observed['progress'] if point['actionGeneration']==2]
    assert len(first)==5 and len(second)==6
    assert first[0]['elapsedSeconds']==pytest.approx(13.025)
    assert second[0]['elapsedSeconds']==pytest.approx(30.025)
    for points,expected in [(first,1000),(second,2000)]:
        assert all(point['elapsedSeconds']-point['windowStartSeconds']==pytest.approx(12) for point in points)
        assert all(point['netBytesPerSecond']==pytest.approx(expected) for point in points)
    assert observed['progressWindowSeconds']==12
    assert observed['interpretation']=='ACTIVE_REPLICA_BACKLOG_WINDOW_INCLUDES_OBSERVATION_LAG_NOT_EXACT_PHYSICAL_ONSET'


def test_changed_cohort_or_missing_config_never_proves_rate_response():
    raw=[independent_sample(t,backlog=500000-t*1000) for t in range(1,20)]
    raw += [independent_sample(t,2,2097152,481000-(t-19)*2000,task=8) for t in range(20,36)]
    actions=[row['body']['coordinatedControl']['lastAction'] for row in action_controls()[:2]]
    observed=progress_observations(raw,'execution','collector',pilot_protocol()['effect'])
    assert rate_effects(actions,observed,pilot_protocol()['effect'])[0]['status']=='UNKNOWN'
    for row in raw[19:]:row['kafka']['brokerConfigs']['1']['leaderSource']='DEFAULT_CONFIG'
    observed=progress_observations(raw,'execution','collector',pilot_protocol()['effect'])
    assert observed['invalidSamples']==16
    assert rate_effects(actions,observed,pilot_protocol()['effect'])[0]['status']=='UNKNOWN'


def test_repeated_independent_sequences_and_clock_regressions_reject_archive():
    raw=[independent_sample(1),independent_sample(1)]
    with pytest.raises(ValueError,match='sequence'):
        progress_observations(raw,'execution','collector',pilot_protocol()['effect'])
    raw=[independent_sample(2),independent_sample(3)]
    raw[1]['times']=copy.deepcopy(raw[0]['times'])
    with pytest.raises(ValueError,match='clock'):
        progress_observations(raw,'execution','collector',pilot_protocol()['effect'])


def ledger_events():
    def event(sequence,time,kind,task,before,after,cap):
        return dict(sequence=sequence,elapsedNanos=int(time*10**9),kind=kind,taskId=task,
                    activeBefore=before,activeAfter=after,actualManagerC=cap,confirmedAdmissionC=cap,effectiveAdmissionC=cap)
    return [event(0,1002,'ADMITTED',0,0,1,1),event(1,1032.5,'ADMITTED',1,1,2,2),
            event(2,1063.5,'ADMITTED',2,2,3,3),event(3,1099,'COMPLETED',0,3,2,1),
            event(4,1104,'COMPLETED',1,2,1,1),event(5,1105,'COMPLETED',2,1,0,1),
            event(6,1106,'ADMITTED',3,0,1,1)]


def test_concurrency_effect_is_new_extra_task_and_down_effect_is_natural_drain():
    actions=[row['body']['coordinatedControl']['lastAction'] for row in action_controls('c-step')]
    ledger=dict(events=ledger_events(),stopMark=None,complete=True,clockDomain='cc:execution')
    result=concurrency_effects(actions,ledger,1124*10**9)
    assert result[0]['additionalConcurrencyDelaySeconds']==.5
    assert result[1]['additionalConcurrencyDelaySeconds']==.5
    assert result[2]['naturalDrainDelaySeconds']==10
    assert result[2]['noAdmissionWhileAtOrAboveTarget'] is True


def test_missing_start_and_unfinished_drain_are_unknown_not_zero():
    actions=[row['body']['coordinatedControl']['lastAction'] for row in action_controls('c-step')]
    ledger=dict(events=ledger_events()[:3],stopMark=None,complete=True,clockDomain='cc:execution')
    result=concurrency_effects(actions,ledger,1124*10**9)
    assert result[2]['status']=='GATE_OBSERVED_DRAIN_CENSORED' and result[2]['naturalDrainDelaySeconds'] is None
    ledger['events']=[]
    result=concurrency_effects(actions,ledger,1124*10**9)
    assert result[0]['additionalConcurrencyDelaySeconds'] is None


def source_fixture():
    spec=dict(slo=dict(produceP99Ms=2500,maxErrorRate=.03),
              recovery=dict(control=dict(observation=dict(maxSnapshotAge='PT6S',sloWindow='PT15S',minSuccessfulSamples=100))),
              load=dict(schedule=[dict(duration='PT1M',requestsPerSecond=r) for r in (20,50,20)]))
    markers=[dict(sourceMarker=dict(kind=kind,loadSessionId='load',sourceInstanceId='source',sourceElapsedNanos=at*10**9))
             for kind,at in [('H_START',0),('PHASE_ACTIVATION',0),('H_END',180)]]
    rows=[]
    for t in range(0,181,2):
        rps=20 if t<60 or t>=120 else 50
        planned=20*min(t,60)+50*max(0,min(t-60,60))+20*max(0,t-120)
        rates=dict(planned=planned,actuallySubmitted=planned,completed=planned,successful=planned,
                   offeredRps=rps,submittedRps=rps,completedRps=rps,successfulRps=rps)
        body=dict(schemaVersion=2,loadSessionId='load',sourceInstanceId='source',snapshotSequence=t//2+1,
                  sourceElapsedNanos=t*10**9,controlHash='a'*64,qualityFlags=[],rates=rates,
                  slo=dict(completed=rps*15,successful=rps*15,errors=0,p99Ms=10))
        rows.append(dict(observerElapsedNanos=(t+500)*10**9,body=body))
    requests=dict(available=True,rawRecordsComplete=True,drainComplete=True,boundaryUncertain=True,
        completedInH=dict(completed=5400,successful=5400,errors=0),
        plannedInH=dict(planned=5400,submitted=5400,errors=0,notSubmitted=0,unknownAfterDrain=0))
    return rows,markers,spec,requests


def test_control_quality_preserves_partial_coverage_and_source_phase_clock():
    rows,markers,spec,requests=source_fixture()
    quality=pilot_protocol()['controlQuality']
    result=source_quality(rows[2:],markers,spec,quality,requests)
    assert result['status']=='CONTROL_HEALTHY_ON_OBSERVED_COVERAGE'
    assert result['admittedForActuatorPilot'] is True and result['fullHSloSatisfied'] is None
    assert result['integration']['missing_seconds']==4
    assert result['maximumUnknownGapSeconds']==4
    assert [phase['longestKnownHealthyInteriorSeconds'] for phase in result['phases']]==[45,45,45]
    assert result['clockDomain']=='source:load/source'


def archive_source_fixture():
    rows,markers,spec,requests=source_fixture()
    for row in rows:row['body']['snapshotSequence']-=1
    archive=[row['body'] for row in rows]
    return rows,archive,markers,spec,requests


def test_published_archive_recovers_retrospective_coverage_without_erasing_collector_gap():
    rows,archive,markers,spec,requests=archive_source_fixture();sparse=rows[::10]
    quality=pilot_protocol()['controlQuality']
    online=source_quality(sparse,markers,spec,quality,requests)
    retrospective=source_quality(sparse,markers,spec,quality,requests,archive_snapshots=archive,
        evaluation_bounds={'startElapsedNanos':0,'endElapsedNanos':180*10**9})
    assert online['integration']['missing_seconds']>0
    assert retrospective['integration']['missing_seconds']==0
    assert retrospective['horizonScope']=='RETROSPECTIVE_PUBLISHED_SOURCE_ARCHIVE_COMMON_H'
    assert retrospective['httpUnavailableSourceBrackets']==[]


@pytest.mark.parametrize('bad',['missing','foreign','collector-mismatch','regress','duplicate'])
def test_archive_replay_requires_contiguous_owned_unmodified_publications(bad):
    import copy
    rows,archive,markers,spec,requests=archive_source_fixture();archive=copy.deepcopy(archive)
    if bad=='missing':archive.pop(20)
    elif bad=='foreign':archive[20]['sourceInstanceId']='foreign'
    elif bad=='collector-mismatch':archive[20]['slo']['p99Ms']=20
    elif bad=='regress':archive[20]['sourceElapsedNanos']=archive[19]['sourceElapsedNanos']
    else:archive.insert(20,archive[20])
    with pytest.raises(ValueError):source_quality(rows,markers,spec,pilot_protocol()['controlQuality'],requests,archive_snapshots=archive)


@pytest.mark.parametrize('flag',['LATE_OBSERVATIONS','OBSERVATION_BUFFER_OVERFLOW'])
def test_retrospective_archive_preserves_online_quality_flags(flag):
    rows,archive,markers,spec,requests=archive_source_fixture();archive[20]['qualityFlags']=[flag]
    result=source_quality(rows,markers,spec,pilot_protocol()['controlQuality'],requests,archive_snapshots=archive)
    assert result['integration']['missing_seconds']==2
    assert result['fullHSloSatisfied'] is None


def test_retrospective_slo_uses_common_declared_bounds_and_retains_real_breach():
    rows,archive,markers,spec,requests=archive_source_fixture();archive[20]['slo']['p99Ms']=3000
    result=source_quality(rows,markers,spec,pilot_protocol()['controlQuality'],requests,archive_snapshots=archive,
        evaluation_bounds={'startElapsedNanos':0,'endElapsedNanos':120*10**9})
    assert result['sourceHorizonSeconds']==120
    assert result['integration']['observed_seconds']==120
    assert result['integration']['violation_seconds']==2
    assert result['integration']['latency_area_ms_s']==1000
    assert result['fullHSloSatisfied'] is False


@pytest.mark.parametrize('tail_seconds,accepted',[(.013,True),(7,False)])
def test_common_h_keeps_unknown_clipped_tail_and_original_coverage_thresholds(tail_seconds,accepted):
    rows,archive,markers,spec,requests=archive_source_fixture()
    result=source_quality(rows,markers,spec,pilot_protocol()['controlQuality'],requests,archive_snapshots=archive,
        evaluation_bounds={'startElapsedNanos':0,'endElapsedNanos':int((180-tail_seconds)*10**9),
                           'targetEndElapsedNanos':180*10**9})
    assert result['sourceHorizonSeconds']==180
    assert result['availableSourceHorizonSeconds']==pytest.approx(180-tail_seconds)
    assert result['integration']['missing_seconds']==pytest.approx(tail_seconds)
    assert result['maximumUnknownGapSeconds']==pytest.approx(tail_seconds)
    assert result['admittedForActuatorPilot'] is accepted
    assert result['fullHSloSatisfied'] is None


def test_clipped_tail_merges_with_preexisting_unknown_without_inventing_healthy_data():
    rows,archive,markers,spec,requests=archive_source_fixture();archive[86]['qualityFlags']=['LATE_OBSERVATIONS']
    result=source_quality(rows,markers,spec,pilot_protocol()['controlQuality'],requests,archive_snapshots=archive,
        evaluation_bounds={'startElapsedNanos':0,'endElapsedNanos':173*10**9,'targetEndElapsedNanos':180*10**9})
    assert result['unknownIntervals'][-1]=={'start':172,'end':180,'state':'UNKNOWN'}
    assert result['maximumUnknownGapSeconds']==8


def test_runner_deadline_proof_does_not_turn_source_slo_tail_into_observed_data():
    rows,archive,markers,spec,requests=archive_source_fixture()
    evaluation={'startElapsedNanos':0,'endElapsedNanos':179_987_000_000,'targetEndElapsedNanos':180_000_000_000,
                'fullDeclaredHorizonAvailable':False}
    result=source_quality(rows,markers,spec,pilot_protocol()['controlQuality'],requests,
        archive_snapshots=archive,evaluation_bounds=evaluation)
    assert result['integration']['missing_seconds']==pytest.approx(.013)
    assert result['fullHSloSatisfied'] is None
    assert result['unknownIntervals'][-1]['state']=='UNKNOWN'


def test_long_unknown_control_gap_or_actual_violation_does_not_pass():
    rows,markers,spec,requests=source_fixture()
    quality=pilot_protocol()['controlQuality']
    assert source_quality(rows[6:],markers,spec,quality,requests)['status']=='CONTROL_UNKNOWN'
    rows[20]['body']['slo']['p99Ms']=3000
    result=source_quality(rows,markers,spec,quality,requests)
    assert result['status']=='CONTROL_BAD' and result['fullHSloSatisfied'] is False


def test_generator_backlog_is_checked_on_fresh_sequences_and_never_assumed_zero():
    rows,markers,spec,requests=source_fixture()
    quality=pilot_protocol()['controlQuality']
    rows[20]['body']['rates']['actuallySubmitted']-=2
    result=source_quality(rows,markers,spec,quality,requests)
    assert result['admittedForActuatorPilot'] is True
    rows[21]['body']['rates']['actuallySubmitted']-=2
    result=source_quality(rows,markers,spec,quality,requests)
    assert result['status']=='CONTROL_UNKNOWN'
    assert result['scheduling']['persistentExcessiveBacklog'] is True
    rows[22]['body']['rates'].pop('submittedRps')
    assert 'SOURCE_RATE_DIAGNOSTICS_MISSING' in source_quality(rows,markers,spec,quality,requests)['reasons']


def test_duration_requires_actual_positive_tasks_and_does_not_invent_completion_time():
    assert copy_duration([dict(observerElapsedNanos=0,body=dict(ExecutorState=dict(state='NO_TASK_IN_PROGRESS')))],180)['status']=='UNKNOWN_OR_TOO_SHORT'
    rows=[dict(observerElapsedNanos=t*10**9,body=dict(ExecutorState=dict(state='INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS',
        triggeredUserTaskId='execution',totalDataToMove=1024,numTotalPartitionMovements=12,numFinishedPartitionMovements=int(t>0),finishedDataMovement=85 if t>0 else 0,
        completedPartitionMovement=[dict(executionId=0,type='INTER_BROKER_REPLICA_ACTION',state='COMPLETED')],
        abortedPartitionMovement=[],deadPartitionMovement=[],
        pendingPartitionMovement=[dict(type='INTER_BROKER_REPLICA_ACTION',state='IN_PROGRESS')]))) for t in range(10,191)]
    result=copy_duration(rows,180)
    assert result['status']=='OBSERVED_AT_LEAST_MINIMUM' and result['observedWorkSpanLowerBoundSeconds']==180
    assert result['rightCensored'] is True and result['completionUpperBoundSeconds'] is None
    assert copy_duration([rows[0],rows[-1]],180)['status']=='UNKNOWN_OR_TOO_SHORT'
    for row in rows:row['body']['ExecutorState'].pop('finishedDataMovement')
    assert copy_duration(rows,180)['status']=='WORK_UNVERIFIED'


def duration_completion_rows():
    active=dict(state='INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS',triggeredUserTaskId='execution',
        totalDataToMove=3072,numTotalPartitionMovements=12,numFinishedPartitionMovements=2,finishedDataMovement=512,
        numPendingPartitionMovements=8,numInProgressPartitionMovements=2,abortingPartitions=0,
        completedPartitionMovement=[dict(executionId=i,type='INTER_BROKER_REPLICA_ACTION',state='COMPLETED') for i in range(2)],
        pendingPartitionMovement=[dict(executionId=i,type='INTER_BROKER_REPLICA_ACTION',state='PENDING') for i in range(2,10)],
        inProgressPartitionMovement=[dict(executionId=i,type='INTER_BROKER_REPLICA_ACTION',state='IN_PROGRESS') for i in range(10,12)],
        abortingPartitionMovement=[],abortedPartitionMovement=[],deadPartitionMovement=[])
    return [dict(observerElapsedNanos=t*10**9,body=dict(ExecutorState=copy.deepcopy(active))) for t in range(10,191)]


@pytest.mark.parametrize('bad_proof',['aborted','dead','missing_completed','empty_completed','missing_aborted',
                                      'missing_dead','wrong_task_type','wrong_task_state','nan_counter','inf_counter'])
def test_terminal_byte_counter_without_clean_completed_inventory_is_not_copy_proof(bad_proof):
    rows=duration_completion_rows()
    for row in rows:
        state=row['body']['ExecutorState']
        state.update(finishedDataMovement=0,completedPartitionMovement=[])
    terminal=rows[-1]['body']['ExecutorState']
    terminal['finishedDataMovement']=512
    completed=dict(executionId=0,type='INTER_BROKER_REPLICA_ACTION',state='COMPLETED')
    if bad_proof in {'aborted','dead'}:
        terminal[bad_proof+'PartitionMovement']=[dict(completed,state=bad_proof.upper())]
    elif bad_proof=='missing_completed': terminal.pop('completedPartitionMovement')
    elif bad_proof in {'missing_aborted','missing_dead'}:
        terminal['completedPartitionMovement']=[completed]
        terminal.pop(bad_proof.removeprefix('missing_')+'PartitionMovement')
    elif bad_proof=='wrong_task_type': terminal['completedPartitionMovement']=[dict(completed,type='LEADER_ACTION')]
    elif bad_proof=='wrong_task_state': terminal['completedPartitionMovement']=[dict(completed,state='ABORTED')]
    elif bad_proof in {'nan_counter','inf_counter'}:
        terminal['completedPartitionMovement']=[completed]
        terminal['finishedDataMovement']=math.nan if bad_proof=='nan_counter' else math.inf
    result=copy_duration(rows,180)
    assert result['observedWorkSpanLowerBoundSeconds']==180
    assert result['status']=='WORK_UNVERIFIED' and result['completedWorkObserved'] is False


def test_clean_completed_positive_frame_remains_copy_proof_after_later_abort():
    rows=duration_completion_rows()
    for row in rows:
        row['body']['ExecutorState'].update(finishedDataMovement=0,completedPartitionMovement=[])
    completed=dict(executionId=0,type='INTER_BROKER_REPLICA_ACTION',state='COMPLETED')
    rows[90]['body']['ExecutorState'].update(finishedDataMovement=256,completedPartitionMovement=[completed])
    rows[-1]['body']['ExecutorState'].update(finishedDataMovement=512,
        abortedPartitionMovement=[dict(completed,executionId=1,state='ABORTED')])
    result=copy_duration(rows,180)
    assert result['status']=='OBSERVED_AT_LEAST_MINIMUM' and result['completedWorkObserved'] is True
    assert result['observedWorkSpanLowerBoundSeconds']==180 and result['rightCensored'] is True


def test_actual_r4_aborted_inventory_then_no_task_keeps_completion_censored():
    # Actual R4 terminal shape: 2/12 completed, 8 pending, 2 active, then bare NO_TASK.
    rows=duration_completion_rows()
    rows.append(dict(observerElapsedNanos=193*10**9,body=dict(ExecutorState=dict(state='NO_TASK_IN_PROGRESS'))))
    result=copy_duration(rows,180)
    assert result['status']=='OBSERVED_AT_LEAST_MINIMUM' and result['observedWorkSpanLowerBoundSeconds']==180
    assert result['completionUpperBoundSeconds'] is None and result['rightCensored'] is True
    assert result['observedStopUpperBoundSeconds']==183


def completed_duration_rows():
    rows=duration_completion_rows()
    complete=copy.deepcopy(rows[-1]['body']['ExecutorState'])
    complete.update(numFinishedPartitionMovements=12,finishedDataMovement=3072,numPendingPartitionMovements=0,
        numInProgressPartitionMovements=0,pendingPartitionMovement=[],inProgressPartitionMovement=[],
        completedPartitionMovement=[dict(executionId=i,type='INTER_BROKER_REPLICA_ACTION',state='COMPLETED') for i in range(12)])
    rows.append(dict(observerElapsedNanos=191*10**9,body=dict(ExecutorState=complete)))
    rows.append(dict(observerElapsedNanos=193*10**9,body=dict(ExecutorState=dict(state='NO_TASK_IN_PROGRESS'))))
    return rows


def test_complete_owned_positive_inventory_can_close_copy_completion_bound():
    result=copy_duration(completed_duration_rows(),180)
    assert result['completionUpperBoundSeconds']==181 and result['rightCensored'] is False
    assert result['observedStopUpperBoundSeconds']==183
    assert result['observedWorkSpanLowerBoundSeconds']==180 and result['completedWorkObserved'] is True


@pytest.mark.parametrize('bad_proof',['aborted','dead','missing_inventory','duplicate_tasks','missing_total',
                                      'missing_pending_count','unfinished_bytes','different_total',
                                      'foreign_owner','active_task','pending_task'])
def test_incomplete_or_failed_inventory_cannot_close_completion(bad_proof):
    rows=completed_duration_rows()
    state=rows[-2]['body']['ExecutorState']
    if bad_proof in {'aborted','dead'}:
        state[bad_proof+'PartitionMovement']=[dict(executionId=12,type='INTER_BROKER_REPLICA_ACTION',state=bad_proof.upper())]
    elif bad_proof=='missing_inventory': state.pop('completedPartitionMovement')
    elif bad_proof=='duplicate_tasks': state['completedPartitionMovement'][-1]['executionId']=0
    elif bad_proof=='missing_total': state.pop('totalDataToMove')
    elif bad_proof=='missing_pending_count': state.pop('numPendingPartitionMovements')
    elif bad_proof=='unfinished_bytes': state['finishedDataMovement']=512
    elif bad_proof=='different_total': state['numTotalPartitionMovements']=11
    elif bad_proof=='foreign_owner': state['triggeredUserTaskId']='other-execution'
    elif bad_proof=='active_task': state['inProgressPartitionMovement']=[dict(executionId=12,state='IN_PROGRESS')]
    elif bad_proof=='pending_task': state['pendingPartitionMovement']=[dict(executionId=12,state='PENDING')]
    result=copy_duration(rows,180)
    assert result['completionUpperBoundSeconds'] is None and result['rightCensored'] is True
    assert result['observedStopUpperBoundSeconds']==183


def unknown_frame(elapsed):
    return dict(observerStartElapsedNanos=int((elapsed-.01)*10**9),observerElapsedNanos=int(elapsed*10**9),
                body=None,unavailable='HTTP_REQUEST_FAILED')


def test_known_startup_and_terminal_unavailability_do_not_erase_owned_horizon():
    rows,markers,spec,requests=source_fixture()
    result=source_quality([unknown_frame(499),*rows,unknown_frame(681)],markers,spec,pilot_protocol()['controlQuality'],requests)
    assert result['status']=='CONTROL_OBSERVED_HEALTHY'
    assert len(result['httpUnavailableObservations'])==2
    assert result['unknownIntervals']==[]
    controls=action_controls()
    assert pilot_actions('r-step',[unknown_frame(.5),*controls,unknown_frame(5)],[],pilot_protocol())['reasons']==[]


def test_explicit_http_outage_is_unknown_instead_of_filled_with_healthy_values():
    rows,markers,spec,requests=source_fixture()
    rows[30]=unknown_frame(560)
    result=source_quality(rows,markers,spec,pilot_protocol()['controlQuality'],requests)
    assert result['integration']['missing_seconds']==4
    assert result['fullHSloSatisfied'] is None
    assert result['httpUnavailableSourceBrackets']==[dict(startSourceSeconds=58,endSourceSeconds=62)]


def test_malformed_body_or_foreign_source_is_rejected_not_treated_as_http_unavailable():
    rows,markers,spec,requests=source_fixture()
    rows[30]['body']='not an HTTP-unavailable record'
    with pytest.raises(ValueError,match='bodies'):
        source_quality(rows,markers,spec,pilot_protocol()['controlQuality'],requests)
    rows,markers,spec,requests=source_fixture()
    rows[30]['body']['sourceInstanceId']='foreign'
    with pytest.raises(ValueError,match='owned'):
        source_quality(rows,markers,spec,pilot_protocol()['controlQuality'],requests)


def test_whole_source_outage_remains_unknown_and_pilot_control_error_invalidates_holds():
    rows,markers,spec,requests=source_fixture()
    result=source_quality([unknown_frame(501),unknown_frame(503)],markers,spec,pilot_protocol()['controlQuality'],requests)
    assert result['status']=='CONTROL_UNKNOWN' and result['integration']['missing_seconds']==180
    assert result['rates']==[] and result['scheduling']['maximumObservedBacklogRequests'] is None
    controls=action_controls()
    controls[-1]['body']['coordinatedControl']['phase']='CONTROL_ERROR'
    controls[-1]['body']['coordinatedControl']['lastDecisionReason']='ACTUATOR_PILOT_SOURCE_UNAVAILABLE'
    assert any(reason.startswith('PILOT_CONTROL_ERROR_OBSERVED') for reason in pilot_actions('r-step',controls,[],pilot_protocol())['reasons'])


def failed_evidence(path):
    import yaml
    path.mkdir()
    protocol=pilot_protocol()
    serialized=yaml.safe_dump(protocol,sort_keys=False)
    (path/'protocol.yaml').write_bytes(serialized.encode('utf-8'))
    digest=hashlib.sha256(serialized.encode()).hexdigest()
    (path/'protocol.sha256').write_text(digest+'  protocol.yaml\n')
    manifest=dict(schemaVersion=1,case='no-recovery',revision='manual-test',protocolSha256=digest,payloadMiB=192,
        resourceProfile='normal',environment='REAL_KAFKA',observerClockId=None,observerMonotonicOriginNanos=None,
        experimentId=None,experimentDirectory=None,rawPaths=dict(control='control-samples.jsonl',source='source-samples.jsonl',
        executor='executor-samples.jsonl',independent='independent-kafka-samples.jsonl',runner=None))
    (path/'pilot-run.json').write_text(json.dumps(manifest))
    (path/'driver-result.json').write_text(json.dumps(dict(status='NOT_ADMITTED',collected=False,reason='RESOURCE_UNAVAILABLE')))
    (path/'input.json').write_text('{}')
    return path


def test_failed_not_admitted_attempt_is_analyzed_with_null_runner_metadata(tmp_path):
    evidence=failed_evidence(tmp_path/'failed')
    result=analyze_evidence(evidence)
    assert result['passed'] is False and result['status']=='PILOT_NOT_ADMITTED'
    assert result['driverResult']['reason']=='RESOURCE_UNAVAILABLE'
    assert result['runner'] is None and result['source']['fullHSloSatisfied'] is None
    assert str(evidence/'input.json') in result['inputSha256']


def test_preliminary_normal_profile_before_runtime_is_unconfirmed_not_a_parser_failure(tmp_path):
    evidence=failed_evidence(tmp_path/'failed')
    preliminary=dict(scope='NORMAL_RESOURCE_PROFILE',networkRequired=False,diskRequired=False,capacityMeasured=False)
    (evidence/'resource-admission.json').write_text(json.dumps(preliminary),encoding='utf-8')
    driver=dict(status='FAILED',collected=False,cleanupVerified=True,reason='INDEPENDENT_OBSERVER_START_FAILED',
                runnerOutcome=None,runnerState=None,runnerReason=None)
    (evidence/'driver-result.json').write_text(json.dumps(driver),encoding='utf-8')
    result=analyze_evidence(evidence)
    assert result['status']=='PILOT_INVALID' and result['passed'] is False
    assert result['driverResult']==driver and result['runner'] is None
    assert result['source']['fullHSloSatisfied'] is None and result['progress']==[]
    assert result['resourceAdmission']==dict(preliminary,admitted=False,runtimeVerified=False,
                                           reasons=['RESOURCE_READBACK_NOT_CAPTURED'])
    assert 'RESOURCE_PROFILE_ADMISSION_UNCONFIRMED' in result['reasons']


def test_missing_resource_readback_in_claimed_admission_is_malformed(tmp_path):
    evidence=failed_evidence(tmp_path/'failed')
    (evidence/'resource-admission.json').write_text(json.dumps(dict(profile='normal',admitted=True)),encoding='utf-8')
    with pytest.raises(ValueError,match='resource readback path'):
        analyze_evidence(evidence)


def test_cli_preserves_invalid_attempt_and_builds_artifacts_without_rewriting_inputs(tmp_path):
    evidence=failed_evidence(tmp_path/'failed')
    before={p.name:p.read_bytes() for p in evidence.iterdir()}
    output=tmp_path/'analysis'
    assert main([str(evidence),'--output',str(output)])==1
    assert (output/'analysis.json').is_file() and (output/'pilot.png').stat().st_size>1000
    assert (output/'pilot.svg').is_file() and (output/'source.csv').is_file()
    assert {p.name:p.read_bytes() for p in evidence.iterdir()}==before
    with pytest.raises(SystemExit) as repeated:
        main([str(evidence),'--output',str(output)])
    assert repeated.value.code==2


def test_plot_and_readme_describe_declared_twelve_second_window(tmp_path):
    import yaml
    from analysis.coordinated_pilot import render
    evidence=failed_evidence(tmp_path/'failed')
    protocol=yaml.safe_load((evidence/'protocol.yaml').read_text(encoding='utf-8'))
    protocol['effect']['progressWindowSeconds']=12
    serialized=yaml.safe_dump(protocol,sort_keys=False).encode('utf-8')
    (evidence/'protocol.yaml').write_bytes(serialized)
    digest=hashlib.sha256(serialized).hexdigest()
    (evidence/'protocol.sha256').write_text(digest+'  protocol.yaml\n',encoding='utf-8')
    manifest=json.loads((evidence/'pilot-run.json').read_text(encoding='utf-8'))
    manifest['protocolSha256']=digest
    (evidence/'pilot-run.json').write_text(json.dumps(manifest),encoding='utf-8')
    output=tmp_path/'analysis'
    assert main([str(evidence),'--output',str(output)])==1
    assert '12s observation window' in (output/'README.md').read_text(encoding='utf-8')
    report=json.loads((output/'analysis.json').read_text(encoding='utf-8'))
    report['progress']=[dict(taskGroupId='test',elapsedSeconds=13,netBytesPerSecond=1000)]
    render(report,output)
    svg=(output/'pilot.svg').read_text(encoding='utf-8')
    assert 'Independent 12s-window progress' in svg
    assert 'Independent 4s-window progress' not in svg


def test_protocol_and_raw_hash_mismatches_reject_archive(tmp_path):
    evidence=failed_evidence(tmp_path/'failed')
    manifest_path=evidence/'raw-sha256.json'
    manifest_path.write_text(json.dumps({'input.json':'0'*64}))
    with pytest.raises(ValueError,match='SHA mismatch'):
        analyze_evidence(evidence)
    manifest_path.unlink()
    (evidence/'protocol.yaml').write_text('revision: changed\n')
    with pytest.raises(ValueError,match='protocol SHA'):
        analyze_evidence(evidence)


def resource_fixture(path):
    import importlib.util
    import yaml
    root=Path(__file__).resolve().parents[2]
    profile_path=root/'infrastructure/profiles/normal.yaml'
    profile=yaml.safe_load(profile_path.read_text(encoding='utf-8'))
    snapshot=dict(schemaVersion=1,provenance='LIVE_OWNED_CONTAINER_RESOURCE_READBACK',
        metadata=dict(profile=profile,profileSha256=hashlib.sha256(profile_path.read_bytes()).hexdigest(),
            hostIdentity=dict(bootId='boot',dockerServerId='docker'),brokers={}),calibrationVerified=True,
        brokers={f'broker-{i}':dict(containerId=f'container-{i}',running=True,
            resources=dict(NanoCpus=1000000000,CpuPeriod=0,CpuQuota=0,BlkioDeviceReadBps=[],BlkioDeviceWriteBps=[]),
            network={'eth0':dict(exitCode=0,raw='[{"kind":"noqueue"}]',qdiscs=[dict(kind='noqueue')])},
            ioMax=dict(exitCode=0,raw='')) for i in range(1,7)})
    spec=importlib.util.spec_from_file_location('resource_fixture_helper',root/'infrastructure/tests/coordinated-pilot.py')
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    admission=module.resource_admission(snapshot)
    admission['resourceReadbackWindowPath']='resource-readback-window.json'
    path.mkdir()
    for filename,body in [('resource-readback.json',snapshot),('resource-admission.json',admission),
        ('resource-readback-window.json',dict(observerClockId='collector',observerStartElapsedNanos=1,observerElapsedNanos=2)),
        ('environment-verified.json',dict(brokers={f'broker-{i}':dict(containerId=f'container-{i}') for i in range(1,7)}))]:
        (path/filename).write_text(json.dumps(body),encoding='utf-8')
    return path


def test_resource_admission_is_replayed_and_bound_to_fixture_containers(tmp_path):
    root=resource_fixture(tmp_path/'resource')
    admission,files=_resource_audit(root,root/'resource-admission.json','normal','collector')
    assert admission['admitted'] is True and root/'resource-readback.json' in files
    environment=json.loads((root/'environment-verified.json').read_text())
    environment['brokers']['broker-1']['containerId']='stale-container'
    (root/'environment-verified.json').write_text(json.dumps(environment))
    with pytest.raises(ValueError,match='container identities'):
        _resource_audit(root,root/'resource-admission.json','normal','collector')


def test_resource_parsed_noqueue_cannot_hide_actual_raw_network_limit(tmp_path):
    root=resource_fixture(tmp_path/'resource')
    readback=json.loads((root/'resource-readback.json').read_text())
    readback['brokers']['broker-1']['network']['eth0']['raw']='[{"kind":"tbf"}]'
    (root/'resource-readback.json').write_text(json.dumps(readback))
    with pytest.raises(ValueError,match='raw tc'):
        _resource_audit(root,root/'resource-admission.json','normal','collector')


def test_input_normalized_durations_are_equal_but_workload_or_slo_drift_rejects():
    import yaml
    root=Path(__file__).resolve().parents[2]
    declared=yaml.safe_load((root/'infrastructure/scenarios/coordinated-v2/pilot-no-recovery.yaml').read_text(encoding='utf-8'))
    actual=copy.deepcopy(declared)
    actual['slo']['maxViolationTime']='PT1M30S'
    actual['measurement']['horizon']='PT3M'
    _input_binding(declared,actual)
    actual['slo']['produceP99Ms']=5000
    with pytest.raises(ValueError,match='SLO'):
        _input_binding(declared,actual)
