import copy
from dataclasses import asdict, replace

import pytest

from analysis.diagnostic_metrics import (
    Definition, analyze_diagnostics, paired_overhead, response_metrics, stationary_reactions,
)


def definition(**changes):
    return replace(Definition('hand-checkable-v1', 100, .1, 10, 10), **changes)


def row(elapsed, p99=80, errors=0, **extra):
    return dict(elapsed_s=elapsed, p99_ms=p99, error_rate=errors, clock_domain='clock:a', **extra)


def action(generation, elapsed, **extra):
    return dict(execution_id='execution-a', generation=generation, elapsed_s=elapsed,
                clock_domain='clock:a', status='CONFIRMED', coordinate='RATE', **extra)


def test_response_excludes_pre_event_peak_and_reports_known_maxima_and_return():
    result = response_metrics([row(0, 1000, .8), row(10, 250, .16), row(20)], 0, 30, 10,
                              definition=definition(), clock_domain='clock:a')
    assert result['maximumKnownExceedance']['latencyMs'] == 150
    assert result['maximumKnownExceedance']['errorRate'] == pytest.approx(.06)
    expected=dict(status='OBSERVED', healthyStart_s=20, confirmedAt_s=30,
                  returnDelay_s=10, confirmationDelay_s=20, firstReturnPrefixComplete=True)
    assert {key:result['stableReturn'][key] for key in expected} == expected
    assert result['coverageSeconds']['classification'] == 20


def test_explicit_valid_until_breaks_an_otherwise_healthy_interval():
    result = response_metrics([row(0, valid_until_s=5), row(10)], 0, 20, 0,
                              definition=definition(stable_for_s=8), clock_domain='clock:a')
    assert result['stableReturn']['status'] == 'OBSERVED_AFTER_GAP'
    assert result['stableReturn']['observedWindowStart_s'] == 10
    assert result['stableReturn']['observedWindowConfirmedAt_s'] == 18
    assert result['stableReturn']['returnDelay_s'] is None
    assert result['stableReturn']['returnDelayUpperBound_s'] == 10
    assert result['missingSeconds']['classification'] == 5


def test_stale_samples_do_not_accumulate_into_stability():
    result = response_metrics([row(0), row(15)], 0, 20, 0,
                              definition=definition(max_sample_age_s=5, stable_for_s=8), clock_domain='clock:a')
    assert result['stableReturn']['status'] == 'UNKNOWN_INCOMPLETE_COVERAGE'
    assert result['stableReturn']['returnDelay_s'] is None
    assert result['coverageSeconds']['classification'] == 10


def test_known_error_violation_without_latency_is_not_an_unknown_healthy_state():
    result = response_metrics([row(0, None, .5)], 0, 10, 0,
                              definition=definition(), clock_domain='clock:a')
    assert result['maximumKnownExceedance'] == dict(latencyMs=None, errorRate=.4)
    assert result['stableReturn']['status'] == 'RIGHT_CENSORED'
    assert result['missingSeconds']['latency'] == 10


def test_missing_latency_with_healthy_errors_cannot_prove_recovery():
    result = response_metrics([row(0, None, 0)], 0, 10, 0,
                              definition=definition(), clock_domain='clock:a')
    assert result['stableReturn']['status'] == 'UNKNOWN_INCOMPLETE_COVERAGE'


def test_healthy_horizon_shorter_than_required_stability_is_censored():
    result = response_metrics([row(0)], 0, 10, 0,
                              definition=definition(stable_for_s=20), clock_domain='clock:a')
    assert result['stableReturn']['status'] == 'RIGHT_CENSORED'
    assert result['stableReturn']['confirmedAt_s'] is None


def test_first_stable_window_does_not_claim_healthy_forever():
    result = response_metrics([row(0), row(10, 500)], 0, 20, 0,
                              definition=definition(stable_for_s=5), clock_domain='clock:a')
    assert result['stableReturn']['confirmedAt_s'] == 5
    assert result['maximumKnownExceedance']['latencyMs'] == 400
    assert 'not a permanently healthy tail' in result['semantics']


def test_missing_prefix_can_hide_an_earlier_return_but_missing_after_confirmation_cannot():
    after_gap=response_metrics([row(10)], 0, 20, 0,
        definition=definition(stable_for_s=5), clock_domain='clock:a')['stableReturn']
    assert after_gap['status']=='OBSERVED_AFTER_GAP' and after_gap['returnDelay_s'] is None
    assert after_gap['observedWindowStart_s']==10 and after_gap['returnDelayUpperBound_s']==10
    after_confirmation=response_metrics([row(0,valid_until_s=5),row(10)], 0, 20, 0,
        definition=definition(stable_for_s=5),clock_domain='clock:a')['stableReturn']
    assert after_confirmation['status']=='OBSERVED' and after_confirmation['returnDelay_s']==0
    assert after_confirmation['firstReturnPrefixComplete'] is True


def test_definition_binding_distinguishes_pilot_from_declared_frozen_manifest():
    pilot = definition(protocol_sha256='a'*64)
    assert pilot.binding()['status'] == 'PILOT_UNFROZEN'
    frozen = replace(pilot, frozen=True)
    assert frozen.binding()['status'] == 'FROZEN_MANIFEST_DECLARED'
    assert frozen.binding()['definitionSha256'] != pilot.binding()['definitionSha256']
    assert definition(healthy_latency_factor=.85).binding()['definitionSha256'] != definition().binding()['definitionSha256']
    with pytest.raises(ValueError, match='protocol'):
        definition(frozen=True).binding()


@pytest.mark.parametrize('changes', [dict(slo_ms=0), dict(max_error_rate=1.1),
    dict(max_sample_age_s=0), dict(stable_for_s=float('nan')), dict(healthy_latency_factor=1.1),
    dict(frozen='yes'), dict(revision='')])
def test_invalid_metric_definitions_are_rejected(changes):
    with pytest.raises(ValueError):
        definition(**changes).binding()


@pytest.mark.parametrize('rows', [[row(0), row(0)],
    [dict(row(0), clock_domain='other')], [dict(row(0), error_rate=2)]])
def test_invalid_clock_or_observation_sequence_rejected(rows):
    with pytest.raises(ValueError):
        response_metrics(rows, 0, 10, 0, definition=definition(), clock_domain='clock:a')


def stationary_interval(start=0, end=20, **extra):
    return dict(start_s=start, end_s=end, clock_domain='clock:a',
                stationarity_verified=True, evidence_sha256='b'*64, **extra)


def test_stationary_reactions_deduplicate_and_exclude_initial_or_unconfirmed_commands():
    events = [action(1, 2), action(1, 2), dict(action(2, 4), coordinate='FALLBACK'),
              dict(action(3, 5), status='REQUESTED'), dict(action(4, 8), coordinate='CONCURRENCY')]
    result = stationary_reactions(events, [row(0), row(10)], [stationary_interval()], 0, 20,
                                  definition=definition(), clock_domain='clock:a')
    assert result['count'] == result['knownCount'] == 2
    assert result['perMinute'] == 6
    assert 'NOT_FALSE_POSITIVE_PROOF' in result['interpretation']


def test_legitimate_requested_applying_confirmed_stream_counts_one_generation_at_confirmation():
    events=[dict(action(1,1),status='REQUESTED'),dict(action(1,2),status='APPLYING'),action(1,3),action(1,3)]
    result=stationary_reactions(events,[row(0),row(10)],[stationary_interval()],0,20,
        definition=definition(),clock_domain='clock:a')
    assert result['count']==1
    changed_coordinate=events+[dict(action(1,3),coordinate='CONCURRENCY')]
    with pytest.raises(ValueError,match='coordinate'):
        stationary_reactions(changed_coordinate,[row(0),row(10)],[stationary_interval()],0,20,
            definition=definition(),clock_domain='clock:a')


def test_unverified_stationarity_prevents_complete_count_claim():
    interval = dict(stationary_interval(20, 30), stationarity_verified=False)
    result = stationary_reactions([action(1, 2)], [row(0), row(10), row(20)],
        [stationary_interval(), interval], 0, 30, definition=definition(), clock_domain='clock:a')
    assert result['knownCount'] == 1 and result['count'] is None
    assert result['unknownDeclaredSeconds'] == 10 and result['perMinute'] is None


def test_no_eligible_intervals_is_not_a_measured_zero_reaction_rate():
    result = stationary_reactions([], [row(0, 500), row(10, 500)], [stationary_interval()],
        0, 20, definition=definition(), clock_domain='clock:a')
    assert result['count'] is None and result['perMinute'] is None
    assert result['status'] == 'NO_ELIGIBLE_INTERVALS'


def test_stationary_action_identity_conflict_or_cross_execution_is_rejected():
    for events in ([action(1, 2), action(1, 3)],
                   [action(1, 2), dict(action(2, 3), execution_id='other')]):
        with pytest.raises(ValueError):
            stationary_reactions(events, [row(0), row(10)], [stationary_interval()],
                0, 20, definition=definition(), clock_domain='clock:a')


@pytest.mark.parametrize('bad_action', [dict(action(1, 2), status='invented'),
    dict(action(1, 2), generation=True), dict(action(1, 2), clock_domain='other')])
def test_invalid_action_metadata_does_not_become_a_zero_reaction_count(bad_action):
    with pytest.raises(ValueError):
        stationary_reactions([bad_action], [row(0), row(10)], [stationary_interval()],
            0, 20, definition=definition(), clock_domain='clock:a')


def test_stationary_interval_overlap_or_missing_evidence_is_rejected():
    for intervals in ([stationary_interval(0, 10), stationary_interval(5, 15)],
                      [dict(stationary_interval(), evidence_sha256=None)]):
        with pytest.raises(ValueError):
            stationary_reactions([], [row(0), row(10)], intervals,
                0, 20, definition=definition(), clock_domain='clock:a')


def pair():
    d=definition(protocol_sha256='c'*64)
    binding={key:'d'*64 for key in ('workloadSha256','resourcesSha256','dataSha256','producerSha256',
        'eventScheduleSha256','environmentSha256')}
    binding.update(protocolSha256='c'*64, metricDefinitionSha256=d.binding()['definitionSha256'],
                   horizonSeconds=20, repetition=1, seed=4)
    baseline=dict(binding=binding, mode='NO_RECOVERY', observerEnabled=False,
        metrics=dict(successfulP99Ms=20,successfulRps=100,cpuCoreSeconds=10),
        coverage=dict(successfulP99Ms=1,successfulRps=1,cpuCoreSeconds=1))
    observed=copy.deepcopy(baseline)
    observed.update(observerEnabled=True, metrics=dict(successfulP99Ms=22,successfulRps=95,cpuCoreSeconds=13))
    return d,baseline,observed


def test_overhead_is_a_signed_vector_with_units_and_matched_identities():
    d,baseline,observed=pair(); result=paired_overhead(baseline,observed,definition=d)
    assert {k:v['delta'] for k,v in result['vector'].items()} == dict(successfulP99Ms=2,successfulRps=-5,cpuCoreSeconds=3)
    assert result['vector']['cpuCoreSeconds']['unit'] == 'core*s'
    assert 'overheadSeconds' not in result


def test_incomplete_cpu_metric_stays_unknown_without_discarding_other_metrics():
    d,baseline,observed=pair();observed['coverage']['cpuCoreSeconds']=.9
    result=paired_overhead(baseline,observed,definition=d)
    assert result['vector']['cpuCoreSeconds']['delta'] is None
    assert result['vector']['successfulP99Ms']['delta'] == 2


@pytest.mark.parametrize('key', ['resourcesSha256','horizonSeconds','seed','metricDefinitionSha256'])
def test_mismatched_overhead_pair_rejected(key):
    d,baseline,observed=pair();observed['binding'][key]='e'*64 if key.endswith('Sha256') else 99
    with pytest.raises(ValueError, match='paired identities'):
        paired_overhead(baseline,observed,definition=d)


def test_matching_but_wrong_definition_or_recovery_mode_rejected():
    d,baseline,observed=pair()
    for target in (baseline,observed):target['binding']['metricDefinitionSha256']='f'*64
    with pytest.raises(ValueError, match='definition'):
        paired_overhead(baseline,observed,definition=d)
    d,baseline,observed=pair();observed['mode']='COORDINATED'
    with pytest.raises(ValueError, match='no-recovery'):
        paired_overhead(baseline,observed,definition=d)


def test_cli_document_is_explicit_about_missing_inputs_and_does_not_mutate_them():
    document=dict(schemaVersion=1,synthetic=True,definition=asdict(definition()),
                  response=dict(rows=[row(0)],start_s=0,end_s=10,event_s=0,clock_domain='clock:a'))
    before=copy.deepcopy(document);result=analyze_diagnostics(document)
    assert document==before
    assert result['synthetic'] is True and result['scope']=='PILOT_DIAGNOSTICS'
    assert result['stationary']['status']=='INPUT_NOT_PROVIDED'
    assert result['overhead']['status']=='INPUT_NOT_PROVIDED'
    assert result['response']['stableReturn']['status']=='OBSERVED'
