import copy
import hashlib

import pytest

from analysis.acceptance_actions import analyze_actions, sha


def test_source_digest_works_without_python311_file_digest(tmp_path, monkeypatch):
    payload=bytes(range(256))*9000+b'final partial chunk'
    source=tmp_path/'source.bin'
    source.write_bytes(payload)
    expected=hashlib.sha256(payload).hexdigest()
    monkeypatch.delattr(hashlib,'file_digest',raising=False)
    assert sha(source)==expected


def fixture():
    action = dict(executionId='x', actionGeneration=1, coordinate='CONCURRENCY', status='CONFIRMED',
                  reason='PROBE', target=dict(rateBytesPerSecond=100, concurrency=2),
                  decidedElapsedNanos=0, applyStartedElapsedNanos=1_000_000_000,
                  confirmedElapsedNanos=2_000_000_000)
    evidence = dict(executionId='x', case='concurrency-up-down', admissionClockId='x:coordinated',
                    effects=[], admissionTaskEvents=[dict(kind='ADMITTED', elapsedNanos=3_000_000_000,
                                                         confirmedAdmissionC=2)])
    return evidence, [dict(action=action)]


def test_cc_delays_and_admission_use_matching_clock():
    evidence, events = fixture()
    result = analyze_actions(evidence, events)
    assert result['stages'][0]['decisionToConfirmed']['seconds'] == 2
    assert result['actions'][0]['firstPostConfirmationAdmissionSeconds'] == 1
    assert result['actions'][0]['independentProgressStatus'] == 'UNKNOWN'


def test_confirmation_is_not_physical_effect():
    evidence, events = fixture()
    assert analyze_actions(evidence, events)['stages'][0]['physicalEffect']['status'] == 'UNKNOWN'


def test_foreign_admission_clock_never_becomes_cc_delay():
    evidence, events = fixture()
    evidence['admissionClockId'] = 'another-clock'
    assert analyze_actions(evidence, events)['actions'][0]['firstPostConfirmationAdmissionSeconds'] is None


def test_admission_after_next_command_not_attributed_to_previous():
    evidence, events = fixture()
    following = copy.deepcopy(events[0])
    following['action'].update(actionGeneration=2, decidedElapsedNanos=2_100_000_000,
                               applyStartedElapsedNanos=2_100_000_000, confirmedElapsedNanos=2_500_000_000)
    events.append(following)
    result = analyze_actions(evidence, events)
    assert result['actions'][0]['firstPostConfirmationAdmissionSeconds'] is None
    assert result['actions'][1]['firstPostConfirmationAdmissionSeconds'] == .5


def test_unknown_metrics_do_not_turn_into_number_of_confirmations():
    evidence, events = fixture()
    result = analyze_actions(evidence, events)
    assert result['metrics']['apiWriteCount']['value'] is None
    assert result['metrics']['overheadSeconds']['status'] == 'AWAITING_TASK16_CONTROL'
    assert result['metrics']['stableReturnSeconds']['status'] == 'AWAITING_TASK17_DEFINITION'


def test_foreign_execution_rejected():
    evidence, events = fixture()
    events[0]['action']['executionId'] = 'foreign'
    with pytest.raises(ValueError, match='execution differs'):
        analyze_actions(evidence, events)


def test_independent_effect_with_mixed_clock_rejected():
    evidence, events = fixture()
    evidence['effects'] = [dict(executionId='x', actionGeneration=1, measured=True,
        provenance='INDEPENDENT_KAFKA_ADMIN', clockDomain='COLLECTOR', confirmationBracket={},
        beforeSamples=[dict(observerClockId='a')], afterSamples=[dict(observerClockId='b')],
        observerClockId='a', beforeTaskGroupId='group', afterTaskGroupId='group')]
    with pytest.raises(ValueError, match='clock/task cohort mismatch'):
        analyze_actions(evidence, events)


@pytest.mark.parametrize('outcome', ['INCOMPARABLE', 'PROBE_INCOMPARABLE'])
def test_cancelled_probe_counts_deduplicate_same_event_id(outcome):
    evidence, events = fixture()
    event = dict(eventId='probe1', eventType='EFFECT', executionId='x',
                 effect=dict(actionGeneration=1, outcome=outcome))
    events.extend([event, copy.deepcopy(event)])
    assert analyze_actions(evidence, events)['cancelledProbeCount'] == 1
