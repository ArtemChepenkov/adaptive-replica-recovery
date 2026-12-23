"""Routing proof must come from broker keys/partitions, never a producer plan."""
import base64
from copy import deepcopy
import importlib.util
from pathlib import Path

import pytest

SPEC = importlib.util.spec_from_file_location('live_routing', Path(__file__).with_name('verify-live-routing.py'))
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


def inputs():
    rows = [dict(schemaVersion='2', loadSessionId='session', sourceInstanceId='source',
                 sequence=str(i), success='true', outcome='SUCCESS') for i in range(4)]
    records = [dict(type='record', topic='live-topic', partition=[2, 0][i % 2], offset=i // 2,
                    keyBase64=base64.b64encode(f'42:{i}'.encode()).decode()) for i in range(4)]
    snapshot = [dict(type='begin', schemaVersion=1, topic='live-topic',
                     offsets={'0': {'start': 0, 'end': 2}, '2': {'start': 0, 'end': 2}}),
                *records, dict(type='end', complete=True, records=4)]
    config = dict(topic='live-topic', seed=42, partitions=[2, 0], session='session',
                  source='source', first_sequence=0, planned_count=4)
    return snapshot, rows, config


def check(snapshot, rows, config):
    return MODULE.verify(snapshot, rows, **config)


def test_actual_keys_and_partitions_prove_round_robin_with_ordered_target_list():
    result = check(*inputs())
    assert result['passed'] and result['brokerRoutingVerified']
    assert result['successfulRequests'] == result['matchingBrokerRecords'] == 4


@pytest.mark.parametrize('mutation,reason', [
    (lambda s, r, c: s[1].update(partition=0), 'WRONG_ACTUAL_PARTITION'),
    (lambda s, r, c: s[-1].update(complete=False), 'SNAPSHOT_INCOMPLETE'),
    (lambda s, r, c: r[0].update(sourceInstanceId='old-source'), 'REQUEST_IDENTITY_MISMATCH'),
    (lambda s, r, c: r[0].update(loadSessionId='old-session'), 'REQUEST_IDENTITY_MISMATCH'),
    (lambda s, r, c: r[0].update(success='false'), 'INVALID_REQUEST_OUTCOME'),
    (lambda s, r, c: r.pop(), 'REQUEST_ARCHIVE_RANGE_INCOMPLETE'),
    (lambda s, r, c: r.append(deepcopy(r[0])), 'DUPLICATE_REQUEST_SEQUENCE'),
    (lambda s, r, c: s[1].update(offset=99), 'RECORD_OUTSIDE_SNAPSHOT'),
    (lambda s, r, c: s[2].update(keyBase64=s[1]['keyBase64']), 'DUPLICATE_BROKER_SEQUENCE'),
    (lambda s, r, c: s[1].update(keyBase64=base64.b64encode(b'42:99').decode()), 'SEED_REUSED_OR_UNEXPECTED_SEQUENCE'),
    (lambda s, r, c: s[1].update(keyBase64=base64.b64encode(b'43:0').decode()), 'SUCCESSFUL_RECORDS_MISSING_FROM_BROKER'),
    (lambda s, r, c: s[-1].update(records=5), 'READER_RECORD_COUNT_MISMATCH'),
    (lambda s, r, c: s[0].update(topic='other-topic'), 'SNAPSHOT_IDENTITY_MISMATCH'),
    (lambda s, r, c: c.update(partitions=[2, 2]), 'INVALID_TARGET_PARTITIONS'),
    (lambda s, r, c: c.update(planned_count=0), 'INVALID_PLANNED_RANGE'),
])
def test_false_routing_proof_is_rejected(mutation, reason):
    snapshot, rows, config = inputs()
    mutation(snapshot, rows, config)
    result = check(snapshot, rows, config)
    assert not result['passed'] and not result['brokerRoutingVerified']
    assert reason in result['reasons']


def test_configured_partitions_alone_are_not_evidence():
    snapshot, rows, config = inputs()
    assert not check([], rows, config)['passed']


def test_reading_only_one_target_cannot_prove_live_routing():
    snapshot, rows, config = inputs()
    for row in rows:
        if int(row['sequence']) % 2:
            row.update(success='false', outcome='ERROR')
    assert 'NOT_ALL_TARGET_PARTITIONS_OBSERVED' in check(snapshot, rows, config)['reasons']


def test_acknowledgement_error_can_still_have_correctly_routed_broker_record():
    snapshot, rows, config = inputs()
    rows[0].update(success='false', outcome='ERROR')
    assert check(snapshot, rows, config)['passed']


def test_unrelated_fixture_key_is_ignored_without_replacing_live_proof():
    snapshot, rows, config = inputs()
    snapshot[0]['offsets']['0']['end'] = 3
    snapshot.insert(-1, dict(type='record', topic='live-topic', partition=0, offset=2,
                             keyBase64=base64.b64encode(b'fixture').decode()))
    snapshot[-1]['records'] += 1
    result = check(snapshot, rows, config)
    assert result['passed'] and result['ignoredOtherKeys'] == 1


def test_missing_record_in_non_target_partition_cannot_hide_stray_live_write():
    snapshot, rows, config = inputs()
    snapshot[0]['offsets']['1'] = {'start': 0, 'end': 1}
    result = check(snapshot, rows, config)
    assert not result['passed']
    assert 'OFFSET_COVERAGE_INCOMPLETE_OR_GAPPED' in result['reasons']


def test_fully_read_non_target_partition_is_allowed_only_with_other_seed():
    snapshot, rows, config = inputs()
    snapshot[0]['offsets']['1'] = {'start': 0, 'end': 1}
    snapshot.insert(-1, dict(type='record', topic='live-topic', partition=1, offset=0,
                            keyBase64=base64.b64encode(b'other-fixture').decode()))
    snapshot[-1]['records'] += 1
    assert check(snapshot, rows, config)['passed']
    snapshot[-2]['keyBase64'] = base64.b64encode(b'42:0').decode()
    assert 'WRONG_ACTUAL_PARTITION' in check(snapshot, rows, config)['reasons']


def test_compaction_or_transaction_control_gap_is_not_admitted_as_complete():
    snapshot, rows, config = inputs()
    snapshot[0]['offsets']['2']['end'] = 3
    assert not check(snapshot, rows, config)['passed']


@pytest.mark.parametrize('bad', [[], {'0': None}, {'0': {'start': True, 'end': 2}}])
def test_malformed_snapshot_bounds_are_rejected(bad):
    snapshot, rows, config = inputs()
    snapshot[0]['offsets'] = bad
    assert not check(snapshot, rows, config)['passed']
