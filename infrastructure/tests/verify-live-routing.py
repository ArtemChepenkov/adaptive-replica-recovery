"""Verify actual broker key/partition reads against one closed V2 producer archive.

Run the reader only after stopping/draining the generator. The seed must be unique
within the topic snapshot: keys do not encode source/session, so identities are
checked against the separate request archive, not inferred from Kafka keys.
This dedicated audit requires noncompacted, nontransactional contiguous offsets.
Offset gaps are rejected as unsupported/incomplete, never called healthy reads.
"""
import argparse
import base64
import csv
import hashlib
import json
from pathlib import Path
import re

MAX_RECORDS = 1_000_000


def sha256(path):
    digest = hashlib.sha256()
    with path.open('rb') as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def verify(snapshot, requests, *, topic, seed, partitions, session, source, first_sequence, planned_count):
    reasons = []
    def require(condition, reason):
        if not condition and reason not in reasons:
            reasons.append(reason)
    require(bool(partitions) and len(set(partitions)) == len(partitions)
            and all(type(p) is int and p >= 0 for p in partitions), 'INVALID_TARGET_PARTITIONS')
    require(type(first_sequence) is int and first_sequence >= 0 and type(planned_count) is int
            and 0 < planned_count <= MAX_RECORDS, 'INVALID_PLANNED_RANGE')
    require(type(seed) is int and isinstance(session, str) and bool(session)
            and isinstance(source, str) and bool(source), 'INVALID_PRODUCER_IDENTITY')
    require(isinstance(snapshot, list) and all(isinstance(item, dict) for item in snapshot),
            'INVALID_SNAPSHOT_OBJECTS')
    if reasons:
        return dict(passed=False, reasons=reasons, brokerRoutingVerified=False)
    expected_range = set(range(first_sequence, first_sequence + planned_count))
    rows = {}
    successes = set()
    for row in requests:
        require(row.get('schemaVersion') == '2' and row.get('loadSessionId') == session
                and row.get('sourceInstanceId') == source, 'REQUEST_IDENTITY_MISMATCH')
        sequence = int(row['sequence'])
        require(sequence in expected_range, 'REQUEST_OUTSIDE_PLANNED_RANGE')
        require(sequence not in rows, 'DUPLICATE_REQUEST_SEQUENCE')
        rows[sequence] = row
        require(row.get('outcome') in ('SUCCESS', 'ERROR', 'UNKNOWN')
                and row.get('success') == str(row.get('outcome') == 'SUCCESS').lower(), 'INVALID_REQUEST_OUTCOME')
        if row.get('outcome') == 'SUCCESS':
            successes.add(sequence)
    require(set(rows) == expected_range, 'REQUEST_ARCHIVE_RANGE_INCOMPLETE')
    require(bool(successes), 'NO_SUCCESSFUL_REQUESTS')
    require(len(snapshot) >= 2 and snapshot[0].get('type') == 'begin'
            and snapshot[-1].get('type') == 'end', 'SNAPSHOT_ENVELOPE_MISSING')
    if len(snapshot) < 2:
        return dict(passed=False, reasons=reasons, brokerRoutingVerified=False)
    begin, end = snapshot[0], snapshot[-1]
    require(begin.get('schemaVersion') == 1 and begin.get('topic') == topic, 'SNAPSHOT_IDENTITY_MISMATCH')
    require(end.get('complete') is True, 'SNAPSHOT_INCOMPLETE')
    offsets = begin.get('offsets', {})
    if not isinstance(offsets, dict) or not offsets or not all(isinstance(v, dict) for v in offsets.values()):
        return dict(passed=False, reasons=reasons + ['INVALID_OFFSET_RANGE'], brokerRoutingVerified=False)
    require(set(map(str, partitions)).issubset(offsets), 'TARGET_PARTITION_MISSING_FROM_SNAPSHOT')
    valid_offsets = (len(offsets) <= 256 and all(re.fullmatch(r'0|[1-9]\d*', key) for key in offsets)
                     and all(type(v.get('start')) is int and type(v.get('end')) is int
                             and 0 <= v['start'] <= v['end'] for v in offsets.values()))
    if not valid_offsets:
        return dict(passed=False, reasons=reasons + ['INVALID_OFFSET_RANGE'], brokerRoutingVerified=False)
    expected_offset_count = sum(v['end'] - v['start'] for v in offsets.values())
    require(expected_offset_count <= MAX_RECORDS, 'SNAPSHOT_OFFSET_RANGE_TOO_LARGE')
    records = snapshot[1:-1]
    require(len(records) <= MAX_RECORDS and end.get('records') == len(records), 'READER_RECORD_COUNT_MISMATCH')
    observed, positions, covered = set(), set(), set()
    ignored = 0
    for record in records:
        require(record.get('type') == 'record' and record.get('topic') == topic, 'FOREIGN_SNAPSHOT_RECORD')
        partition, offset = record['partition'], record['offset']
        require(type(partition) is int and partition >= 0, 'INVALID_RECORD_PARTITION')
        boundary = offsets.get(str(partition), {})
        require(type(offset) is int and boundary.get('start', -1) <= offset < boundary.get('end', -1), 'RECORD_OUTSIDE_SNAPSHOT')
        require((partition, offset) not in positions, 'DUPLICATE_BROKER_OFFSET')
        positions.add((partition, offset))
        raw = record.get('keyBase64')
        key = base64.b64decode(raw, validate=True).decode('utf-8') if raw is not None else ''
        match = re.fullmatch(r'(-?\d+):(\d+)', key)
        if match is None or int(match[1]) != seed:
            ignored += 1
            continue
        sequence = int(match[2])
        require(sequence in expected_range, 'SEED_REUSED_OR_UNEXPECTED_SEQUENCE')
        require(sequence not in observed, 'DUPLICATE_BROKER_SEQUENCE')
        observed.add(sequence)
        require(partition == partitions[sequence % len(partitions)], 'WRONG_ACTUAL_PARTITION')
        if sequence in successes:
            covered.add(partition)
    require(successes.issubset(observed), 'SUCCESSFUL_RECORDS_MISSING_FROM_BROKER')
    # Unique, bounded positions with this cardinality prove complete offset coverage
    # across ALL partitions, including partitions outside the configured targets.
    require(len(positions) == expected_offset_count, 'OFFSET_COVERAGE_INCOMPLETE_OR_GAPPED')
    require(covered == set(partitions), 'NOT_ALL_TARGET_PARTITIONS_OBSERVED')
    return dict(passed=not reasons, reasons=reasons, brokerRoutingVerified=not reasons,
                coverage='REAL_BROKER_KEY_PARTITION_READBACK', topic=topic, seed=seed,
                loadSessionId=session, sourceInstanceId=source, plannedCount=planned_count,
                successfulRequests=len(successes), matchingBrokerRecords=len(observed),
                snapshotOffsetsExpected=expected_offset_count, snapshotOffsetsRead=len(positions),
                ignoredOtherKeys=ignored, targetPartitions=partitions,
                interpretation='ROUTING_ONLY_NOT_PROOF_OF_NO_DATA_LOSS_OR_RECOVERY_BENEFIT')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--snapshot', type=Path, required=True)
    parser.add_argument('--requests', type=Path, required=True)
    parser.add_argument('--topic', required=True)
    parser.add_argument('--seed', type=int, required=True)
    parser.add_argument('--partitions', required=True)
    parser.add_argument('--session', required=True)
    parser.add_argument('--source', required=True)
    parser.add_argument('--first-sequence', type=int, default=0)
    parser.add_argument('--planned-count', type=int, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    try:
        snapshot = []
        with args.snapshot.open(encoding='utf-8') as handle:
            for line in handle:
                if len(snapshot) > MAX_RECORDS + 2 or len(line) > 65536:
                    raise ValueError('bounded snapshot required')
                snapshot.append(json.loads(line))
        with args.requests.open(encoding='utf-8-sig', newline='') as handle:
            rows = []
            for row in csv.DictReader(handle):
                if len(rows) >= MAX_RECORDS:
                    raise ValueError('bounded request archive required')
                rows.append(row)
        result = verify(snapshot, rows, topic=args.topic, seed=args.seed,
                        partitions=[int(p) for p in args.partitions.split(',')], session=args.session,
                        source=args.source, first_sequence=args.first_sequence, planned_count=args.planned_count)
        result['inputs'] = {str(p): sha256(p)
                            for p in (args.snapshot, args.requests)}
    except (ValueError, KeyError, TypeError, OSError) as error:
        result = dict(passed=False, brokerRoutingVerified=False, reasons=['MALFORMED_OR_UNAVAILABLE_INPUT'], error=str(error))
    args.output.write_text(json.dumps(result, indent=2) + '\n')
    print(json.dumps(result))
    return 0 if result['passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
