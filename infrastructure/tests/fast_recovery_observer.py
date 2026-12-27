#!/usr/bin/env python3
"""Read-only, fresh Kafka observations in the collector's own monotonic clock.

CC status brackets Kafka reads. External times are never presented as CC times.
The physical quantity is active-replica backlog, not the controller's queued plan.
"""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import select
import signal
import statistics
import subprocess
import threading
import time
from urllib.request import urlopen

PROVENANCE = 'INDEPENDENT_KAFKA_ADMIN'
RAW_FILE = 'independent-kafka-samples.jsonl'
TIME_KEYS = ('controlBeforeStartNanos', 'controlBeforeEndNanos', 'kafkaStartNanos',
             'kafkaEndNanos', 'controlAfterStartNanos', 'controlAfterEndNanos')


def integer(value, minimum=0):
    return type(value) is int and value >= minimum


def limits(value):
    return isinstance(value, dict) and set(value) == {'rateBytesPerSecond', 'concurrency'} \
        and all(integer(v, 1) for v in value.values())


def control_state(document):
    if not isinstance(document, dict):
        raise ValueError('control snapshot is not published yet')
    control, ledger = document.get('coordinatedControl'), document.get('coordinatedTaskEvents')
    if not isinstance(control, dict) or not isinstance(ledger, dict) or not isinstance(control.get('lastAction'), dict):
        raise ValueError('control, command or task ledger is not published yet')
    action = control['lastAction']
    execution = control['executionId']
    if not isinstance(execution, str) or not execution or type(control.get('schemaVersion')) is not int or control['schemaVersion'] != 2 \
            or action.get('executionId') != execution or action.get('status') != 'CONFIRMED' \
            or not integer(action.get('actionGeneration')) or not limits(action.get('target')) \
            or control.get('applied') != action['target']:
        raise ValueError('unconfirmed or foreign control')
    brokers = action.get('brokerStatuses')
    if not isinstance(brokers, dict) or not 1 <= len(brokers) <= 6 \
            or any(k not in tuple(str(i) for i in range(1, 7)) or v != 'CONFIRMED' for k, v in brokers.items()):
        raise ValueError('explicit confirmed participating brokers required')
    if type(ledger.get('schemaVersion')) is not int or ledger['schemaVersion'] != 1 or ledger.get('executionId') != execution \
            or not isinstance(ledger.get('clockId'), str) or not ledger['clockId'] \
            or not integer(ledger.get('monotonicOriginNanos')) \
            or ledger.get('firstRetainedSequence') != 0 or ledger.get('droppedEvents') != 0 \
            or ledger.get('truncated') is not False \
            or not integer(ledger.get('currentManagerC'), 1) or not integer(ledger.get('currentConfirmedAdmissionC'), 1) \
            or ledger.get('currentManagerC') != action['target']['concurrency'] \
            or ledger.get('currentConfirmedAdmissionC') != action['target']['concurrency']:
        raise ValueError('manager or task ledger is not consistent')
    events = ledger.get('events')
    if not isinstance(events, list) or len(events) > 64 or ledger.get('nextSequence') != len(events):
        raise ValueError('incomplete task ledger')
    active = {}
    for sequence, event in enumerate(events):
        if not isinstance(event, dict):
            raise ValueError('invalid task event')
        task, kind = event.get('taskId'), event.get('kind')
        if event.get('sequence') != sequence or not integer(task) or event.get('activeBefore') != len(active):
            raise ValueError('contradictory task sequence')
        if kind == 'ADMITTED':
            targets = event.get('targetBrokers')
            if task in active or not isinstance(event.get('topic'), str) or not 1 <= len(event['topic']) <= 249 \
                    or not integer(event.get('partition')) or str(event.get('sourceBroker')) not in brokers \
                    or not isinstance(targets, list) or not 1 <= len(targets) <= 5 \
                    or len(set(targets)) != len(targets) or any(type(t) is not int or str(t) not in brokers for t in targets) \
                    or event['sourceBroker'] in targets:
                raise ValueError('invalid active movement topology')
            active[task] = {k: event[k] for k in ('taskId', 'topic', 'partition', 'sourceBroker', 'targetBrokers')}
        elif kind in ('COMPLETED', 'ABORTED', 'DEAD'):
            if task not in active:
                raise ValueError('task ended without admission')
            del active[task]
        elif kind != 'ABORTING' or task not in active:
            raise ValueError('unknown task transition')
        if event.get('activeAfter') != len(active):
            raise ValueError('contradictory active count')
    if control.get('activeMovements') != len(active):
        raise ValueError('control and task identities disagree')
    movements = [active[k] for k in sorted(active)]
    return {'executionId': execution, 'actionGeneration': action['actionGeneration'], 'applied': action['target'],
            'brokerIds': sorted(int(k) for k in brokers), 'movements': movements,
            'ledgerClockId': ledger['clockId'], 'ledgerOriginNanos': ledger['monotonicOriginNanos']}


def replica_requests(movements):
    keys = {(broker, m['topic'], m['partition']) for m in movements
            for broker in [m['sourceBroker'], *m['targetBrokers']]}
    return [{'brokerId': broker, 'topic': topic, 'partition': partition} for broker, topic, partition in sorted(keys)]


def sample_times(row, fresh=True):
    values = [row['times'][key] for key in TIME_KEYS]
    if not all(integer(v) for v in values) or values != sorted(values) \
            or any(values[i] >= values[i+1] for i in (0, 2, 4)):
        raise ValueError('invalid query clock bounds')
    if fresh and values[-1] - values[0] > 2_000_000_000:
        raise ValueError('query interval is too broad for a fresh physical sample')
    return values


def validated_sample(row, clock_id):
    try:
        if row.get('schemaVersion') != 1 or row.get('provenance') != PROVENANCE \
                or not clock_id or row.get('observerClockId') != clock_id or not integer(row.get('sequence'), 1):
            raise ValueError('observer identity missing')
        times = sample_times(row)
        before, after = control_state(row['controlBefore']), control_state(row['controlAfter'])
        if before != after:
            raise ValueError('generation, limits or task set changed inside query')
        actual = row['kafka']
        if actual.get('schemaVersion') != 1 or actual.get('requestId') != row['sequence'] \
                or actual.get('complete') is not True or actual.get('errors') != []:
            raise ValueError('fresh complete Admin response required')
        configs = actual.get('brokerConfigs')
        if not isinstance(configs, dict) or set(configs) != {str(b) for b in before['brokerIds']}:
            raise ValueError('all participating brokers required')
        rate = before['applied']['rateBytesPerSecond']
        if any(c.get('leaderRate') != rate or c.get('followerRate') != rate
               or c.get('leaderSource') != 'DYNAMIC_BROKER_CONFIG'
               or c.get('followerSource') != 'DYNAMIC_BROKER_CONFIG' for c in configs.values()):
            raise ValueError('actual dynamic rates disagree')
        replicas = actual.get('replicas')
        if not isinstance(replicas, list) or len(replicas) > 64:
            raise ValueError('bounded replica response required')
        measured = {}
        for replica in replicas:
            key = replica['brokerId'], replica['topic'], replica['partition']
            if key in measured or not integer(replica.get('sizeBytes')) or type(replica.get('present')) is not bool \
                    or not replica['present'] and replica['sizeBytes'] != 0:
                raise ValueError('duplicate or unknown replica measurement')
            measured[key] = replica
        expected = {(r['brokerId'], r['topic'], r['partition']) for r in replica_requests(before['movements'])}
        if set(measured) != expected:
            raise ValueError('missing or extraneous replica measurements')
        remaining = 0
        for movement in before['movements']:
            partition = movement['topic'], movement['partition']
            source = measured[(movement['sourceBroker'], *partition)]
            if not source['present']:
                raise ValueError('source replica unavailable')
            remaining += sum(max(0, source['sizeBytes'] - measured[(target, *partition)]['sizeBytes'])
                             for target in movement['targetBrokers'])
        group = hashlib.sha256(json.dumps(before['movements'], sort_keys=True, separators=(',', ':')).encode()).hexdigest()
        return {**before, 'observerClockId': clock_id, 'sequence': row['sequence'], 'times': dict(row['times']),
                'taskGroupId': group if before['movements'] else None,
                'remainingBytes': remaining if before['movements'] else None}
    except (KeyError, TypeError, AttributeError) as invalid:
        raise ValueError('incomplete observer sample') from invalid


def control_rows(rows, execution, clock_id):
    result = []
    for row in rows:
        if row.get('schemaVersion') != 1 or row.get('provenance') != PROVENANCE \
                or row.get('observerClockId') != clock_id or not integer(row.get('sequence'), 1):
            continue
        times = row.get('times') or {}
        # A successful status response is part of action history even when
        # the Kafka read or the other HTTP half is unavailable/too slow.
        for key, start, stamp in (('controlBefore', 'controlBeforeStartNanos', 'controlBeforeEndNanos'),
                                  ('controlAfter', 'controlAfterStartNanos', 'controlAfterEndNanos')):
            if not integer(times.get(start)) or not integer(times.get(stamp)) or times[start] >= times[stamp]:
                continue
            document = row.get(key) or {}
            if not isinstance(document, dict):
                continue
            control = document.get('coordinatedControl') or {}
            if control.get('schemaVersion') == 2 and control.get('executionId') == execution:
                result.append({'observerElapsedNanos': times[stamp], 'body': document})
    return result


def interval(previous, current):
    p, c = previous['times'], current['times']
    start = (p['kafkaStartNanos'] + p['kafkaEndNanos']) // 2
    end = (c['kafkaStartNanos'] + c['kafkaEndNanos']) // 2
    return {k: current[k] for k in ('executionId', 'actionGeneration', 'applied', 'observerClockId', 'taskGroupId')} | {
        'fromSequence': previous['sequence'], 'toSequence': current['sequence'],
        'intervalStartElapsedNanos': start, 'intervalEndElapsedNanos': end,
        'queryStartElapsedNanos': p['kafkaStartNanos'], 'fromQueryEndElapsedNanos': p['kafkaEndNanos'],
        'toQueryStartElapsedNanos': c['kafkaStartNanos'], 'queryEndElapsedNanos': c['kafkaEndNanos'],
        'beforeBacklogBytes': previous['remainingBytes'], 'afterBacklogBytes': current['remainingBytes'],
        'netBytesPerSecond': (previous['remainingBytes'] - current['remainingBytes']) * 1e9 / (end-start)}


def valid_effect(effect, action):
    try:
        bracket = effect['confirmationBracket']
        lower, upper = bracket['lowerElapsedNanos'], bracket['upperElapsedNanos']
        clock, group = effect['observerClockId'], effect['beforeTaskGroupId']
        if effect.get('kind') != 'ACTIVE_REPLICA_BACKLOG_CHANGE' or effect.get('clockDomain') != 'COLLECTOR' \
                or effect.get('measured') is not True or effect.get('provenance') != PROVENANCE \
                or effect['executionId'] != action['executionId'] or effect['actionGeneration'] != action['actionGeneration'] \
                or not clock or not group or group != effect['afterTaskGroupId'] \
                or bracket.get('kind') != 'CAUSAL_STATUS_BRACKET' or not integer(lower) or not integer(upper) or lower > upper:
            return False
        values = []
        before_generation = None
        for side in ('before', 'after'):
            samples = effect[side+'Samples']
            if not isinstance(samples, list) or len(samples) != 3:
                return False
            previous_end, previous_sequence = -1, -1
            for p in samples:
                times = [p[k] for k in ('queryStartElapsedNanos', 'fromQueryEndElapsedNanos',
                    'toQueryStartElapsedNanos', 'queryEndElapsedNanos')]
                start, end = p['intervalStartElapsedNanos'], p['intervalEndElapsedNanos']
                if not all(integer(v) for v in [*times, start, end, p['beforeBacklogBytes'], p['afterBacklogBytes'],
                    p['fromSequence'], p['toSequence'], p['actionGeneration']]) \
                        or not times[0] < times[1] <= times[2] < times[3] \
                        or start != (times[0]+times[1])//2 or end != (times[2]+times[3])//2 or start >= end \
                        or start < previous_end or p['toSequence'] <= previous_sequence \
                        or p['toSequence'] != p['fromSequence']+1 \
                        or p['executionId'] != action['executionId'] or p['observerClockId'] != clock or p['taskGroupId'] != group \
                        or type(p['netBytesPerSecond']) not in (int, float) or not math.isfinite(p['netBytesPerSecond']) \
                        or not math.isclose(p['netBytesPerSecond'], (p['beforeBacklogBytes']-p['afterBacklogBytes'])*1e9/(end-start), rel_tol=1e-12):
                    return False
                if side == 'before':
                    if p['applied'] != action['before'] or p['actionGeneration'] >= action['actionGeneration'] \
                            or times[3] > lower or lower-times[0] > 15_000_000_000:
                        return False
                    if before_generation is not None and before_generation != p['actionGeneration']:
                        return False
                    before_generation = p['actionGeneration']
                elif p['applied'] != action['target'] or p['actionGeneration'] != action['actionGeneration'] \
                        or times[0] < upper or times[3]-upper > 15_000_000_000:
                    return False
                previous_end, previous_sequence = end, p['toSequence']
            values.append(statistics.median(p['netBytesPerSecond'] for p in samples))
        return values[0] == effect['beforeValue'] and values[1] == effect['afterValue'] and values[0] != values[1]
    except (KeyError, TypeError, ValueError, ZeroDivisionError):
        return False


def observations(rows, actions, execution, clock_id):
    samples, intervals, readbacks = [], [], []
    previous = None
    last_sequence, last_end, last_generation = 0, -1, -1
    invalid = 0
    for row in rows:
        sequence = row.get('sequence')
        if not integer(sequence, 1) or sequence <= last_sequence:
            return {'readbacks': [], 'effects': [], 'invalidSamples': invalid+1, 'fatal': 'REUSED_OR_REGRESSED_SEQUENCE'}
        last_sequence = sequence
        try:
            known_times = [row['times'][key] for key in TIME_KEYS if key in row['times']]
            if known_times and (not all(integer(v) for v in known_times) or known_times != sorted(known_times)
                                or known_times[0] < last_end):
                raise ValueError('clock regression')
            if known_times:
                last_end = known_times[-1]
            times = sample_times(row, fresh=False)
        except (KeyError, TypeError):
            previous = None
            invalid += 1
            continue
        except ValueError:
            return {'readbacks': [], 'effects': [], 'invalidSamples': invalid+1, 'fatal': 'OBSERVER_CLOCK_INVALID'}
        try:
            current = validated_sample(row, clock_id)
            if current['executionId'] != execution:
                raise ValueError('foreign execution')
        except ValueError:
            invalid += 1
            previous = None
            continue
        if current['actionGeneration'] < last_generation:
            return {'readbacks': [], 'effects': [], 'invalidSamples': invalid+1, 'fatal': 'REGRESSED_ACTION_GENERATION'}
        last_generation = current['actionGeneration']
        samples.append(current)
        readbacks.append({'executionId': execution, 'actionGeneration': current['actionGeneration'], 'verified': True,
            'rateBytesPerSecond': current['applied']['rateBytesPerSecond'], 'concurrency': current['applied']['concurrency'],
            'brokerIds': current['brokerIds'], 'rawSource': RAW_FILE, 'provenance': PROVENANCE,
            'observerElapsedNanos': times[-1], 'sequence': sequence})
        if previous is not None and current['sequence'] == previous['sequence']+1 and current['taskGroupId'] \
                and all(previous[k] == current[k] for k in ('executionId', 'actionGeneration', 'applied', 'taskGroupId')):
            intervals.append(interval(previous, current))
        previous = current if current['remainingBytes'] is not None else None
    effects = []
    for action in actions:
        if action.get('executionId') != execution or action.get('status') != 'CONFIRMED' or action.get('coordinate') != 'RATE' \
                or not integer(action.get('actionGeneration')) or not limits(action.get('before')) or not limits(action.get('target')):
            continue
        generation = action['actionGeneration']
        before = [p for p in samples if p['actionGeneration'] < generation and p['applied'] == action['before']]
        after = [p for p in samples if p['actionGeneration'] == generation and p['applied'] == action['target']]
        if not before or not after:
            continue
        prior = max(p['actionGeneration'] for p in before)
        lower = max(p['times']['controlAfterStartNanos'] for p in before if p['actionGeneration'] == prior)
        upper = min(p['times']['controlBeforeEndNanos'] for p in after)
        for group in sorted({p['taskGroupId'] for p in before if p['taskGroupId']}):
            b = [p for p in intervals if p['taskGroupId'] == group and p['actionGeneration'] == prior
                 and p['applied'] == action['before'] and p['queryEndElapsedNanos'] <= lower][-3:]
            a = [p for p in intervals if p['taskGroupId'] == group and p['actionGeneration'] == generation
                 and p['applied'] == action['target'] and p['queryStartElapsedNanos'] >= upper][:3]
            if len(b) < 3 or len(a) < 3:
                continue
            effect = {'executionId': execution, 'actionGeneration': generation, 'measured': True,
                'kind': 'ACTIVE_REPLICA_BACKLOG_CHANGE', 'clockDomain': 'COLLECTOR', 'provenance': PROVENANCE,
                'observerClockId': clock_id, 'beforeTaskGroupId': group, 'afterTaskGroupId': group,
                'confirmationBracket': {'kind': 'CAUSAL_STATUS_BRACKET', 'lowerElapsedNanos': lower, 'upperElapsedNanos': upper},
                'beforeSamples': b, 'afterSamples': a,
                'beforeValue': statistics.median(p['netBytesPerSecond'] for p in b),
                'afterValue': statistics.median(p['netBytesPerSecond'] for p in a)}
            if valid_effect(effect, action):
                effects.append(effect)
                break
    return {'readbacks': readbacks, 'effects': effects, 'invalidSamples': invalid, 'fatal': None}


def observer_status(rows, result, receipt, clock_id):
    healthy = receipt.get('schemaVersion') == 1 and receipt.get('provenance') == PROVENANCE \
        and bool(clock_id) and receipt.get('observerClockId') == clock_id \
        and receipt.get('passed') is True and receipt.get('helperClosed') is True \
        and receipt.get('helperExitCode') == 0 and receipt.get('stopRequested') is True \
        and receipt.get('samples') == len(rows) and bool(result['readbacks']) and result['fatal'] is None
    return {'healthy': healthy, 'clockDomain': 'COLLECTOR', 'observerClockId': clock_id,
        'invalidSamples': result['invalidSamples'], 'sampleCount': len(rows), 'fatal': result['fatal'], 'rawSource': RAW_FILE}


class WorkerProtocolError(RuntimeError):
    pass


class AdminWorker:
    """One JVM, one outstanding request; partial/late lines are never reused."""
    def __init__(self, command, stderr):
        self.process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=stderr)
        self.buffer = bytearray()
        self.failed = False
        try:
            ready = self.read(10)
            if ready != {'schemaVersion': 1, 'ready': True}:
                raise ValueError('Admin helper did not become ready')
        except Exception:
            self.close()
            raise

    def read(self, timeout):
        deadline = time.monotonic() + timeout
        while b'\n' not in self.buffer:
            remaining = deadline-time.monotonic()
            if remaining <= 0 or not select.select([self.process.stdout], [], [], remaining)[0]:
                raise TimeoutError('Admin helper response deadline')
            chunk = os.read(self.process.stdout.fileno(), 65536)
            if not chunk:
                raise ValueError('Admin helper exited before its response')
            self.buffer.extend(chunk)
            if len(self.buffer) > 1024*1024:
                raise ValueError('oversized Admin helper response')
        line, _, self.buffer = self.buffer.partition(b'\n')
        return json.loads(line)

    def query(self, sequence, broker_ids, replicas):
        if self.failed:
            raise WorkerProtocolError('Admin helper protocol is poisoned; create a new worker')
        request = {'schemaVersion': 1, 'requestId': sequence, 'brokerIds': broker_ids, 'replicas': replicas}
        try:
            self.process.stdin.write(json.dumps(request, separators=(',', ':')).encode()+b'\n')
            self.process.stdin.flush()
            reply = self.read(2)
            if not isinstance(reply, dict) or reply.get('schemaVersion') != 1 or reply.get('requestId') != sequence:
                raise ValueError('late or mismatched Admin helper response')
            return reply
        except (ValueError, OSError) as invalid:
            self.failed = True
            raise WorkerProtocolError(str(invalid)) from invalid

    def close(self):
        try:
            try:
                self.process.stdin.close()
            except BrokenPipeError:
                pass
            try:
                return self.process.wait(timeout=4)
            except subprocess.TimeoutExpired:
                self.process.terminate()
                try:
                    self.process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    self.process.kill()
                    self.process.wait(timeout=2)
                raise ValueError('Admin helper did not exit on EOF')
        finally:
            self.process.stdout.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--cc-url', required=True)
    parser.add_argument('--bootstrap', required=True)
    parser.add_argument('--java', required=True)
    parser.add_argument('--classpath', required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--origin', type=int, required=True)
    parser.add_argument('--clock-id', required=True)
    parser.add_argument('--max-output-mib', type=int, choices=(32, 128), default=32)
    args = parser.parse_args(argv)
    if os.name != 'posix' or not args.cc_url.startswith('http://127.0.0.1:') or args.origin < 0:
        parser.error('Linux and an owned loopback CC endpoint required')
    output = args.output.resolve()
    stop_file = output/'observer.stop'
    stopped = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stopped.set())
    def done():
        return stopped.is_set() or stop_file.exists()
    def elapsed():
        return time.monotonic_ns()-args.origin
    def status():
        with urlopen(args.cc_url, timeout=1) as response:
            data = response.read(2*1024*1024+1)
            if len(data) > 2*1024*1024:
                raise ValueError('oversized CC response')
            return json.loads(data)
    worker = None
    summary = {'schemaVersion': 1, 'provenance': PROVENANCE, 'observerClockId': args.clock_id,
        'targetPeriodNanos': 250_000_000, 'samples': 0, 'validSamples': 0, 'sampleErrors': 0,
        'startedElapsedNanos': elapsed(), 'helperClosed': False, 'failure': None,
        'maxOutputBytes': args.max_output_mib*1024*1024}
    code = 1
    try:
        with (output/'observer-helper.log').open('xb') as errors, (output/RAW_FILE).open('x') as raw:
            worker = AdminWorker([args.java, '-Xmx128m', '-cp', args.classpath, 'KafkaRecoveryObserver', args.bootstrap], errors)
            sequence, warmups = 0, []
            for _ in range(3):
                sequence += 1
                reply = worker.query(sequence, list(range(1, 7)), [])
                warmups.append(reply)
                if reply.get('complete') is True and set(reply.get('brokerConfigs', {})) == {str(i) for i in range(1, 7)}:
                    break
                stopped.wait(.25)
            else:
                raise ValueError('Admin warmup never completed against six live brokers')
            ready = output/'observer-ready.json.part'
            ready.write_text(json.dumps({'ready': True, 'warmupResponses': warmups,
                'observerClockId': args.clock_id, 'originNanos': args.origin, 'helperPid': worker.process.pid}))
            ready.replace(output/'observer-ready.json')
            while not done():
                iteration = time.monotonic()
                sequence += 1
                row = {'schemaVersion': 1, 'provenance': PROVENANCE, 'observerClockId': args.clock_id,
                       'sequence': sequence, 'times': {}}
                valid = False
                try:
                    row['times']['controlBeforeStartNanos'] = elapsed()
                    row['controlBefore'] = status()
                    row['times']['controlBeforeEndNanos'] = elapsed()
                    state = control_state(row['controlBefore'])
                    row['times']['kafkaStartNanos'] = elapsed()
                    row['kafka'] = worker.query(sequence, state['brokerIds'], replica_requests(state['movements']))
                    row['times']['kafkaEndNanos'] = elapsed()
                    row['times']['controlAfterStartNanos'] = elapsed()
                    row['controlAfter'] = status()
                    row['times']['controlAfterEndNanos'] = elapsed()
                    validated_sample(row, args.clock_id)
                    valid = True
                except (KeyError, TypeError, ValueError, OSError) as error:
                    row['unavailable'] = str(error)
                    # CC HTTP failures leave an unavailable frame. Lost/late
                    # helper responses raise WorkerProtocolError and are fatal.
                    if worker.process.poll() is not None:
                        raise
                if done():
                    break
                line = json.dumps(row, separators=(',', ':'))+'\n'
                if summary['samples'] >= 8000 or raw.tell()+len(line.encode()) > summary['maxOutputBytes']:
                    raise ValueError('independent observer output bound exceeded')
                raw.write(line)
                raw.flush()
                summary['samples'] += 1
                summary['validSamples' if valid else 'sampleErrors'] += 1
                stopped.wait(max(0, .25-(time.monotonic()-iteration)))
            code = 0
    except Exception as error:
        summary['failure'] = type(error).__name__+': '+str(error)
    finally:
        if worker is not None:
            try:
                summary['helperExitCode'] = worker.close()
                summary['helperClosed'] = summary['helperExitCode'] == 0
            except Exception as error:
                summary['failure'] = type(error).__name__+': '+str(error)
                code = 1
        summary['stoppedElapsedNanos'] = elapsed()
        summary['stopRequested'] = done()
        summary['passed'] = code == 0 and summary['helperClosed'] and summary['failure'] is None
        (output/'observer-summary.json').write_text(json.dumps(summary))
    return code


if __name__ == '__main__':
    raise SystemExit(main())
