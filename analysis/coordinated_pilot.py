"""Audit predeclared actuator pilots without treating Kafka ACK as physical effect.

CLI: python -m analysis.coordinated_pilot EVIDENCE_DIR --output NEW_OUT_DIR
"""
import argparse
import csv
import hashlib
import importlib.util
import json
import math
from pathlib import Path
import re
import statistics

from .coordinated_metrics import analyze_run, duration_seconds, integrate_slo, reaction_delays

NANOS = 1_000_000_000
MIB = 1024 * 1024
PILOT_CASES = {'r-step', 'c-step', 'no-recovery', 'dataset-duration'}


def _number(value, name, *, nonnegative=True):
    if type(value) not in (int, float) or not math.isfinite(value) or nonnegative and value < 0:
        raise ValueError(f'{name} must be finite numeric' + (' and nonnegative' if nonnegative else ''))
    return value


def effect_delay(samples, confirmed_s, baseline, target, tolerance, *, max_gap_s=None):
    """Return first target-band sample's delay, once the next sample confirms it.

    Samples are strictly time-ordered ``(elapsed_seconds, measured_value)`` pairs
    in the confirmation clock domain. ``tolerance`` is a relative fraction of
    ``target``: both endpoints of target*(1 +/- tolerance) are included. Unknown
    values (None), out-of-band samples and explicit excessive gaps break a pair.
    Negative net-progress observations are valid, unlike negative bounds/time.
    A missing confirmation or baseline already inside the target band cannot
    identify an effect. This observation does not establish exact causal onset.
    The caller must enforce experiment identity and measurement applicability.
    """
    if confirmed_s is not None:
        _number(confirmed_s, 'confirmed_s')
    for name, value in (('baseline', baseline), ('target', target), ('tolerance', tolerance)):
        _number(value, name)
    if max_gap_s is not None and _number(max_gap_s, 'max_gap_s') <= 0:
        raise ValueError('max_gap_s must be positive')
    lower, upper = target * (1 - tolerance), target * (1 + tolerance)
    if not math.isfinite(lower) or not math.isfinite(upper):
        raise ValueError('target tolerance band must be finite')
    identifiable = confirmed_s is not None and not lower <= baseline <= upper
    result, candidate, previous_s = None, None, None
    for elapsed_s, value in samples:
        _number(elapsed_s, 'sample time')
        if previous_s is not None and elapsed_s <= previous_s:
            raise ValueError('sample times must strictly increase')
        gap = elapsed_s - previous_s if previous_s is not None else None
        previous_s = elapsed_s
        if value is not None:
            _number(value, 'measured value', nonnegative=False)
        if result is not None or not identifiable or elapsed_s < confirmed_s:
            continue
        if value is None or not lower <= value <= upper:
            candidate = None
        elif candidate is not None and (max_gap_s is None or gap <= max_gap_s):
            result = candidate - confirmed_s
        else:
            candidate = elapsed_s
    return result


def _integer(value, name, minimum=0):
    if type(value) is not int or value < minimum:
        raise ValueError(f'{name} must be an integer >= {minimum}')
    return value


def _sha(path):
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(block)
    return digest.hexdigest()


def _observer():
    path = Path(__file__).resolve().parents[1] / 'infrastructure/tests/fast_recovery_observer.py'
    spec = importlib.util.spec_from_file_location('pilot_independent_observer', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _json(path):
    return json.loads(path.read_text(encoding='utf-8-sig'))


def _jsonl(path):
    return [json.loads(line) for line in path.read_text(encoding='utf-8-sig').splitlines() if line.strip()]


def _inside(root, value):
    if not isinstance(value, str) or not value or Path(value).is_absolute():
        raise ValueError('artifact paths must be nonempty and relative to the evidence directory')
    path = (root / value).resolve()
    if not path.is_relative_to(root.resolve()):
        raise ValueError('artifact path escapes evidence directory')
    return path


def _frames(rows):
    previous = -1
    for row in rows:
        stamp = _integer(row['observerElapsedNanos'], 'observerElapsedNanos')
        unknown = row.get('body') is None and row.get('unavailable') == 'HTTP_REQUEST_FAILED'
        if stamp <= previous or not (isinstance(row.get('body'), dict) or unknown):
            raise ValueError('collector rows must have increasing times and object bodies')
        if 'observerStartElapsedNanos' in row and not 0 <= _integer(row['observerStartElapsedNanos'], 'query start') < stamp:
            raise ValueError('collector query bounds regress')
        previous = stamp
    return rows


def pilot_actions(case, controls, action_events, protocol):
    """Qualify scripted targets and holds solely in their CC execution clock."""
    axis = 'RATE' if case == 'r-step' else 'CONCURRENCY'
    expected = protocol['rateStepsMiBps'] if case == 'r-step' else protocol['concurrencySteps']
    if len(expected) != 4:
        raise ValueError('pilot protocol must declare exactly four steps')
    candidates, completions, executions = {}, set(), set()
    flags_seen, reasons = set(), []
    all_events = list(action_events)
    for row in _frames(controls):
        control = (row['body'] or {}).get('coordinatedControl') or {}
        if control.get('phase') == 'CONTROL_ERROR':
            reasons.append('PILOT_CONTROL_ERROR_OBSERVED:'+str(control.get('lastDecisionReason')))
        action = control.get('lastAction') or {}
        if str(action.get('reason', '')).startswith('ACTUATOR_PILOT_'):
            flags_seen.update(control.get('qualityFlags') or [])
            all_events.append(dict(executionId=control.get('executionId'), action=action))
        for effect in control.get('effects') or []:
            if effect.get('outcome') == 'ACTUATOR_PILOT_COMPLETE':
                all_events.append(dict(executionId=control.get('executionId'), eventType='EFFECT', effect=effect))
    for event in all_events:
        action = event.get('action') or {}
        match = re.fullmatch(r'ACTUATOR_PILOT_(RATE|CONCURRENCY)_STEP_([0-3])', action.get('reason', ''))
        if match and action.get('status') == 'CONFIRMED':
            if match[1] != axis:
                raise ValueError('pilot action belongs to a different scripted coordinate')
            execution = action.get('executionId')
            if not execution or event.get('executionId', execution) != execution:
                raise ValueError('pilot action execution mismatch')
            executions.add(execution)
            index = int(match[2])
            core = {key: action.get(key) for key in ('executionId', 'actionGeneration', 'coordinate', 'reason',
                'before', 'target', 'decidedElapsedNanos', 'applyStartedElapsedNanos', 'confirmedElapsedNanos', 'brokerStatuses')}
            if index in candidates and candidates[index] != core:
                raise ValueError('conflicting confirmed scripted step')
            for key in ('actionGeneration', 'decidedElapsedNanos', 'applyStartedElapsedNanos', 'confirmedElapsedNanos'):
                _integer(core[key], key)
            if not core['decidedElapsedNanos'] <= core['applyStartedElapsedNanos'] <= core['confirmedElapsedNanos']:
                raise ValueError('pilot CC action stages regress')
            statuses = core['brokerStatuses']
            if not isinstance(statuses, dict) or not statuses or any(value != 'CONFIRMED' for value in statuses.values()):
                raise ValueError('pilot step lacks confirmed participating brokers')
            target = core['target']
            if (not isinstance(target, dict) or
                target.get('rateBytesPerSecond') != (expected[index] * MIB if axis == 'RATE' else protocol['fixedRateMiBpsForConcurrency'] * MIB) or
                target.get('concurrency') != (protocol['fixedConcurrencyForRate'] if axis == 'RATE' else expected[index])):
                raise ValueError('scripted action differs from frozen pilot target')
            candidates[index] = core
        effect = event.get('effect') or {}
        if effect.get('outcome') == 'ACTUATOR_PILOT_COMPLETE':
            completions.add((event.get('executionId'), _integer(effect.get('observedElapsedNanos'), 'pilot completion elapsed')))
    if len(executions) > 1:
        raise ValueError('scripted steps belong to multiple executions')
    execution = next(iter(executions), None)
    actions = [candidates[index] for index in sorted(candidates)]
    if set(candidates) != set(range(4)):
        reasons.append('FOUR_CONFIRMED_SCRIPTED_STEPS_MISSING')
    if 'ACTUATOR_PILOT' not in flags_seen:
        reasons.append('PILOT_PROFILE_FLAG_MISSING')
    if any(actions[i]['actionGeneration'] >= actions[i+1]['actionGeneration'] for i in range(len(actions)-1)):
        raise ValueError('scripted action generations regress')
    if any(actions[i+1]['before'] != actions[i]['target'] or actions[i+1]['coordinate'] != axis
           for i in range(len(actions)-1)):
        raise ValueError('scripted target chain or coordinate differs')
    hold = _number(protocol['stepHoldSeconds'], 'stepHoldSeconds') * NANOS
    if any(actions[i+1]['decidedElapsedNanos'] - actions[i]['confirmedElapsedNanos'] < hold for i in range(len(actions)-1)):
        reasons.append('SCRIPTED_STEP_HOLD_TOO_SHORT')
    own_complete = [stamp for owner, stamp in completions if owner == execution]
    completion = min(own_complete) if own_complete else None
    if len(actions) != 4 or completion is None or completion - actions[-1]['confirmedElapsedNanos'] < hold:
        reasons.append('LAST_STEP_HOLD_NOT_CONFIRMED_BY_CC_COMPLETION')
    return dict(executionId=execution, actions=actions, completeElapsedNanos=completion,
                clockDomain=f'cc:{execution}' if execution else None, reasons=reasons,
                stages=reaction_delays(all_events))


def progress_observations(raw, execution, clock_id, definition):
    """Backlog differences over the declared window; gaps/cohort changes stay gaps."""
    observer = _observer()
    validated, points, history, previous, invalid = [], [], [], None, 0
    last_sequence, last_end, last_point = 0, -1, -math.inf
    window = _number(definition['progressWindowSeconds'], 'progressWindowSeconds') * NANOS
    cadence = _number(definition['progressSampleSeconds'], 'progressSampleSeconds') * NANOS
    maximum_gap = _number(definition['maxSampleGapSeconds'], 'maxSampleGapSeconds') * NANOS
    if definition['consecutiveSamples'] != 2:
        raise ValueError('this pilot requires two consecutive measured response samples')
    if min(window, cadence, maximum_gap) <= 0:
        raise ValueError('positive physical sampling/window/gap settings required')
    for row in raw:
        sequence = _integer(row.get('sequence'), 'independent sequence', 1)
        if sequence <= last_sequence:
            raise ValueError('independent source sequences regress or repeat')
        last_sequence = sequence
        known = [row.get('times', {}).get(key) for key in observer.TIME_KEYS if key in row.get('times', {})]
        if known and (any(type(value) is not int or value < 0 for value in known) or known != sorted(known) or known[0] < last_end):
            raise ValueError('independent collector clock regressed')
        if known:
            last_end = known[-1]
        try:
            current = observer.validated_sample(row, clock_id)
            if current['executionId'] != execution:
                raise ValueError('foreign independent execution')
        except ValueError:
            invalid += 1
            previous, history = None, []
            continue
        validated.append(current)
        start, end = current['times']['kafkaStartNanos'], current['times']['kafkaEndNanos']
        stamp = (start + end) / 2
        if (previous is None or sequence != previous['sequence']+1 or
            any(previous[key] != current[key] for key in ('executionId', 'taskGroupId', 'actionGeneration', 'applied')) or
            start - previous['times']['kafkaEndNanos'] > maximum_gap):
            history = []
        history.append(current)
        if current['taskGroupId'] is not None and current['remainingBytes'] is not None and stamp-last_point >= cadence:
            eligible = [sample for sample in history
                        if stamp - (sample['times']['kafkaStartNanos']+sample['times']['kafkaEndNanos'])/2 >= window]
            if eligible:
                before = eligible[-1]
                earlier = (before['times']['kafkaStartNanos']+before['times']['kafkaEndNanos'])/2
                points.append(dict(elapsedSeconds=stamp/NANOS,
                    windowStartSeconds=earlier/NANOS, queryEndSeconds=end/NANOS,
                    netBytesPerSecond=(before['remainingBytes']-current['remainingBytes'])*NANOS/(stamp-earlier),
                    taskGroupId=current['taskGroupId'], actionGeneration=current['actionGeneration'],
                    applied=current['applied'], executionId=execution, observerClockId=clock_id,
                    fromSequence=before['sequence'], toSequence=current['sequence']))
                last_point = stamp
            # Keep one sample immediately preceding the window plus newer points.
            older = [i for i, sample in enumerate(history)
                     if (sample['times']['kafkaStartNanos']+sample['times']['kafkaEndNanos'])/2 <= stamp-window]
            if older:
                history = history[max(older):]
        previous = current
    return dict(samples=validated, progress=points, invalidSamples=invalid,
                clockDomain=f'collector:{clock_id}', progressWindowSeconds=window/NANOS,
                interpretation='ACTIVE_REPLICA_BACKLOG_WINDOW_INCLUDES_OBSERVATION_LAG_NOT_EXACT_PHYSICAL_ONSET')


def rate_effects(actions, observed, definition):
    """Test a declared proportional-P hypothesis; R is not total cluster P."""
    samples, progress = observed['samples'], observed['progress']
    minimum = _integer(definition['minBaselineSamples'], 'minBaselineSamples', 1)
    results = []
    for action in actions[1:]:
        generation = action['actionGeneration']
        before = [sample for sample in samples if sample['actionGeneration'] < generation
                  and sample['applied'] == action['before']]
        after = [sample for sample in samples if sample['actionGeneration'] == generation
                 and sample['applied'] == action['target']]
        result = dict(actionGeneration=generation, status='UNKNOWN', reason='CONFIRMATION_BRACKET_MISSING',
                      effectDelayIntervalSeconds=None, configReadbackDelayIntervalSeconds=None,
                      hypothesis='MEDIAN_PREVIOUS_NET_PROGRESS_TIMES_RATE_RATIO_NOT_GLOBAL_RATE_GUARANTEE')
        if not before or not after:
            results.append(result)
            continue
        prior = max(sample['actionGeneration'] for sample in before)
        before = [sample for sample in before if sample['actionGeneration'] == prior]
        lower = max(sample['times']['controlAfterStartNanos'] for sample in before)
        upper = min(sample['times']['controlBeforeEndNanos'] for sample in after)
        if lower > upper:
            raise ValueError('collector confirmation bracket regresses')
        result['confirmationBracket'] = dict(lowerElapsedNanos=lower, upperElapsedNanos=upper,
                                             clockDomain=observed['clockDomain'])
        first = min(after, key=lambda sample: sample['times']['kafkaEndNanos'])
        result['configReadbackDelayIntervalSeconds'] = dict(
            lower=max(0, first['times']['kafkaStartNanos']-upper)/NANOS,
            upper=(first['times']['kafkaEndNanos']-lower)/NANOS)
        result['reason'] = 'SAME_COHORT_BASELINE_OR_RESPONSE_MISSING'
        candidates = []
        for group in sorted({sample['taskGroupId'] for sample in before if sample['taskGroupId']}):
            b = [point for point in progress if point['taskGroupId'] == group
                 and point['actionGeneration'] == prior and point['applied'] == action['before']
                 and point['queryEndSeconds'] <= lower/NANOS][-minimum:]
            a = [point for point in progress if point['taskGroupId'] == group
                 and point['actionGeneration'] == generation and point['applied'] == action['target']
                 and point['windowStartSeconds'] >= upper/NANOS]
            if len(b) < minimum or len(a) < 2:
                continue
            baseline = statistics.median(point['netBytesPerSecond'] for point in b)
            if baseline <= 0:
                result['reason'] = 'NONPOSITIVE_BASELINE_PROGRESS'
                continue
            target = baseline * action['target']['rateBytesPerSecond'] / action['before']['rateBytesPerSecond']
            delay = effect_delay([(p['elapsedSeconds'], p['netBytesPerSecond']) for p in a],
                                 upper/NANOS, baseline, target, definition['relativeTolerance'],
                                 max_gap_s=definition['maxSampleGapSeconds'])
            candidate = dict(taskGroupId=group, baselineNetBytesPerSecond=baseline,
                             targetNetBytesPerSecond=target, beforeSamples=b, afterSamples=a,
                             effectDelayIntervalSeconds=None if delay is None else
                             dict(lower=delay, upper=delay+(upper-lower)/NANOS))
            candidates.append(candidate)
        confirmed = [candidate for candidate in candidates if candidate['effectDelayIntervalSeconds'] is not None]
        result['cohortComparisons'] = candidates
        if confirmed:
            chosen = min(confirmed, key=lambda candidate: candidate['effectDelayIntervalSeconds']['lower'])
            result.update(status='OBSERVED_PROPORTIONAL_RESPONSE', reason=None,
                          effectDelayIntervalSeconds=chosen['effectDelayIntervalSeconds'],
                          taskGroupId=chosen['taskGroupId'])
        elif candidates:
            result['reason'] = 'PROPORTIONAL_RESPONSE_NOT_OBSERVED_RESOURCE_SATURATION_OR_OTHER_CAUSE_NOT_EXCLUDED'
        results.append(result)
    return results


def admission_ledger(controls, execution):
    """Merge complete retained snapshots; never infer starts from C itself."""
    events, origin, stop = {}, None, None
    for row in controls:
        ledger = (row['body'] or {}).get('coordinatedTaskEvents') or {}
        if ledger.get('executionId') != execution:
            continue
        if (ledger.get('clockId') != f'{execution}:coordinated' or ledger.get('firstRetainedSequence') != 0
            or ledger.get('droppedEvents') != 0 or ledger.get('truncated') is not False):
            raise ValueError('complete same-execution CC admission clock/ledger required')
        current_origin = _integer(ledger.get('monotonicOriginNanos'), 'CC ledger origin')
        if origin is not None and current_origin != origin:
            raise ValueError('CC ledger origin changed within execution')
        origin = current_origin
        for event in ledger.get('events', []):
            sequence = _integer(event.get('sequence'), 'admission sequence')
            if sequence in events and events[sequence] != event:
                raise ValueError('contradictory admission event')
            events[sequence] = event
        if ledger.get('stopMark') is not None:
            if stop is not None and stop != ledger['stopMark']:
                raise ValueError('conflicting stop mark')
            stop = ledger['stopMark']
    if not events:
        return dict(events=[], stopMark=stop, clockDomain=None, complete=False)
    ordered = [events[index] for index in sorted(events)]
    if sorted(events) != list(range(len(events))):
        raise ValueError('admission ledger has missing event sequences')
    active, previous = set(), -1
    for event in ordered:
        elapsed = _integer(event.get('elapsedNanos'), 'CC admission time')
        if elapsed < previous or event.get('activeBefore') != len(active):
            raise ValueError('admission clock/count sequence contradicts history')
        previous = elapsed
        task = _integer(event.get('taskId'), 'admission task')
        if event.get('kind') == 'ADMITTED':
            if task in active:
                raise ValueError('task admitted twice')
            active.add(task)
        elif event.get('kind') in {'COMPLETED', 'ABORTED', 'DEAD'}:
            if task not in active:
                raise ValueError('task ended without admission')
            active.remove(task)
        elif event.get('kind') != 'ABORTING' or task not in active:
            raise ValueError('unknown admission transition')
        if event.get('activeAfter') != len(active):
            raise ValueError('admission count differs from actual task identities')
    return dict(events=ordered, stopMark=stop, clockDomain=f'cc:{execution}', complete=True)


def concurrency_effects(actions, ledger, completion):
    results = []
    events = ledger['events']
    stop = (ledger.get('stopMark') or {}).get('elapsedNanos', math.inf)
    for index, action in enumerate(actions[1:], 1):
        at = action['confirmedElapsedNanos']
        end = actions[index+1]['confirmedElapsedNanos'] if index+1 < len(actions) else stop
        target, before = action['target']['concurrency'], action['before']['concurrency']
        relevant = [e for e in events if at <= e['elapsedNanos'] < end]
        result = dict(actionGeneration=action['actionGeneration'], clockDomain=ledger['clockDomain'],
            firstPostConfirmationAdmissionSeconds=None, additionalConcurrencyDelaySeconds=None,
            naturalDrainDelaySeconds=None, status='UNKNOWN', reason='LEDGER_UNAVAILABLE')
        if not ledger['complete']:
            results.append(result)
            continue
        admitted = [e for e in relevant if e['kind'] == 'ADMITTED']
        if admitted:
            result['firstPostConfirmationAdmissionSeconds'] = (admitted[0]['elapsedNanos']-at)/NANOS
        if target > before:
            added = [e for e in admitted if e['activeAfter'] > before
                     and e.get('actualManagerC') == target and e.get('confirmedAdmissionC') == target]
            if added:
                result.update(status='OBSERVED_ADDITIONAL_CONCURRENCY', reason=None,
                    additionalConcurrencyDelaySeconds=(added[0]['elapsedNanos']-at)/NANOS)
            else:
                result['reason'] = 'ADDITIONAL_CONCURRENCY_NOT_OBSERVED'
        else:
            illegal = [e for e in admitted if e['activeBefore'] >= target or
                       e.get('actualManagerC') != target or e.get('confirmedAdmissionC') != target]
            aborted = [e for e in relevant if e['kind'] in {'ABORTING', 'ABORTED', 'DEAD'}]
            if illegal or aborted:
                result.update(status='INVALID', reason='ADMISSION_GATE_OR_NATURAL_DRAIN_VIOLATED')
            else:
                preceding = [e for e in events if e['elapsedNanos'] <= at]
                already_within = bool(preceding) and preceding[-1]['activeAfter'] <= target
                drained = [e for e in relevant if e['kind'] == 'COMPLETED' and e['activeAfter'] <= target]
                result.update(status='GATE_OBSERVED_DRAIN_CENSORED', reason='NATURAL_DRAIN_NOT_OBSERVED',
                              noAdmissionWhileAtOrAboveTarget=True)
                if drained:
                    result.update(status='OBSERVED_NATURAL_DRAIN', reason=None,
                        naturalDrainDelaySeconds=(drained[0]['elapsedNanos']-at)/NANOS)
                elif already_within:
                    result.update(status='ALREADY_WITHIN_TARGET', reason=None, naturalDrainDelaySeconds=0)
        results.append(result)
    return results


def _classification_spans(rows, start, end, slo, age):
    spans, cursor = [], start
    for index, row in enumerate(rows):
        left = max(start, row['elapsed_s'])
        right = min(end, row['elapsed_s']+age,
                    rows[index+1]['elapsed_s'] if index+1 < len(rows) else end,
                    row.get('valid_until_s',end))
        if right <= left:
            continue
        if left > cursor:
            spans.append(dict(start=cursor, end=left, state='UNKNOWN'))
        latency, errors = row['p99_ms'], row['error_rate']
        state = ('BAD' if latency is not None and latency > slo['produceP99Ms'] or
                 errors is not None and errors > slo['maxErrorRate'] else
                 'HEALTHY' if latency is not None and errors is not None else 'UNKNOWN')
        spans.append(dict(start=left, end=right, state=state))
        cursor = right
    if cursor < end:
        spans.append(dict(start=cursor, end=end, state='UNKNOWN'))
    merged = []
    for span in spans:
        if merged and merged[-1]['state'] == span['state'] and merged[-1]['end'] == span['start']:
            merged[-1]['end'] = span['end']
        else:
            merged.append(dict(span))
    return merged


def source_quality(source_rows, markers, spec, quality, request_analysis, *, archive_snapshots=None, evaluation_bounds=None):
    """Retrospective source-clock SLO trace; never turn missing coverage into zero."""
    by_kind = {}
    for row in markers:
        marker = row['sourceMarker']
        if marker['kind'] in by_kind and by_kind[marker['kind']] != marker:
            raise ValueError('conflicting source horizon/phase marker')
        by_kind[marker['kind']] = marker
    if not {'H_START', 'H_END'}.issubset(by_kind):
        return dict(status='CONTROL_UNKNOWN', admittedForActuatorPilot=False, fullHSloSatisfied=None,
                    reasons=['SOURCE_HORIZON_MARKERS_MISSING'], trace=[], rates=[])
    start_marker, end_marker = by_kind['H_START'], by_kind['H_END']
    identity = start_marker['loadSessionId'], start_marker['sourceInstanceId']
    if any((m['loadSessionId'], m['sourceInstanceId']) != identity for m in by_kind.values()):
        raise ValueError('source marker instance/session changed')
    start, end = start_marker['sourceElapsedNanos']/NANOS, end_marker['sourceElapsedNanos']/NANOS
    available_end=end
    if evaluation_bounds is not None:
        left=_integer(evaluation_bounds['startElapsedNanos'],'evaluation start')/NANOS
        right=_integer(evaluation_bounds['endElapsedNanos'],'evaluation end')/NANOS
        if left!=start or not start<right<=end:
            raise ValueError('evaluation bounds must start at original H_START and remain within original H_END')
        available_end=right
        end=_integer(evaluation_bounds.get('targetEndElapsedNanos',evaluation_bounds['endElapsedNanos']),'target evaluation end')/NANOS
        if end<available_end:raise ValueError('target H cannot end before available H')
    if end <= start:
        raise ValueError('source horizon must be positive')
    settings = spec['recovery']['control']['observation']
    age = duration_seconds(settings.get('maxSnapshotAge', settings.get('maxDataAge')))
    minimum_success = settings['minSuccessfulSamples']
    rows, rates, seen, control_hashes = [], [], {}, set()
    previous_seq, previous_elapsed, previous_counts, backlog_run = -1, -1, None, 0
    excessive_backlog, rates_missing = False, False
    max_backlog, tolerated_backlog = None, 0
    unavailable, unavailable_spans, pending_http, last_source_elapsed = [], [], False, None
    collector=_frames(source_rows)
    if archive_snapshots is None:
        publications=((frame,frame['body']) for frame in collector)
    else:
        archive={};previous_time=-1
        for expected,body in enumerate(archive_snapshots):
            if not isinstance(body,dict) or body.get('schemaVersion')!=2 \
                    or (body.get('loadSessionId'),body.get('sourceInstanceId'))!=identity \
                    or type(body.get('snapshotSequence')) is not int or body['snapshotSequence']!=expected \
                    or type(body.get('sourceElapsedNanos')) is not int or body['sourceElapsedNanos']<=previous_time:
                raise ValueError('complete contiguous same-source publication archive required')
            previous_time=body['sourceElapsedNanos'];archive[expected]=body
        if not archive:raise ValueError('source publication archive is empty')
        for frame in collector:
            body=frame['body']
            if isinstance(body,dict) and body.get('schemaVersion')==2 and body!=archive.get(body.get('snapshotSequence')):
                raise ValueError('collector source body differs from original publication archive')
        publications=((None,body) for body in archive.values())
    for frame,body in publications:
        if body is None:
            unavailable.append(dict(observerStartElapsedNanos=frame.get('observerStartElapsedNanos'),
                                    observerElapsedNanos=frame['observerElapsedNanos'],clockDomain='COLLECTOR'))
            pending_http = True
            continue
        if body.get('schemaVersion') != 2:
            continue
        if (body.get('loadSessionId'), body.get('sourceInstanceId')) != identity:
            raise ValueError('source samples differ from owned Runner horizon markers')
        seq = _integer(body.get('snapshotSequence'), 'source snapshot sequence')
        elapsed = _integer(body.get('sourceElapsedNanos'), 'source elapsed') / NANOS
        if seq in seen:
            if seen[seq] != body:
                raise ValueError('reused source sequence has changed contents')
            continue
        if seq <= previous_seq or elapsed <= previous_elapsed:
            raise ValueError('source sequence or monotonic clock regressed')
        seen[seq], previous_seq, previous_elapsed = body, seq, elapsed
        if pending_http and last_source_elapsed is not None:
            unavailable_spans.append(dict(startSourceSeconds=last_source_elapsed,endSourceSeconds=elapsed))
        pending_http, last_source_elapsed = False, elapsed
        if not start <= elapsed <= available_end:
            continue
        control_hashes.add(body.get('controlHash'))
        slo = body.get('slo') or {}
        completed = _integer(slo.get('completed'), 'source completed')
        successful = _integer(slo.get('successful'), 'source successful')
        errors = _integer(slo.get('errors'), 'source errors')
        if successful+errors != completed:
            raise ValueError('source completion counts contradict one another')
        flags = body.get('qualityFlags') or []
        p99 = slo.get('p99Ms') if successful >= minimum_success else None
        if p99 is not None:
            _number(p99, 'source p99')
        ratio = errors/completed if completed else None
        if any(flag in {'OBSERVATION_BUFFER_OVERFLOW', 'LATE_OBSERVATIONS'} for flag in flags):
            p99 = ratio = None
        rows.append(dict(elapsed_s=elapsed, p99_ms=p99, error_rate=ratio, completed_count=completed))
        rate = body.get('rates') or {}
        required = ('planned', 'actuallySubmitted', 'completed', 'successful', 'offeredRps',
                    'submittedRps', 'completedRps', 'successfulRps')
        if any(rate.get(key) is None for key in required):
            rates_missing = True
            rates.append(dict(sourceElapsedSeconds=elapsed, available=False))
            continue
        for key in required:
            _number(rate[key], f'source rate {key}')
        counts = tuple(_integer(rate[key], f'source count {key}') for key in required[:4])
        if counts[1] > counts[0] or counts[3] > counts[2] or previous_counts and any(c < p for c, p in zip(counts, previous_counts)):
            raise ValueError('generator counters regress or contradict one another')
        previous_counts = counts
        backlog = counts[0]-counts[1]
        max_backlog = backlog if max_backlog is None else max(max_backlog, backlog)
        tolerated_backlog += int(backlog > 0 and backlog <= quality['maxSchedulingBacklogRequests'])
        backlog_run = backlog_run+1 if backlog > quality['maxSchedulingBacklogRequests'] else 0
        excessive_backlog |= backlog_run > quality['maxConsecutiveBacklogSnapshots']
        rates.append(dict(sourceElapsedSeconds=elapsed, available=True, schedulingBacklogRequests=backlog, **rate))
    if pending_http and last_source_elapsed is not None and last_source_elapsed < end:
        unavailable_spans.append(dict(startSourceSeconds=last_source_elapsed,endSourceSeconds=end))
    for row in rows:
        if available_end<end:row['valid_until_s']=min(row.get('valid_until_s',end),available_end)
        for unavailable_span in unavailable_spans:
            if unavailable_span['startSourceSeconds'] <= row['elapsed_s'] < unavailable_span['endSourceSeconds']:
                row['valid_until_s'] = row['elapsed_s']
    if len(control_hashes) > 1 or None in control_hashes:
        raise ValueError('owned source control hash changes or is malformed')
    trace = integrate_slo(rows, start, end, spec['slo']['produceP99Ms'], spec['slo']['maxErrorRate'], age)
    spans = _classification_spans(rows, start, end, spec['slo'], age)
    unknown = [span for span in spans if span['state'] == 'UNKNOWN']
    maximum_unknown = max((span['end']-span['start'] for span in unknown), default=0)
    activation = by_kind.get('PHASE_ACTIVATION')
    phases, cursor = [], activation['sourceElapsedNanos']/NANOS if activation else None
    window = duration_seconds(settings['sloWindow'])
    if cursor is not None:
        for index, phase in enumerate(spec['load']['schedule']):
            phase_end = cursor+duration_seconds(phase['duration'])
            interior_start, interior_end = max(start, cursor+window), min(end, phase_end)
            if interior_end > interior_start:
                healthy = max((max(0, min(span['end'], interior_end)-max(span['start'], interior_start))
                               for span in spans if span['state'] == 'HEALTHY'), default=0)
                phases.append(dict(index=index, requestsPerSecond=phase['requestsPerSecond'],
                    startSourceSeconds=max(start, cursor), endSourceSeconds=min(end, phase_end),
                    interiorStartSourceSeconds=interior_start, longestKnownHealthyInteriorSeconds=healthy,
                    interiorAdmitted=healthy >= quality['minHealthyInteriorSeconds']))
            cursor = phase_end
    planned = (request_analysis.get('plannedInH') or {})
    raw_available = request_analysis.get('available') is True and request_analysis.get('rawRecordsComplete') is True
    raw_healthy = (raw_available and request_analysis.get('drainComplete') is True
                   and planned.get('notSubmitted') == 0 and planned.get('unknownAfterDrain') == quality['unknownAfterDrainMax'])
    cohort_error = planned.get('errors')/planned['planned'] if planned.get('planned') else None
    reasons = []
    if not rows:
        reasons.append('SOURCE_SNAPSHOTS_UNAVAILABLE')
    if not raw_healthy:
        reasons.append('RAW_COHORT_OR_DRAIN_INCOMPLETE_OR_UNSUBMITTED_REQUESTS')
    if rates_missing or not rates:
        reasons.append('SOURCE_RATE_DIAGNOSTICS_MISSING')
    if excessive_backlog:
        reasons.append('PERSISTENT_GENERATOR_SCHEDULING_BACKLOG')
    if trace['observed_seconds']/(end-start) < quality['coverageMinRatio'] or maximum_unknown > quality['maxUnknownGapSeconds']:
        reasons.append('SLO_TRACE_COVERAGE_BELOW_DECLARED_QUALITY')
    if not phases or not all(phase['interiorAdmitted'] for phase in phases) or len(phases) != len(spec['load']['schedule']):
        reasons.append('HEALTHY_PHASE_INTERIOR_UNAVAILABLE')
    bad = trace['violation_seconds'] > 0 or cohort_error is not None and cohort_error > spec['slo']['maxErrorRate']
    status = ('CONTROL_BAD' if bad else 'CONTROL_UNKNOWN' if reasons else
              'CONTROL_OBSERVED_HEALTHY' if trace['complete'] else 'CONTROL_HEALTHY_ON_OBSERVED_COVERAGE')
    return dict(status=status, admittedForActuatorPilot=not bad and not reasons,
        fullHSloSatisfied=False if bad else True if not reasons and trace['complete'] else None,
        horizonScope='RETROSPECTIVE_PUBLISHED_SOURCE_ARCHIVE_COMMON_H' if archive_snapshots is not None
            else 'SOURCE_MARKER_H_COMPLETION_WINDOW_TRACE_WITH_TRANSPORT_BOUNDARY_UNCERTAINTY',
        clockDomain=f'source:{identity[0]}/{identity[1]}', sourceHorizonSeconds=end-start,
        availableSourceHorizonSeconds=available_end-start,
        reasons=reasons, trace=rows, integration=trace, unknownIntervals=unknown,
        maximumUnknownGapSeconds=maximum_unknown, phases=phases,
        scheduling=dict(maximumObservedBacklogRequests=max_backlog, toleratedBacklogSnapshots=tolerated_backlog,
                        persistentExcessiveBacklog=excessive_backlog, sourceRatesAvailable=not rates_missing and bool(rates)),
        rates=rates, completedInH=request_analysis.get('completedInH'), plannedInH=planned,
        httpUnavailableObservations=unavailable, httpUnavailableSourceBrackets=unavailable_spans,
        cohortErrorRate=cohort_error, boundaryUncertain=request_analysis.get('boundaryUncertain'))


def copy_duration(executor_rows, minimum_seconds, max_gap_s=2):
    """Collector-clock lower bound between real positive-work observations."""
    _number(minimum_seconds,'minimum_seconds')
    if _number(max_gap_s,'max_gap_s') <= 0:
        raise ValueError('positive duration observation gap required')
    positives, last_own, execution, finished_at, stopped_at = [], None, None, None, None
    expected_total, expected_data = None, None
    completed_work, segment_start, previous_positive, longest_span = False, None, None, None
    for frame in _frames(executor_rows):
        state = (frame['body'] or {}).get('ExecutorState') or {}
        owner = state.get('triggeredUserTaskId') or state.get('triggeredSelfHealingTaskId') or None
        movements = [item for key in ('inProgressPartitionMovement', 'pendingPartitionMovement', 'completedPartitionMovement')
                     for item in state.get(key, [])]
        active = any(item.get('type') == 'INTER_BROKER_REPLICA_ACTION' and item.get('state') == 'IN_PROGRESS' for item in movements)
        positive = state.get('totalDataToMove', 0) > 0 and state.get('numTotalPartitionMovements', 0) > 0 and active
        if positive:
            if not owner or execution is not None and owner != execution:
                raise ValueError('positive-work samples belong to different/unknown executions')
            execution = owner
            if expected_total is None:
                expected_total, expected_data = state['numTotalPartitionMovements'], state['totalDataToMove']
            stamp = frame['observerElapsedNanos']/NANOS
            positives.append(stamp)
            if previous_positive is None or stamp-previous_positive > max_gap_s:
                segment_start = stamp
            longest_span = max(longest_span or 0, stamp-segment_start)
            previous_positive = stamp
        else:
            previous_positive = None
        if execution and owner == execution:
            last_own = frame['observerElapsedNanos']/NANOS
            completed = state.get('completedPartitionMovement')
            total, data, finished_data = state.get('numTotalPartitionMovements'), state.get('totalDataToMove'), state.get('finishedDataMovement')
            # The terminal-byte counter includes aborted/dead tasks. Retain proof
            # only from a clean same-owner frame containing a completed copy task.
            completed_work |= (type(finished_data) in (int,float) and math.isfinite(finished_data) and finished_data > 0
                               and state.get('abortedPartitionMovement') == [] and state.get('deadPartitionMovement') == []
                               and isinstance(completed,list) and any(
                                   isinstance(item,dict) and item.get('type') == 'INTER_BROKER_REPLICA_ACTION'
                                   and item.get('state') == 'COMPLETED' and type(item.get('executionId')) is int
                                   and item['executionId'] >= 0 for item in completed))
            empty_inventories = ('pendingPartitionMovement','inProgressPartitionMovement',
                                 'abortingPartitionMovement','abortedPartitionMovement','deadPartitionMovement')
            # NO_TASK also follows forced stops. Only a complete owned inventory
            # proves natural completion; task counts or nonzero bytes alone do not.
            full = (type(total) is int and total > 0 and total == expected_total
                    and type(data) in (int,float) and math.isfinite(data) and data > 0 and data == expected_data
                    and type(finished_data) in (int,float) and math.isfinite(finished_data) and finished_data >= data
                    and state.get('numFinishedPartitionMovements') == total
                    and all(type(state.get(key)) is int and state[key] == 0 for key in
                            ('numPendingPartitionMovements','numInProgressPartitionMovements','abortingPartitions'))
                    and all(state.get(key) == [] for key in empty_inventories)
                    and isinstance(completed,list) and len(completed) == total
                    and all(isinstance(item,dict) and item.get('type') == 'INTER_BROKER_REPLICA_ACTION'
                            and item.get('state') == 'COMPLETED' and type(item.get('executionId')) is int for item in completed))
            if full and len({item['executionId'] for item in completed}) == total and finished_at is None:
                finished_at = last_own
        if positives and state.get('state') == 'NO_TASK_IN_PROGRESS':
            stopped_at = frame['observerElapsedNanos']/NANOS
            break
    lower = longest_span
    status = ('WORK_UNVERIFIED' if positives and not completed_work else
              'OBSERVED_AT_LEAST_MINIMUM' if lower is not None and lower >= minimum_seconds else 'UNKNOWN_OR_TOO_SHORT')
    return dict(status=status,
        minimumCopySeconds=minimum_seconds, observedWorkSpanLowerBoundSeconds=lower,
        completionUpperBoundSeconds=None if not positives or finished_at is None else finished_at-positives[0],
        observedStopUpperBoundSeconds=None if not positives or stopped_at is None else stopped_at-positives[0],
        rightCensored=bool(positives) and finished_at is None, executionId=execution,
        positiveWorkSamples=len(positives), completedWorkObserved=completed_work,
        maxObservationGapSeconds=max_gap_s,
        clockDomain='COLLECTOR', lastOwnExecutionObservationSeconds=last_own,
        interpretation='CONTIGUOUS_FRESH_POSITIVE_EXECUTOR_WORK_OBSERVATIONS_WITH_FINISHED_WORK; NOT_CONTINUOUS_IO_PROOF_OR_EXACT_COPY_DURATION')


def _cleanup_audit(root):
    path = root/'cleanup.json'
    runtime_path = root/'runtime-cleanup.json'
    if not path.is_file() or not runtime_path.is_file():
        return dict(passed=False, reason='CLEANUP_RECEIPTS_MISSING')
    cleanup, runtime = _json(path), _json(runtime_path)
    attempts = cleanup.get('attempts') or []
    verified = len(attempts) >= 2
    for attempt in attempts:
        raw = _inside(root, attempt.get('rawPath'))
        verified &= attempt.get('verified') is True and raw.is_file() and _json(raw).get('success') is True
    compared = []
    for kind in ('brokers', 'topics'):
        before, after = root/f'before-{kind}.txt', root/f'after-{kind}.txt'
        compared.append(before.is_file() and after.is_file() and
                        sorted(before.read_text(encoding='utf-8').splitlines()) == sorted(after.read_text(encoding='utf-8').splitlines()))
    passed = (verified and all(compared) and cleanup.get('foreignChangesPreserved') is True
              and runtime.get('success') is True and runtime.get('stoppedRuntime') is True
              and runtime.get('remainingResources') == [])
    return dict(passed=passed, resetAttempts=len(attempts), configurationEquality=all(compared),
                runtime=runtime, reason=None if passed else 'CLEANUP_OR_CONFIG_RESTORATION_UNCONFIRMED')


def _resource_audit(root, admission_path, profile, clock_id=None):
    if not admission_path.is_file():
        return None, []
    original = _json(admission_path)
    # The driver records this declaration before it can capture live readbacks.
    # A failed startup leaves it intact; the declaration is never admission proof.
    preliminary = dict(scope='NORMAL_RESOURCE_PROFILE', networkRequired=False,
                       diskRequired=False, capacityMeasured=False)
    if profile == 'normal' and original == preliminary:
        return dict(original, admitted=False, runtimeVerified=False,
                    reasons=['RESOURCE_READBACK_NOT_CAPTURED']), [admission_path]
    if not isinstance(original.get('resourceReadbackPath'), str) or not original['resourceReadbackPath']:
        raise ValueError('resource readback path required for a captured admission')
    readback_path = _inside(root, original['resourceReadbackPath'])
    snapshot = _json(readback_path)
    if snapshot.get('provenance') != 'LIVE_OWNED_CONTAINER_RESOURCE_READBACK':
        raise ValueError('resource readback is not an owned-container observation')
    for readback in snapshot.get('brokers',{}).values():
        for network in readback.get('network',{}).values():
            if network.get('exitCode') == 0 and json.loads(network['raw']) != network.get('qdiscs'):
                raise ValueError('parsed network limits differ from raw tc response')
    helper = Path(__file__).resolve().parents[1]/'infrastructure/tests/coordinated-pilot.py'
    spec = importlib.util.spec_from_file_location('pilot_resource_replay', helper)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    calculated = module.resource_admission(snapshot)
    if any(original.get(key) != value for key,value in calculated.items()) or calculated.get('profile') != profile:
        raise ValueError('resource admission differs from actual resource readbacks')
    metadata = snapshot['metadata']
    if profile not in {'normal','v2-disk-only'}:
        raise ValueError('unsupported resource profile')
    profile_path=Path(__file__).resolve().parents[1]/f'infrastructure/profiles/{profile}.yaml'
    import yaml
    if metadata.get('profileSha256') != _sha(profile_path) or metadata.get('profile') != yaml.safe_load(profile_path.read_text(encoding='utf-8')):
        raise ValueError('resource profile differs from captured/installed profile definition')
    if not metadata['hostIdentity'].get('bootId') or not metadata['hostIdentity'].get('dockerServerId'):
        raise ValueError('resource host identity missing')
    files = [admission_path, readback_path, helper, profile_path]
    window_path = _inside(root, original['resourceReadbackWindowPath'])
    window = _json(window_path)
    if (window.get('observerClockId') != clock_id or
        not 0 <= _integer(window.get('observerStartElapsedNanos'),'resource query start') < _integer(window.get('observerElapsedNanos'),'resource query end')):
        raise ValueError('resource readback query clock/bounds differ from owned collector')
    files.append(window_path)
    environment_path=root/'environment-verified.json'
    if not environment_path.is_file():
        calculated=dict(calculated,admitted=False,runtimeVerified=False,
                        reasons=calculated['reasons']+['FIXTURE_ENVIRONMENT_BINDING_MISSING'])
    else:
        environment=_json(environment_path)
        expected={name:value['containerId'] for name,value in environment.get('brokers',{}).items()}
        if expected != calculated['environment']['brokers']:
            raise ValueError('resource admission container identities differ from verified Kafka fixture')
        files.append(environment_path)
    if profile == 'v2-disk-only' and calculated['admitted']:
        calibration = _inside(root, original['calibrationPath'])
        admission_snapshot = _inside(root, original['admissionSnapshotPath'])
        disk = _json(calibration/'summary.json')
        proof = _json(admission_snapshot)
        files.extend([calibration/'summary.json', admission_snapshot])
        if (proof.get('profileSha256') != metadata['profileSha256'] or proof.get('hostIdentity') != metadata['hostIdentity']
            or proof.get('brokers') != metadata['brokers'] or proof.get('success') is not True
            or disk.get('success') is not True or disk.get('matchedTarget') is not True
            or disk.get('cleanup', {}).get('success') is not True or proof.get('disk', {}).get('checks') != disk.get('checks')):
            raise ValueError('disk calibration admission belongs to another device/topology or failed')
        checks = disk['checks']
        if len(checks) != 8 or {(c['rw'],c['blockSizeBytes']) for c in checks} != {
                (rw, size) for rw in ('read','write','randread','randwrite') for size in (4096,MIB)}:
            raise ValueError('disk calibration requires all eight raw workloads')
        for check in checks:
            path = calibration/f"broker-4-{check['rw']}-{check['blockSizeBytes']}.json"
            files.append(path)
            jobs = _json(path)['jobs']
            if len(jobs) != 1:
                raise ValueError('disk calibration job set differs')
            job = jobs[0]
            direction = 'read' if check['rw'].endswith('read') else 'write'
            target = metadata['profile']['disk'][direction+'MiBps']
            measured = job[direction]['bw_bytes']/MIB
            if (job['error'] != 0 or str(job['job options']['direct']) != '1' or job[direction]['runtime'] < 59000
                or check['passed'] is not True or check['targetMiBps'] != target
                or not math.isclose(check['meanMiBps'],measured,abs_tol=1e-9,rel_tol=0)
                or abs(measured-target)/target > .1):
                raise ValueError('raw fio measurement does not confirm the admitted disk profile')
    return calculated, files


def _duration(value):
    if isinstance(value,str) and value.startswith('PT'):
        return duration_seconds(value)
    match=re.fullmatch(r'(\d+(?:\.\d+)?)(ms|s|m|h)',value or '')
    if match is None:
        raise ValueError('declared input duration is invalid')
    return float(match[1])*{'ms':.001,'s':1,'m':60,'h':3600}[match[2]]


def _input_binding(declared, actual):
    """Check normalizer-preserved workload, SLO, resource/fault and H fields."""
    for key in ('schemaVersion','seed'):
        if declared.get(key) != actual.get(key):
            raise ValueError('Runner input changed '+key)
    for key in ('produceP99Ms','maxErrorRate','maxViolationAreaMsSeconds'):
        if declared['slo'].get(key) != actual['slo'].get(key):
            raise ValueError('Runner changed declared SLO')
    if _duration(declared['slo']['maxViolationTime']) != _duration(actual['slo']['maxViolationTime']):
        raise ValueError('Runner changed declared SLO budget')
    for key in ('mode','clientId','topic','targetPartitions','messageSizeBytes'):
        if declared['load'].get(key) != actual['load'].get(key):
            raise ValueError('Runner changed declared producer/load')
    expected,observed=declared['load']['schedule'],actual['load']['schedule']
    if len(expected)!=len(observed) or any(a['requestsPerSecond']!=b['requestsPerSecond'] or _duration(a['duration'])!=_duration(b['duration']) for a,b in zip(expected,observed)):
        raise ValueError('Runner changed declared load schedule')
    if declared['resources']['profile']!=actual['resources']['profile'] or declared['resources'].get('schedule',[])!=actual['resources'].get('schedule',[]):
        raise ValueError('Runner changed declared resource profile/schedule')
    for key in ('action','target'):
        if declared['fault'].get(key)!=actual['fault'].get(key):
            raise ValueError('Runner changed declared fault')
    if _duration(declared['fault']['at'])!=_duration(actual['fault']['at']):
        raise ValueError('Runner changed fault timing')
    for key in ('horizon','cohortDrainTimeout'):
        if _duration(declared['measurement'][key])!=_duration(actual['measurement'][key]):
            raise ValueError('Runner changed declared measurement interval')
    for key in ('phaseAnchor','noRecoveryControl'):
        if declared['measurement'][key]!=actual['measurement'][key]:
            raise ValueError('Runner changed declared measurement mode')
    if declared['recovery']['control']['mode']!=actual['recovery']['control']['mode']:
        raise ValueError('Runner changed declared recovery mode')


def analyze_evidence(directory):
    root = Path(directory).resolve()
    manifest = _json(root/'pilot-run.json')
    if manifest.get('schemaVersion') != 1 or manifest.get('case') not in PILOT_CASES:
        raise ValueError('explicit schema1 pilot-run manifest and known case required')
    import yaml
    protocol = yaml.safe_load((root/'protocol.yaml').read_text(encoding='utf-8-sig'))
    digest = _sha(root/'protocol.yaml')
    if digest != manifest.get('protocolSha256') or (root/'protocol.sha256').read_text().split()[0] != digest:
        raise ValueError('pilot protocol SHA differs from predeclared run manifest')
    if protocol.get('revision') != manifest.get('revision') or protocol.get('scope') != 'ACTUATOR_PILOT_NOT_ADAPTIVE_EFFICACY':
        raise ValueError('pilot revision or scope differs from declared protocol')
    case = manifest['case']
    case_protocol = protocol['cases'][case]
    if manifest.get('payloadMiB') != case_protocol['payloadMiB'] or manifest.get('resourceProfile') != case_protocol['resourceProfile']:
        raise ValueError('actual declared input differs from case protocol')
    paths = {key: _inside(root, value) for key, value in manifest['rawPaths'].items() if value is not None}
    runner = _inside(root, manifest['experimentDirectory']) if manifest.get('experimentDirectory') else None
    if paths.get('runner') != runner:
        raise ValueError('Runner paths disagree')
    files = {path for path in root.glob('*.json') if path.is_file()}
    files.update(path for path in root.glob('*.txt') if path.is_file())
    files.update({root/'protocol.yaml', root/'protocol.sha256', root/'input.json'})
    files.update(path for path in paths.values() if path.is_file())
    if runner is not None:
        files.update(path for path in runner.glob('*') if path.is_file() and path.suffix in {'.json', '.jsonl', '.csv'})
    raw_manifest = root/'raw-sha256.json'
    if raw_manifest.is_file():
        for relative, expected in _json(raw_manifest).items():
            path = _inside(root, relative)
            if not path.is_file() or _sha(path) != expected:
                raise ValueError('captured pilot raw file SHA mismatch: '+relative)
            files.add(path)
        files.add(raw_manifest)
    missing, streams = [], {}
    if not raw_manifest.is_file():
        missing.append('CAPTURED_RAW_HASH_MANIFEST_MISSING')
    for key in ('control', 'source', 'executor', 'independent'):
        path = paths.get(key)
        if path is not None and path.is_file():
            streams[key] = _jsonl(path)
        else:
            streams[key] = []
            if key != 'independent' or case in {'r-step', 'c-step'}:
                missing.append(f'{key.upper()}_RAW_STREAM_MISSING')
    runner_analysis, experiment, runner_error = None, None, None
    if runner is not None and (runner/'experiment.json').is_file():
        experiment = _json(runner/'experiment.json')
        if experiment.get('id') != manifest.get('experimentId') or experiment.get('spec', {}).get('schemaVersion') != 2:
            raise ValueError('Runner experiment identity/schema differs from pilot manifest')
        _input_binding(_json(root/'input.json'),experiment['spec'])
        try:
            runner_analysis = analyze_run(runner)
        except (ValueError, KeyError, OSError) as error:
            runner_error = str(error)
    if runner_analysis is None:
        missing.append('RUNNER_HORIZON_OR_REQUEST_ANALYSIS_UNAVAILABLE')
    source = None
    if experiment and (runner/'measurement-markers.jsonl').is_file():
        source = source_quality(streams['source'], _jsonl(runner/'measurement-markers.jsonl'), experiment['spec'],
                                protocol['controlQuality'], (runner_analysis or {}).get('requests') or {})
    if source is None:
        source = dict(status='CONTROL_UNKNOWN', admittedForActuatorPilot=False, fullHSloSatisfied=None,
                      reasons=['SOURCE_HORIZON_UNAVAILABLE'], trace=[], rates=[])
    quota_path = root/'quota-audit-verified.json'
    quota = _json(quota_path) if quota_path.is_file() else {}
    effective = quota.get('effective') or {}
    quota_none = (quota.get('mode') == 'none' and quota.get('liveCollected') is True
                  and quota.get('runtimeVerified') is True and effective.get('complete') is True
                  and effective.get('source') == 'unlimited' and
                  all(effective.get(key) is None and (effective.get('sources') or {}).get(key) == 'unlimited'
                      for key in ('producer_byte_rate', 'consumer_byte_rate', 'request_percentage', 'controller_mutation_rate')))
    if not quota_none:
        missing.append('LIVE_CLIENT_QUOTA_NONE_UNCONFIRMED')
    admission_path = _inside(root, manifest.get('resourceAdmissionPath', 'resource-admission.json'))
    resource, resource_files = _resource_audit(root, admission_path, manifest['resourceProfile'],manifest.get('observerClockId'))
    if resource is None or resource.get('admitted') is not True:
        missing.append('RESOURCE_PROFILE_ADMISSION_UNCONFIRMED')
    else:
        files.update(resource_files)
    cleanup = _cleanup_audit(root)
    if not cleanup['passed']:
        missing.append(cleanup['reason'])
    report = dict(schemaVersion=1, scope='ACTUATOR_PILOT_NOT_ADAPTIVE_EFFICACY', case=case,
        revision=manifest['revision'], protocolSha256=digest, experimentId=manifest['experimentId'],
        effectDefinition=protocol['effect'], controlQualityDefinition=protocol['controlQuality'],
        durationDefinition=protocol.get('duration'),
        declaredEnvironment=manifest.get('environment'), source=source, runner=runner_analysis,
        runnerAnalysisError=runner_error, quotaNoneVerified=quota_none, resourceAdmission=resource,
        cleanup=cleanup, reasons=missing, actions=[], rateEffects=[], concurrencyEffects=[], progress=[],
        interpretation='One pilot only; ACK, configuration readback and physical observations remain distinct. No superiority or industrial-equivalence claim.')
    structural = [reason for reason in source.get('reasons', []) if reason in {
        'RAW_COHORT_OR_DRAIN_INCOMPLETE_OR_UNSUBMITTED_REQUESTS', 'SOURCE_RATE_DIAGNOSTICS_MISSING',
        'PERSISTENT_GENERATOR_SCHEDULING_BACKLOG', 'SOURCE_HORIZON_UNAVAILABLE', 'SOURCE_HORIZON_MARKERS_MISSING',
        'SOURCE_SNAPSHOTS_UNAVAILABLE'}]
    report['reasons'].extend(structural)
    if case in {'r-step', 'c-step'}:
        observer = _observer()
        raw_controls = list(streams['control'])
        action_events = _jsonl(runner/'actions.jsonl') if runner is not None and (runner/'actions.jsonl').is_file() else []
        # Find own execution from scripted actions before decoding the independent history.
        preliminary = pilot_actions(case, raw_controls, action_events, protocol)
        execution = preliminary['executionId']
        if execution:
            raw_controls.extend(observer.control_rows(streams['independent'], execution, manifest['observerClockId']))
            deduped = {}
            for frame in raw_controls:
                key = frame['observerElapsedNanos']
                if key in deduped and deduped[key] != frame:
                    raise ValueError('conflicting duplicate collector status row')
                deduped[key] = frame
            controls = [deduped[key] for key in sorted(deduped)]
            scripted = pilot_actions(case, controls, action_events, protocol)
            observed = progress_observations(streams['independent'], execution, manifest['observerClockId'], protocol['effect'])
            report.update(actions=scripted['actions'], stages=scripted['stages'], completeElapsedNanos=scripted['completeElapsedNanos'],
                executionId=execution, progress=observed['progress'], invalidPhysicalSamples=observed['invalidSamples'])
            report['reasons'].extend(scripted['reasons'])
            qualified_generations = {sample['actionGeneration'] for sample in observed['samples']}
            if any(action['actionGeneration'] not in qualified_generations for action in scripted['actions']):
                report['reasons'].append('INDEPENDENT_CONFIG_AND_MANAGER_READBACK_MISSING_FOR_STEP')
            if case == 'r-step':
                report['rateEffects'] = rate_effects(scripted['actions'], observed, protocol['effect'])
                if len(report['rateEffects']) != 3 or any(effect['status'] != 'OBSERVED_PROPORTIONAL_RESPONSE' for effect in report['rateEffects']):
                    report['reasons'].append('PHYSICAL_RATE_RESPONSE_UNIDENTIFIED')
            else:
                ledger = admission_ledger(controls, execution)
                report['admissionLedger'] = ledger
                report['concurrencyEffects'] = concurrency_effects(scripted['actions'], ledger, scripted['completeElapsedNanos'])
                admitted = {'OBSERVED_ADDITIONAL_CONCURRENCY', 'OBSERVED_NATURAL_DRAIN', 'ALREADY_WITHIN_TARGET'}
                if len(report['concurrencyEffects']) != 3 or any(effect['status'] not in admitted for effect in report['concurrencyEffects']):
                    report['reasons'].append('PHYSICAL_CONCURRENCY_RESPONSE_UNIDENTIFIED_OR_CENSORED')
        else:
            report['reasons'].extend(preliminary['reasons'])
        # A poor SLO during scripted recovery is an impact measurement, unlike bad
        # source identity/cohort generation. It is not silently made a safety PASS.
    elif case == 'no-recovery':
        if not source['admittedForActuatorPilot']:
            report['reasons'].append(source['status'])
        if copy_duration(streams['executor'], 0)['positiveWorkSamples']:
            report['reasons'].append('RECOVERY_WORK_PRESENT_IN_NO_RECOVERY_CONTROL')
    else:
        report['copyDuration'] = copy_duration(streams['executor'], case_protocol['minimumCopySeconds'],
                                              protocol['duration']['maximumObservationGapSeconds'])
        if report['copyDuration']['status'] != 'OBSERVED_AT_LEAST_MINIMUM':
            report['reasons'].append('MINIMUM_ACTUAL_COPY_DURATION_UNCONFIRMED')
    result_path = root/'driver-result.json'
    driver = _json(result_path) if result_path.is_file() else {}
    report['driverResult'] = driver
    if driver.get('status') != 'COLLECTED' or driver.get('collected') is not True:
        report['reasons'].append('DRIVER_COLLECTION_INCOMPLETE')
    synthetic = manifest.get('environment') != 'REAL_KAFKA' or (runner_analysis or {}).get('synthetic') is True
    report['synthetic'] = synthetic
    if synthetic:
        report['reasons'].append('SYNTHETIC_OR_UNVERIFIED_ENVIRONMENT_NOT_PHYSICAL_PILOT')
    report['reasons'] = sorted(set(report['reasons']))
    report['passed'] = not report['reasons']
    report['status'] = 'PILOT_OBSERVED' if report['passed'] else 'PILOT_NOT_ADMITTED' if driver.get('status') == 'NOT_ADMITTED' else 'PILOT_INVALID'
    files.update({Path(__file__), Path(__file__).with_name('coordinated_metrics.py'),
                  Path(__file__).resolve().parents[1]/'infrastructure/tests/fast_recovery_observer.py'})
    report['inputSha256'] = {str(path): _sha(path) for path in sorted(files) if path.is_file()}
    return report


def render(report, output):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    fig, axes = plt.subplots(3, 1, figsize=(11, 10), constrained_layout=True)
    actions = report['actions']
    if actions:
        axis = 'rateBytesPerSecond' if report['case'] == 'r-step' else 'concurrency'
        scale = MIB if report['case'] == 'r-step' else 1
        axes[0].step([a['confirmedElapsedNanos']/NANOS for a in actions], [a['target'][axis]/scale for a in actions], where='post', label='Confirmed target')
        axes[0].set(xlabel='CC execution elapsed (s)', ylabel='MiB/s per broker' if axis == 'rateBytesPerSecond' else 'Task limit C', title='Scripted actuator steps; ACK is not throughput')
        axes[0].legend()
    else:
        axes[0].text(.5, .5, report['case']+': no coordinated step sequence', ha='center', transform=axes[0].transAxes)
    progress = report['progress']
    ledger = (report.get('admissionLedger') or {}).get('events') or []
    if progress:
        for group in sorted({p['taskGroupId'] for p in progress}):
            points = [p for p in progress if p['taskGroupId'] == group]
            axes[1].plot([p['elapsedSeconds'] for p in points], [p['netBytesPerSecond']/MIB for p in points], '.', markersize=3)
        window=report['effectDefinition']['progressWindowSeconds']
        axes[1].set(xlabel='Collector elapsed (s)', ylabel='Net backlog reduction (MiB/s)', title=f'Independent {window:g}s-window progress; cohorts not connected')
    elif ledger:
        axes[1].step([e['elapsedNanos']/NANOS for e in ledger], [e['activeAfter'] for e in ledger], where='post')
        axes[1].set(xlabel='CC execution elapsed (s)', ylabel='Active tasks A', title='Actual admission/draining ledger')
    else:
        axes[1].text(.5, .5, 'Physical effect not identified', ha='center', transform=axes[1].transAxes)
    trace = report['source'].get('trace') or []
    points = [row for row in trace if row['p99_ms'] is not None]
    if points:
        axes[2].plot([row['elapsed_s'] for row in points], [row['p99_ms'] for row in points], '.')
    axes[2].set(xlabel='Source elapsed (s)', ylabel='Observed window p99 (ms)', title='Source SLO trace; missing latency is not zero')
    for axis in axes:
        axis.grid(alpha=.2)
    fig.suptitle(f"{report['case']}: {report['status']} — actuator pilot, not adaptive efficacy")
    for suffix in ('png', 'svg'):
        fig.savefig(output/f'pilot.{suffix}', dpi=140)
    plt.close(fig)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('evidence', type=Path)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args(argv)
    if args.output.exists() or args.output.resolve().is_relative_to(args.evidence.resolve()):
        parser.error('Choose a fresh analysis directory outside the immutable evidence directory')
    try:
        report = analyze_evidence(args.evidence)
    except (ValueError, KeyError, OSError, TypeError) as error:
        parser.error(str(error))
    args.output.mkdir(parents=True)
    (args.output/'analysis.json').write_text(json.dumps(report, indent=2, allow_nan=False)+'\n', encoding='utf-8')
    (args.output/'inputs-sha256.json').write_text(json.dumps(report['inputSha256'], indent=2)+'\n', encoding='utf-8')
    for name, rows in (('actions', report['actions']), ('progress', report['progress']), ('source', report['source'].get('rates') or [])):
        keys = sorted({key for row in rows for key in row})
        with (args.output/f'{name}.csv').open('w', encoding='utf-8', newline='') as stream:
            writer = csv.DictWriter(stream, fieldnames=keys)
            writer.writeheader()
            writer.writerows({key:json.dumps(value, sort_keys=True) if isinstance(value, (dict, list)) else value
                             for key, value in row.items()} for row in rows)
    render(report, args.output)
    (args.output/'README.md').write_text(
        f"# {report['case']}: {report['status']}\n\n"
        "This is an actuator pilot, not evidence that an adaptive algorithm wins.\n"
        "CC action/ledger, collector physical samples and source SLO use separate axes/clocks.\n"
        "Rate is per participating broker; net backlog progress is an aggregate over an unchanged active task cohort.\n"
        "The response hypothesis is pre-step median progress times the configured rate ratio, not a guarantee of linear physical capacity.\n"
        f"Physical delays include the {report['effectDefinition']['progressWindowSeconds']:g}s observation window and confirmation-bracket uncertainty; missing/censored values remain unknown.\n"
        "Partial healthy coverage does not prove SLO satisfaction throughout H.\n\n"
        f"Reasons: {', '.join(report['reasons']) or 'none'}\n", encoding='utf-8')
    print(json.dumps(dict(output=str(args.output), status=report['status'], passed=report['passed'], reasons=report['reasons'])))
    return 0 if report['passed'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
