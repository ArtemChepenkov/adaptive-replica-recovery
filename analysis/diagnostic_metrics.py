"""Parameterized diagnostics with explicit clocks, coverage and definition provenance.

CLI: python -m analysis.diagnostic_metrics INPUT.json OUTPUT.json
Missing inputs remain unavailable. A caller-supplied manifest/hash is not evidence
that definitions were frozen before the experiment; provenance is checked outside
these pure calculations. No defaults are fitted to the observed results.
"""
import argparse
from dataclasses import asdict, dataclass
import hashlib
import json
import math
from pathlib import Path
import re


def number(value, name, maximum=None):
    if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
        raise ValueError(f'{name} must be finite nonnegative numeric')
    if maximum is not None and value > maximum:
        raise ValueError(f'{name} exceeds its maximum')
    return value


def hash_value(value, name):
    if not isinstance(value, str) or re.fullmatch('[0-9a-f]{64}', value) is None:
        raise ValueError(f'{name} must be a SHA256 hex string')


@dataclass(frozen=True)
class Definition:
    revision: str
    slo_ms: float
    max_error_rate: float
    max_sample_age_s: float
    stable_for_s: float
    healthy_latency_factor: float = 1.0
    healthy_error_factor: float = 1.0
    protocol_sha256: str | None = None
    frozen: bool = False

    def binding(self):
        if not isinstance(self.revision, str) or not self.revision.strip():
            raise ValueError('explicit definition revision required')
        for field in ('slo_ms', 'max_sample_age_s', 'stable_for_s', 'healthy_latency_factor'):
            if number(getattr(self, field), field) <= 0:
                raise ValueError(f'{field} must be positive')
        for field in ('max_error_rate', 'healthy_error_factor', 'healthy_latency_factor'):
            number(getattr(self, field), field, maximum=1)
        if type(self.frozen) is not bool:
            raise ValueError('frozen must be boolean')
        if self.protocol_sha256 is not None:
            hash_value(self.protocol_sha256, 'protocol_sha256')
        if self.frozen and self.protocol_sha256 is None:
            raise ValueError('frozen definition requires a protocol hash')
        values = asdict(self)
        canonical = json.dumps(values, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()
        return dict(parameters=values, definitionSha256=hashlib.sha256(canonical).hexdigest(),
                    status='FROZEN_MANIFEST_DECLARED' if self.frozen else 'PILOT_UNFROZEN',
                    freezeProof='Caller must verify pre-registration; the declaration/hash alone is not proof')


def segments(rows, start_s, end_s, definition, clock_domain):
    definition.binding()
    number(start_s, 'start_s'); number(end_s, 'end_s')
    if end_s <= start_s or not isinstance(clock_domain, str) or not clock_domain.strip():
        raise ValueError('positive horizon and explicit clock domain required')
    previous = -math.inf
    for row in rows:
        if row.get('clock_domain') != clock_domain:
            raise ValueError('observation clock mismatch')
        elapsed = number(row['elapsed_s'], 'elapsed_s')
        if elapsed <= previous:
            raise ValueError('observation time must strictly increase')
        previous = elapsed
        if row.get('p99_ms') is not None:
            number(row['p99_ms'], 'p99_ms')
        if row.get('error_rate') is not None:
            number(row['error_rate'], 'error_rate', maximum=1)
        if 'valid_until_s' in row:
            number(row['valid_until_s'], 'valid_until_s')
    spans = []
    for index, row in enumerate(rows):
        right = min(end_s, row['elapsed_s'] + definition.max_sample_age_s,
                    rows[index+1]['elapsed_s'] if index+1 < len(rows) else end_s,
                    row.get('valid_until_s', end_s))
        left = max(start_s, row['elapsed_s'])
        if right > left:
            spans.append((left, right, row))
    return spans


def healthy(row, definition):
    latency, errors = row.get('p99_ms'), row.get('error_rate')
    if (latency is not None and latency > definition.slo_ms * definition.healthy_latency_factor
            or errors is not None and errors > definition.max_error_rate * definition.healthy_error_factor):
        return False
    return True if latency is not None and errors is not None else None


def response_metrics(rows, start_s, end_s, event_s, *, definition, clock_domain):
    """Known post-event excess and first continuously healthy stable_for_s window."""
    number(event_s, 'event_s')
    if not start_s <= event_s < end_s:
        raise ValueError('event must be inside observation horizon')
    spans = segments(rows, start_s, end_s, definition, clock_domain)
    coverage = dict(latency=0.0, errors=0.0, classification=0.0)
    excess = dict(latencyMs=None, errorRate=None)
    stable_start, confirmed, cursor = None, None, event_s
    prefix_known, confirmation_prefix_known = True, None
    for left, right, row in spans:
        if right <= event_s:
            continue
        left = max(left, event_s)
        for field, key, threshold, output in (
                ('p99_ms', 'latency', definition.slo_ms, 'latencyMs'),
                ('error_rate', 'errors', definition.max_error_rate, 'errorRate')):
            if row.get(field) is not None:
                coverage[key] += right-left
                value = max(0, row[field]-threshold)
                excess[output] = value if excess[output] is None else max(excess[output], value)
        state = healthy(row, definition)
        if state is not None:
            coverage['classification'] += right-left
        if confirmed is not None:
            continue
        if left > cursor or state is None:
            prefix_known = False
        if left > cursor or state is not True:
            stable_start = None
        if state is True:
            if stable_start is None:
                stable_start = left
            if right-stable_start >= definition.stable_for_s:
                confirmed = stable_start+definition.stable_for_s
                confirmation_prefix_known = prefix_known
        cursor = right
    observed = confirmed is not None
    complete = math.isclose(coverage['classification'], end_s-event_s, rel_tol=0, abs_tol=1e-9)
    exact = observed and confirmation_prefix_known
    return dict(definition=definition.binding(), clockDomain=clock_domain,
                interval=dict(horizonStart_s=start_s, event_s=event_s, end_s=end_s),
                maximumKnownExceedance=excess, coverageSeconds=coverage,
                missingSeconds={key:max(0, end_s-event_s-value) for key,value in coverage.items()},
                stableReturn=dict(status='OBSERVED' if exact else 'OBSERVED_AFTER_GAP' if observed else 'RIGHT_CENSORED' if complete else 'UNKNOWN_INCOMPLETE_COVERAGE',
                    healthyStart_s=stable_start if exact else None, confirmedAt_s=confirmed if exact else None,
                    returnDelay_s=stable_start-event_s if exact else None,
                    confirmationDelay_s=confirmed-event_s if exact else None,
                    observedWindowStart_s=stable_start if observed else None, observedWindowConfirmedAt_s=confirmed,
                    returnDelayUpperBound_s=stable_start-event_s if observed else None,
                    confirmationDelayUpperBound_s=confirmed-event_s if observed else None,
                    firstReturnPrefixComplete=confirmation_prefix_known),
                semantics='Age-bounded held completion windows; exact first stable window requires known prefix through confirmation; after a gap only an observed window/upper bound is known, not a permanently healthy tail; known maxima are not global request percentiles')


def stationary_reactions(actions, rows, intervals, start_s, end_s, *, definition, clock_domain):
    """Changes in declared healthy stationary intervals, not a false-positive claim."""
    spans = segments(rows, start_s, end_s, definition, clock_domain)
    eligible, unknown_seconds, previous_end = [], 0.0, start_s
    for interval in intervals:
        if interval.get('clock_domain') != clock_domain:
            raise ValueError('stationary interval clock mismatch')
        left, right = interval['start_s'], interval['end_s']
        number(left, 'interval start'); number(right, 'interval end')
        if left < previous_end or right <= left or not start_s <= left < right <= end_s:
            raise ValueError('stationary intervals must be ordered, disjoint, inside horizon')
        previous_end = right
        if interval.get('stationarity_verified') is not True:
            unknown_seconds += right-left
            continue
        hash_value(interval.get('evidence_sha256'), 'stationarity evidence')
        known, all_healthy = 0.0, True
        for a,b,row in spans:
            length = max(0, min(b,right)-max(a,left)); state = healthy(row, definition)
            if state is not None:
                known += length
            if length and state is not True:
                all_healthy = False
        if not math.isclose(known, right-left, rel_tol=0, abs_tol=1e-9):
            unknown_seconds += right-left
        elif all_healthy:
            eligible.append((left,right))
    seen, confirmed, executions = {}, {}, set()
    for action in actions:
        if action.get('clock_domain') != clock_domain:
            raise ValueError('action clock mismatch')
        number(action['elapsed_s'], 'action elapsed_s')
        if not isinstance(action.get('execution_id'), str) or not action['execution_id'].strip():
            raise ValueError('action execution identity required')
        if type(action.get('generation')) is not int or action['generation'] < 0:
            raise ValueError('integer action generation required')
        if (action.get('status') not in ('REQUESTED', 'APPLYING', 'CONFIRMED', 'PARTIAL', 'FAILED', 'SUPERSEDED')
                or action.get('coordinate') not in ('NONE', 'RATE', 'CONCURRENCY', 'FALLBACK', 'STOP')):
            raise ValueError('known action status/coordinate required')
        executions.add(action['execution_id'])
        if len(executions) > 1:
            raise ValueError('mixed executions cannot share one action clock')
        key = (action['execution_id'], action['generation'])
        if key in seen and seen[key] != action['coordinate']:
            raise ValueError('action coordinate changed within one generation')
        seen[key] = action['coordinate']
        if action['status'] == 'CONFIRMED':
            if key in confirmed and confirmed[key] != action:
                raise ValueError('conflicting duplicate confirmed action')
            confirmed[key] = action
    counted = [key for key,a in confirmed.items() if a.get('coordinate') in ('RATE','CONCURRENCY')
               and any(left <= a['elapsed_s'] < right for left,right in eligible)]
    seconds = sum(right-left for left,right in eligible)
    determinate = not unknown_seconds and seconds > 0
    return dict(definition=definition.binding(), clockDomain=clock_domain, knownCount=len(counted),
                count=len(counted) if determinate else None, eligibleSeconds=seconds,
                unknownDeclaredSeconds=unknown_seconds,
                perMinute=len(counted)*60/seconds if determinate else None,
                status='UNKNOWN_INTERVAL_COVERAGE' if unknown_seconds else 'OBSERVED' if seconds else 'NO_ELIGIBLE_INTERVALS',
                interpretation='CONTROL_CHANGES_IN_DECLARED_HEALTHY_STATIONARY_INTERVALS_NOT_FALSE_POSITIVE_PROOF')


def paired_overhead(baseline, observed, *, definition):
    """Matched no-recovery observer-off/on vector; internal API retries are unrelated."""
    binding = definition.binding()
    required = {'workloadSha256','resourcesSha256','dataSha256','producerSha256','eventScheduleSha256',
                'environmentSha256','protocolSha256','metricDefinitionSha256','horizonSeconds','repetition','seed'}
    left, right = baseline['binding'], observed['binding']
    if not required.issubset(left) or left != right:
        raise ValueError('paired identities differ or are incomplete')
    for key in required:
        if key.endswith('Sha256'):
            hash_value(left[key], key)
    if definition.protocol_sha256 is None or definition.protocol_sha256 != left['protocolSha256']:
        raise ValueError('matched control requires explicit protocol binding')
    if left['metricDefinitionSha256'] != binding['definitionSha256']:
        raise ValueError('paired metric definition differs')
    if number(left['horizonSeconds'], 'horizonSeconds') <= 0:
        raise ValueError('positive paired horizon required')
    if type(left['repetition']) is not int or left['repetition'] < 0 or type(left['seed']) is not int:
        raise ValueError('integer paired repetition and seed required')
    if (baseline.get('mode') != 'NO_RECOVERY' or observed.get('mode') != 'NO_RECOVERY'
            or baseline.get('observerEnabled') is not False or observed.get('observerEnabled') is not True):
        raise ValueError('control must be a no-recovery observer-off/on pair')
    vector = {}
    for metric,unit in [('successfulP99Ms','ms'),('successfulRps','messages/s'),('cpuCoreSeconds','core*s')]:
        values = [run.get('metrics',{}).get(metric) for run in (baseline,observed)]
        coverage = [run.get('coverage',{}).get(metric) for run in (baseline,observed)]
        for value in values:
            if value is not None:
                number(value,metric)
        for value in coverage:
            if value is not None:
                number(value,metric+' coverage',maximum=1)
        available = all(value is not None for value in values) and coverage == [1,1]
        vector[metric] = dict(unit=unit, baseline=values[0], observed=values[1],
                             delta=values[1]-values[0] if available else None,
                             status='OBSERVED_PAIRED_DIFFERENCE' if available else 'UNKNOWN_INCOMPLETE_METRIC')
    return dict(definition=binding, pairBinding=left, vector=vector,
                overheadKind='NO_RECOVERY_OBSERVER_OFF_ON',
                interpretation='Matched differences, no confidence claim from one pair; no opaque overheadSeconds')


def analyze_diagnostics(document):
    if document.get('schemaVersion') != 1:
        raise ValueError('diagnostic input schemaVersion 1 required')
    definition = Definition(**document['definition'])
    result = dict(schemaVersion=1, synthetic=document.get('synthetic') is True,
                  definition=definition.binding(), scope='MANIFEST_DECLARED_DIAGNOSTICS' if definition.frozen else 'PILOT_DIAGNOSTICS')
    for name, function in [('response', response_metrics), ('stationary', stationary_reactions), ('overhead', paired_overhead)]:
        data = document.get(name)
        result[name] = function(**data, definition=definition) if data is not None else dict(status='INPUT_NOT_PROVIDED')
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('input', type=Path)
    parser.add_argument('output', type=Path)
    args = parser.parse_args(argv)
    document = json.loads(args.input.read_text(encoding='utf-8-sig'))
    result = analyze_diagnostics(document)
    result['inputSha256'] = hashlib.sha256(args.input.read_bytes()).hexdigest()
    args.output.write_text(json.dumps(result, indent=2, allow_nan=False)+'\n')
    print(json.dumps(dict(output=str(args.output), scope=result['scope'])))


if __name__ == '__main__':
    main()
