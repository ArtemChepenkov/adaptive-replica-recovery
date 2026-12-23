"""Analyze hashed technical-acceptance actions without joining unrelated clocks.

python -m analysis.acceptance_actions CASE_DIRECTORY OUTPUT_DIRECTORY --run RUN_DIRECTORY
The acceptance checker is re-executed; source evidence is never rewritten.
"""
import argparse
from collections import Counter
import csv
import hashlib
import json
from pathlib import Path
import subprocess
import sys

try:
    from .coordinated_metrics import reaction_delays, unique_events, pending_measurements, api_write_telemetry
except ImportError:
    from coordinated_metrics import reaction_delays, unique_events, pending_measurements, api_write_telemetry

NANOS = 1_000_000_000


def sha(path):
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(block)
    return digest.hexdigest()


def analyze_actions(evidence, events, control_samples=None, final_readout=None):
    """Pure analysis; the CLI independently qualifies evidence before this call."""
    execution = evidence['executionId']
    events = unique_events(events)
    if any(e.get('executionId', execution) != execution or
           (e.get('action') or {}).get('executionId', execution) != execution for e in events):
        raise ValueError('action archive execution differs from evidence')
    confirmed = {}
    for event in events:
        action = event.get('action') or {}
        if action.get('status') == 'CONFIRMED':
            key = action['actionGeneration']
            if key in confirmed and confirmed[key] != action:
                raise ValueError('conflicting confirmed generation')
            confirmed[key] = action
    stages = sorted(reaction_delays(events), key=lambda row: row['actionGeneration'])
    ledger = evidence.get('admissionTaskEvents', [])
    rows = []
    for index, generation in enumerate(sorted(confirmed)):
        action = confirmed[generation]
        at = action['confirmedElapsedNanos']
        following = [a['confirmedElapsedNanos'] for g, a in confirmed.items() if g > generation]
        end = min(following) if following else float('inf')
        admission = [e for e in ledger if e['kind'] == 'ADMITTED' and at <= e['elapsedNanos'] < end
                     and e.get('confirmedAdmissionC') == action['target']['concurrency']]
        # Admission belongs to the CC execution clock, not the collector poll clock.
        cc_clock_known = evidence.get('admissionClockId') == f'{execution}:coordinated'
        first_admission = min((e['elapsedNanos'] for e in admission), default=None) if cc_clock_known else None
        physical = []
        for effect in evidence.get('effects', []):
            if (effect.get('actionGeneration') != generation or not effect.get('measured')
                    or effect.get('provenance') != 'INDEPENDENT_KAFKA_ADMIN'
                    or effect.get('clockDomain') != 'COLLECTOR'):
                continue
            bracket = effect['confirmationBracket']
            before, after = effect['beforeSamples'], effect['afterSamples']
            clock = effect.get('observerClockId')
            if (effect.get('executionId') != execution or not before or not after or not clock
                    or any(s.get('observerClockId') != clock for s in before + after)
                    or effect.get('beforeTaskGroupId') != effect.get('afterTaskGroupId')):
                raise ValueError('independent effect clock/task cohort mismatch')
            physical.append(dict(clockDomain=f'collector:{clock}', kind=effect['kind'],
                beforeNetBytesPerSecond=effect['beforeValue'], afterNetBytesPerSecond=effect['afterValue'],
                confirmationBracket=bracket, beforeSamples=before, afterSamples=after,
                attribution='OBSERVED_WINDOW_DIFFERENCE_NOT_CAUSAL_PROOF'))
        rows.append(dict(actionGeneration=generation, coordinate=action['coordinate'], reason=action['reason'],
            target=action['target'], ccConfirmedElapsedSeconds=at/NANOS,
            firstPostConfirmationAdmissionSeconds=None if first_admission is None else (first_admission-at)/NANOS,
            admissionClockDomain=f'cc:{execution}' if cc_clock_known else None,
            admissionInterpretation='FIRST_MATCHING_LEDGER_ADMISSION_BEFORE_NEXT_CONFIRMED_ACTION_NOT_CAUSAL_PROOF',
            independentProgress=physical, independentProgressStatus='OBSERVED' if physical else 'UNKNOWN'))
    outcomes = Counter(e['effect']['outcome'] for e in events if e.get('eventType') == 'EFFECT')
    api_telemetry = api_write_telemetry(control_samples or [], events=events, expected_execution_id=execution,
        final_readout=final_readout, expected_runner_experiment_id=evidence.get('experimentId'))
    return dict(schemaVersion=1, scope='TECHNICAL_BEHAVIOUR_NOT_COMPARATIVE_EFFICACY', executionId=execution,
        case=evidence['case'], stages=stages, actions=rows, admissionLedger=ledger,
        measuredConcurrencyProgress=evidence.get('concurrencyProgress', []),
        policyOutcomeCounts=dict(outcomes),
        cancelledProbeCount=outcomes.get('INCOMPARABLE', 0) + outcomes.get('PROBE_INCOMPARABLE', 0),
        cancelledProbeDefinition='INCOMPARABLE_OR_PROBE_INCOMPARABLE_EFFECT_EVENTS_NOT_FAILED_PERFORMANCE_TRIALS',
        apiWriteCount=api_telemetry['value'], apiWriteTelemetry=api_telemetry,
        metrics=pending_measurements(api_telemetry),
        timeSemantics='CC stages and ledger use CC clock; physical samples use collector clock. No cross-clock elapsed or fabricated UTC.',
        missingGenerationSemantics='Only archived CONFIRMED commands shown; no interpolation of missing commands')


def render(report, output):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    from matplotlib.ticker import MaxNLocator
    has_c_progress = bool(report['measuredConcurrencyProgress'])
    fig, axes = plt.subplots(4 if has_c_progress else 3, 1, figsize=(11, 14 if has_c_progress else 11), constrained_layout=True)
    stages = report['stages']
    for field, label in [('decisionToConfirmed', 'Decision to confirmation (CC)'),
                         ('confirmedToBarrierReceipt', 'Confirmation to barrier receipt (CC)')]:
        points = [(r['actionGeneration'], r[field]['seconds']) for r in stages if r[field]['seconds'] is not None]
        axes[0].plot([p[0] for p in points], [p[1] for p in points], 'o-', label=label)
    axes[0].set(xlabel='Archived action generation', ylabel='Elapsed seconds', title='Control stages: one CC clock')
    axes[0].legend()
    axes[0].xaxis.set_major_locator(MaxNLocator(integer=True))
    points = [(r['actionGeneration'], p) for r in report['actions'] for p in r['independentProgress']]
    if points:
        for key, label in [('beforeNetBytesPerSecond', 'Before window'), ('afterNetBytesPerSecond', 'After window')]:
            axes[1].plot([g for g,p in points], [p[key]/1048576 for g,p in points], 'o-', label=label)
        axes[1].legend()
        axes[1].xaxis.set_major_locator(MaxNLocator(integer=True))
        axes[1].set(xlabel='Rate action generation', ylabel='Net backlog reduction (MiB/s)',
                    title='Independent Kafka measurements; negative means growing backlog')
    else:
        ledger = report['admissionLedger']
        axes[1].step([r['elapsedNanos']/NANOS for r in ledger], [r['activeAfter'] for r in ledger], where='post', label='Active tasks')
        commands = report['actions']
        axes[1].step([r['ccConfirmedElapsedSeconds'] for r in commands], [r['target']['concurrency'] for r in commands], where='post', label='Confirmed concurrency')
        axes[1].set(xlabel='CC execution elapsed (s)', ylabel='Tasks', title='Admission/draining ledger; not a throughput benefit')
        axes[1].legend()
    # Each horizontal segment is an actual collector query interval. Do not mix it with CC elapsed.
    if points:
        for g, effect in points:
            samples = effect['beforeSamples'] + effect['afterSamples']
            origin = min(s['queryStartElapsedNanos'] for s in samples)
            for sample in samples:
                axes[2].plot([(sample['queryStartElapsedNanos']-origin)/NANOS,
                              (sample['queryEndElapsedNanos']-origin)/NANOS], [g,g], linewidth=3)
        axes[2].set(xlabel='Collector seconds relative to each action before-window start', ylabel='Action generation',
                    title='Measurement support/uncertainty: query spans, not exact reaction instants')
        axes[2].yaxis.set_major_locator(MaxNLocator(integer=True))
    else:
        admitted = [r for r in report['actions'] if r['firstPostConfirmationAdmissionSeconds'] is not None]
        axes[2].scatter([r['actionGeneration'] for r in admitted], [r['firstPostConfirmationAdmissionSeconds'] for r in admitted])
        axes[2].set(xlabel='Archived action generation', ylabel='CC elapsed seconds',
                    title='Confirmation to first matching admission before next command (not causal)')
        axes[2].xaxis.set_major_locator(MaxNLocator(integer=True))
    if has_c_progress:
        progress = [p for p in report['measuredConcurrencyProgress'] if p.get('measured') is True
                    and p.get('executionId') == report['executionId'] and p.get('clockDomain') == 'CC']
        axes[3].scatter([p['observedElapsedNanos']/NANOS for p in progress],
                        [p['netBytesPerSecond']/1048576 for p in progress], s=10)
        axes[3].set(xlabel='CC execution elapsed (s)', ylabel='Net progress (MiB/s)',
                    title='Measured CC progress samples; gaps/groups not joined; no causal C benefit')
    for ax in axes:
        ax.grid(alpha=.2)
    fig.suptitle(f"{report['case']}: observations only; no causal-performance conclusion")
    for suffix in ('png', 'svg'):
        fig.savefig(output/f'actions.{suffix}', dpi=150)
    plt.close(fig)


def stage_table(report):
    stages = {r['actionGeneration']: r for r in report['stages']}
    for action in report['actions']:
        stage = stages[action['actionGeneration']]
        yield dict(actionGeneration=action['actionGeneration'], coordinate=action['coordinate'],
                   targetRateBytesPerSecond=action['target']['rateBytesPerSecond'],
                   targetConcurrency=action['target']['concurrency'],
                   decisionToConfirmedSeconds=stage['decisionToConfirmed']['seconds'],
                   confirmedToBarrierReceiptSeconds=stage['confirmedToBarrierReceipt']['seconds'],
                   firstPostConfirmationAdmissionSeconds=action['firstPostConfirmationAdmissionSeconds'],
                   independentProgressStatus=action['independentProgressStatus'])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('evidence', type=Path)
    parser.add_argument('output', type=Path)
    parser.add_argument('--run', type=Path, required=True)
    args = parser.parse_args()
    if args.output.exists():
        parser.error('Choose a fresh output directory')
    root = Path(__file__).resolve().parents[1]
    checker = root/'infrastructure/tests/coordinated-check.py'
    evidence_path = args.evidence/'evidence.json'
    evidence = json.loads(evidence_path.read_text(encoding='utf-8-sig'))
    result = subprocess.run([sys.executable, str(checker), '--case', evidence['case'], '--evidence', str(args.evidence)],
                            capture_output=True, text=True, check=True)
    actions_path = args.run/'actions.jsonl'
    experiment_path = args.run/'experiment.json'
    experiment = json.loads(experiment_path.read_text(encoding='utf-8-sig'))
    if experiment.get('id') != evidence.get('experimentId') or experiment.get('spec', {}).get('schemaVersion') != 2:
        raise ValueError('Runner experiment identity/schema differs from acceptance case')
    events = [json.loads(line) for line in actions_path.read_text().splitlines() if line.strip()]
    metrics_path = args.run/'metrics-v2.jsonl'
    control_samples = [json.loads(line) for line in metrics_path.read_text().splitlines() if line.strip()] if metrics_path.exists() else []
    final_path = args.run/'control-status-final.json'
    final_readout = json.loads(final_path.read_text()) if final_path.exists() else None
    report = analyze_actions(evidence, events, control_samples, final_readout)
    args.output.mkdir(parents=True)
    report['verification'] = dict(checker=json.loads(result.stdout),
        sources={str(p.resolve()):sha(p) for p in (evidence_path, experiment_path, actions_path, checker, Path(__file__),
                                                Path(__file__).with_name('coordinated_metrics.py'),
                                                *([metrics_path] if metrics_path.exists() else []),
                                                *([final_path] if final_path.exists() else []))})
    (args.output/'analysis.json').write_text(json.dumps(report, indent=2, allow_nan=False)+'\n')
    rows = list(stage_table(report))
    if rows:
        with (args.output/'stages.csv').open('w', newline='', encoding='utf-8') as stream:
            writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    render(report, args.output)
    print(json.dumps(dict(output=str(args.output), confirmedActions=len(report['actions']),
                         independentProgressActions=sum(bool(a['independentProgress']) for a in report['actions']))))


if __name__ == '__main__':
    main()
