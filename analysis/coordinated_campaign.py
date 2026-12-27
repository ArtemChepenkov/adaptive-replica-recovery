"""Immutable V2 comparison plans. A valid snapshot is not physical admission.

freeze/plan/verify are offline. Render refuses cases without independently
selected baselines, matching no-recovery controls and pilot-derived data/H.
"""
import argparse
import copy
import csv
import hashlib
import importlib.util
import json
import math
import random
import re
import stat
from pathlib import Path

import yaml

from .coordinated_metrics import analyze_run, duration_seconds, request_outcomes

ROOT = Path(__file__).resolve().parents[1]
MIB = 1048576
METHODS = ('fixed-low', 'fixed-pilot', 'stock', 'legacy', 'rate-only', 'coordinated')
SCENARIOS = ('stable', 'load-step', 'network', 'disk')
SCOPE = 'INDEPENDENT_BASELINE_PILOT'
COMPLETION_POLICY = 'COMPLETE_OWNED_TASK_INVENTORY_OR_FINALIZED_OWNED_LEDGER_WITH_PROPOSAL_INVENTORY_OR_PRE_CLEANUP_PLACEMENT'


def _integer(value, name, minimum=0):
    if type(value) is not int or value < minimum:
        raise ValueError(f'{name} must be an integer >= {minimum}')
    return value


def _canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(',', ':'), allow_nan=False).encode('utf-8')


def _sha(path):
    digest = hashlib.sha256()
    with Path(path).open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(block)
    return digest.hexdigest()


def _load(path):
    path = Path(path)
    content = path.read_text(encoding='utf-8-sig')
    value = json.loads(content) if path.suffix.lower()=='.json' else yaml.safe_load(content)
    if not isinstance(value, dict):
        raise ValueError(f'object document required: {path}')
    _canonical(value)
    return value


def _owned(root, relative):
    if not isinstance(relative, str) or not relative or Path(relative).is_absolute() \
            or '\\' in relative or ':' in relative or '..' in Path(relative).parts:
        raise ValueError('project-relative paths without traversal required')
    candidate = root / relative
    current = root
    for component in Path(relative).parts:
        current = current/component
        if current.is_symlink() or getattr(current,'is_junction',lambda:False)():
            raise ValueError('symbolic link/junction inputs are not frozen bindings')
    path = candidate.resolve()
    if not path.is_relative_to(root.resolve()):
        raise ValueError('project-relative path escapes project')
    return path


def _relative(root, path):
    try:
        return Path(path).absolute().relative_to(root.resolve()).as_posix()
    except ValueError as error:
        raise ValueError('project-relative input required') from error


def _names(values, name):
    if not isinstance(values, (list, tuple)) or not values \
            or any(not isinstance(v, str) or not v.strip() for v in values) or len(set(values)) != len(values):
        raise ValueError(f'{name} must contain distinct nonempty names')
    return list(values)


def blocked_order(scenarios, methods, repeats, seed):
    """Shuffle complete paired blocks, then methods within each block."""
    scenarios, methods = _names(scenarios, 'scenarios'), _names(methods, 'methods')
    _integer(repeats, 'repeats', 1); _integer(seed, 'seed')
    rng = random.Random(seed)
    blocks = [(scenario, repetition) for scenario in scenarios for repetition in range(1, repeats + 1)]
    rng.shuffle(blocks)
    rows = []
    for scenario, repetition in blocks:
        choices = methods.copy(); rng.shuffle(choices)
        block_seed = int.from_bytes(hashlib.sha256(f'{seed}:{scenario}:{repetition}'.encode()).digest()[:8], 'big') & ((1 << 63)-1)
        for method in choices:
            rows.append(dict(order=len(rows)+1, scenario=scenario, repetition=repetition,
                             method=method, seed=block_seed, block=f'{scenario}:{repetition}'))
    return rows


def select_baselines(records, scenarios, rates, concurrencies):
    """Select only over the complete predeclared grid; failures remain in records.

    Durations are observed completion upper bounds, never exact physical times.
    The Pareto label is explicit when no candidate meets observed SLO criteria.
    """
    expected = {(s, r, c) for s in scenarios for r in rates for c in concurrencies}
    indexed = {}
    for row in records:
        _integer(row['rateMiBps'], 'candidate rate', 1); _integer(row['concurrency'], 'candidate concurrency', 1)
        key = (row['scenario'], row['rateMiBps'], row['concurrency'])
        if key in indexed:
            raise ValueError('duplicate independent candidate')
        if key not in expected:
            raise ValueError('candidate outside predeclared grid')
        indexed[key] = row
    if set(indexed) != expected:
        raise ValueError('complete predeclared independent candidate grid required')
    candidates = []
    for rate in rates:
        for concurrency in concurrencies:
            group = [indexed[(s, rate, concurrency)] for s in scenarios]
            known = all(row.get('adequateCoverage') is True and row.get('workVerified') is True
                        and row.get('outcome') == 'COMPLETED'
                        and type(row.get('recoveryDurationUpperBoundSeconds')) in (int, float)
                        and math.isfinite(row['recoveryDurationUpperBoundSeconds'])
                        and row['recoveryDurationUpperBoundSeconds'] >= 0 for row in group)
            if known:
                for row in group:
                    for field in ('violationSeconds','latencyAreaMsSeconds'):
                        if type(row.get(field)) not in (int,float) or not math.isfinite(row[field]) or row[field]<0:
                            raise ValueError('finite nonnegative candidate SLO quantities required')
                candidates.append(dict(rateMiBps=rate, concurrency=concurrency,
                    feasible=all(row.get('observedSloSatisfied') is True for row in group),
                    duration=sum(row['recoveryDurationUpperBoundSeconds'] for row in group),
                    violations=sum(row['violationSeconds'] for row in group),
                    area=sum(row['latencyAreaMsSeconds'] for row in group)))
    empty = dict(status='BLOCKED', fixedPilot=None, rateOnlyConcurrency=None,
                 selectionRule=None, paretoCandidates=[], evaluatedCandidates=len(indexed))
    if not candidates:
        return empty
    feasible = [row for row in candidates if row['feasible']]
    pareto = []
    if feasible:
        chosen = min(feasible, key=lambda row: (row['duration'], row['rateMiBps'], row['concurrency']))
        rule = 'OBSERVED_SLO_THEN_COMPLETION_UPPER_BOUND'
    else:
        for row in candidates:
            values = (row['violations'], row['area'], row['duration'])
            if not any(all(other[k] <= v for k, v in zip(('violations','area','duration'), values))
                       and any(other[k] < v for k, v in zip(('violations','area','duration'), values))
                       for other in candidates):
                pareto.append(row)
        chosen = min(pareto, key=lambda row: (row['violations'], row['area'], row['duration'], row['rateMiBps'], row['concurrency']))
        rule = 'PARETO_COMPROMISE_NOT_SLO_FEASIBLE'
    return dict(status='SELECTED', fixedPilot={k:chosen[k] for k in ('rateMiBps','concurrency')},
                rateOnlyConcurrency=chosen['concurrency'], selectionRule=rule,
                paretoCandidates=pareto, evaluatedCandidates=len(indexed),
                durationSemantics='SUM_OF_OBSERVED_COMPLETION_UPPER_BOUNDS_OVER_PREDECLARED_PILOT_CASES')


def _owned_proposals(frames,execution,bound):
    inventory={};first_seen={};total=None
    keys=('pendingPartitionMovement','inProgressPartitionMovement','completedPartitionMovement')
    for frame in frames:
        if frame['observerElapsedNanos']>bound:continue
        state=(frame.get('body') or {}).get('ExecutorState') or {}
        if (state.get('triggeredUserTaskId') or state.get('triggeredSelfHealingTaskId'))!=execution:continue
        # ExecutorState intentionally omits task inventory while preparing a
        # plan. Only this empty prefix may precede the full immutable inventory.
        if state.get('state') in ('STARTING_EXECUTION','INITIALIZING_PROPOSAL_EXECUTION',
                                  'GENERATING_PROPOSALS_FOR_EXECUTION'):
            if total is not None or 'numTotalPartitionMovements' in state \
                    or any(key in state for key in (*keys,'abortingPartitionMovement',
                                                    'abortedPartitionMovement','deadPartitionMovement')):
                return None
            continue
        count=state.get('numTotalPartitionMovements')
        if type(count) is not int or count<=0 or total is not None and count!=total:return None
        total=count
        if any(state.get(key) for key in ('abortingPartitionMovement','abortedPartitionMovement','deadPartitionMovement')):return None
        for task in [task for key in keys for task in state.get(key,[])]:
            proposal=task.get('proposal') or {};part=proposal.get('topicPartition') or {}
            old,new=proposal.get('oldReplicas'),proposal.get('newReplicas')
            if type(task.get('executionId')) is not int or task['executionId']<0 \
                    or task.get('type')!='INTER_BROKER_REPLICA_ACTION' \
                    or task.get('state') not in ('PENDING','IN_PROGRESS','COMPLETED') \
                    or not isinstance(part.get('topic'),str) or not part['topic'] \
                    or type(part.get('partition')) is not int or part['partition']<0 \
                    or type(proposal.get('oldLeader')) is not int \
                    or any(not isinstance(replicas,list) or not replicas or len(set(replicas))!=len(replicas)
                           or any(type(b) is not int or b<0 for b in replicas) for replicas in (old,new)):
                return None
            previous=inventory.setdefault(task['executionId'],proposal)
            first_seen.setdefault(task['executionId'],frame['observerElapsedNanos'])
            if previous!=proposal:return None
    if not total or len(inventory)!=total or len({(p['topicPartition']['topic'],p['topicPartition']['partition'])
                                                for p in inventory.values()})!=total:return None
    return inventory,first_seen,total


def completed_work(frames, execution, *, control_frames=(), completion_bound_nanos=None, expected_concurrency=None):
    """Prove work before cleanup/H, including CC's sparse terminal-state format.

    NO_TASK_IN_PROGRESS clears UUID and task lists. A finalized, lossless owned
    admission ledger can bridge that poll gap only with the full immutable
    proposal inventory already captured from this execution.
    """
    bound=frames[-1]['observerElapsedNanos'] if frames else -1
    if completion_bound_nanos is not None:bound=min(bound,completion_bound_nanos)
    if expected_concurrency is not None:
        _integer(expected_concurrency,'expected fixed concurrency',1)
        for frame in control_frames:
            ledger=(frame.get('body') or {}).get('coordinatedTaskEvents') or {}
            if frame['observerElapsedNanos']>bound or ledger.get('executionId')!=execution:continue
            if any(type(event.get(key)) is not int or event[key]!=expected_concurrency
                   for event in ledger.get('events',[]) for key in ('actualManagerC','confirmedAdmissionC','effectiveAdmissionC')):
                return dict(verified=False,completionObservedElapsedNanos=None,evidence='FIXED_CONCURRENCY_HISTORY_CONTRADICTS_CANDIDATE')
    for frame in frames:
        if frame['observerElapsedNanos']>bound:continue
        state = (frame.get('body') or {}).get('ExecutorState') or {}
        owner = state.get('triggeredUserTaskId') or state.get('triggeredSelfHealingTaskId')
        total, tasks = state.get('numTotalPartitionMovements'), state.get('completedPartitionMovement')
        empty = ('pendingPartitionMovement','inProgressPartitionMovement','abortingPartitionMovement',
                 'abortedPartitionMovement','deadPartitionMovement')
        if owner == execution and type(total) is int and total > 0 and isinstance(tasks, list) and len(tasks) == total \
                and all(state.get(key) == [] for key in empty) \
                and all(isinstance(t, dict) and type(t.get('executionId')) is int and t['executionId'] >= 0
                        and t.get('type') == 'INTER_BROKER_REPLICA_ACTION' and t.get('state') == 'COMPLETED' for t in tasks) \
                and len({t['executionId'] for t in tasks}) == total:
            return dict(verified=True, completionObservedElapsedNanos=_integer(frame['observerElapsedNanos'], 'completion capture'),
                        evidence='COMPLETE_OWNED_TASK_INVENTORY', taskCount=total,completedTasks=copy.deepcopy(tasks))
    owned=_owned_proposals(frames,execution,bound)
    if owned is not None:
        inventory,first_seen,total=owned
        if total and len(inventory)==total and len({(p['topicPartition']['topic'],p['topicPartition']['partition'])
                                                  for p in inventory.values()})==total:
            from .coordinated_pilot import admission_ledger
            captured_controls=[]
            for frame in control_frames:
                if frame['observerElapsedNanos']>bound:continue
                captured_controls.append(frame)
                ledger=(frame.get('body') or {}).get('coordinatedTaskEvents') or {}
                events=ledger.get('events') or []
                if ledger.get('schemaVersion')!=1 or ledger.get('executionId')!=execution \
                        or ledger.get('finalized') is not True or ledger.get('stopMark') is not None \
                        or len(events)!=2*total or ledger.get('nextSequence')!=2*total \
                        or [e.get('sequence') for e in events]!=list(range(2*total)) \
                        or max(first_seen.values())>frame['observerElapsedNanos']:
                    continue
                try:replayed=admission_ledger(captured_controls,execution)
                except ValueError:continue
                admitted=set();completed=set();valid=replayed['complete']
                for event in events:
                    task=event.get('taskId');proposal=inventory.get(task)
                    if proposal is None or event.get('kind') not in ('ADMITTED','COMPLETED'):
                        valid=False;break
                    part=proposal['topicPartition'];target=sorted(set(proposal['newReplicas'])-set(proposal['oldReplicas']))
                    manager,confirmed=event.get('actualManagerC'),event.get('confirmedAdmissionC')
                    if event.get('topic')!=part['topic'] or event.get('partition')!=part['partition'] \
                            or event.get('sourceBroker')!=proposal['oldLeader'] or event.get('targetBrokers')!=target \
                            or not target or type(manager) is not int or manager<1 \
                            or type(confirmed) is not int or confirmed<1 \
                            or event.get('effectiveAdmissionC')!=min(manager,confirmed) \
                            or expected_concurrency is not None and (manager!=expected_concurrency or confirmed!=expected_concurrency):
                        valid=False;break
                    seen=admitted if event['kind']=='ADMITTED' else completed
                    if task in seen or event['kind']=='ADMITTED' and event['activeAfter']>min(manager,confirmed):
                        valid=False;break
                    seen.add(task)
                if valid and admitted==completed==set(inventory) and events[-1]['activeAfter']==0:
                    tasks=[dict(executionId=i,type='INTER_BROKER_REPLICA_ACTION',state='COMPLETED',proposal=copy.deepcopy(p))
                           for i,p in sorted(inventory.items())]
                    return dict(verified=True,completionObservedElapsedNanos=frame['observerElapsedNanos'],
                        evidence='COMPLETE_OWNED_FINALIZED_LEDGER_AND_PROPOSAL_INVENTORY',taskCount=total,
                        completedTasks=tasks,ledgerCompletionElapsedNanos=events[-1]['elapsedNanos'],
                        ledgerClockDomain=replayed['clockDomain'])
    return dict(verified=False, completionObservedElapsedNanos=None, evidence='WORK_UNVERIFIED')


def _rows(path):
    return [json.loads(line) for line in path.read_text(encoding='utf-8-sig').splitlines() if line.strip()]


def _source_receipts(rows,clock_id):
    """Validate every Task17 HTTP receipt, then adapt typed negatives in memory.

    The shared Task16 evaluator knows HTTP_REQUEST_FAILED. This compatibility
    view retains every bracket/status and never creates an observation body;
    original typed receipts remain separately reported and hashed unchanged.
    """
    view=[];previous=-1
    for row in rows:
        left=_integer(row.get('observerStartElapsedNanos'),'source query start')
        right=_integer(row.get('observerElapsedNanos'),'source query end')
        if not previous<=left<right or 'body' not in row \
                or 'observerClockId' in row and row['observerClockId']!=clock_id:
            raise ValueError('source receipts require same-clock ordered nonoverlapping query brackets')
        previous=right;body=row['body'];reason=row.get('unavailable');code=row.get('httpStatus')
        if isinstance(body,dict):
            if reason is not None or 'httpStatus' in row and (type(code) is not int or code!=200):
                raise ValueError('source observation body contradicts HTTP receipt status')
            view.append(dict(row));continue
        if body is not None:raise ValueError('source receipt body must be an object or an explicit unavailable result')
        status=re.fullmatch(r'HTTP_STATUS_(\d{3})',reason) if isinstance(reason,str) else None
        valid=False
        if status:
            valid=type(code) is int and code==int(status.group(1)) and 100<=code<=599 and not 200<=code<300 \
                and 'transportExitCode' not in row
        elif reason=='HTTP_REQUEST_FAILED':
            legacy=not any(key in row for key in ('observerClockId','httpStatus','transportExitCode','error'))
            valid=legacy or (type(row.get('transportExitCode')) is int and row['transportExitCode']!=0
                and 'httpStatus' in row and (code is None or type(code) is int and 0<=code<=599) and isinstance(row.get('error'),str))
        elif reason=='HTTP_DEADLINE_EXCEEDED':
            valid='httpStatus' not in row and 'transportExitCode' not in row
        elif reason in ('HTTP_BODY_TOO_LARGE','INVALID_JSON'):
            valid=type(code) is int and code==200 and 'transportExitCode' not in row \
                and (reason!='INVALID_JSON' or isinstance(row.get('error'),str))
        if not valid:raise ValueError('source unavailable receipt contradicts the collector transport contract')
        view.append(dict(row,unavailable='HTTP_REQUEST_FAILED',reportedUnavailable=reason))
    return view


def _captured_raw_audit(attempt,root,files):
    """Replay the original collection hashes before freezing current files."""
    manifest=_owned(root,_relative(root,attempt/'raw-sha256.json'));captured=_load(manifest)
    actual={path.relative_to(attempt).as_posix() for path in attempt.rglob('*') if path.is_file() and path!=manifest}
    required={'protocol.yaml','protocol.sha256','plan.json','input.json','pilot-run.json'}
    if not required.issubset(captured) or set(captured)!=actual:
        raise ValueError('captured raw hash manifest must include the complete original attempt inventory')
    for relative,digest in captured.items():
        path=_owned(root,_relative(root,attempt/relative))
        if not path.is_relative_to(attempt) or not isinstance(digest,str) or len(digest)!=64 \
                or not path.is_file() or _sha(path)!=digest:
            raise ValueError('captured pilot raw file SHA mismatch: '+relative)
        files.add(path)
    files.add(manifest)
    return dict(verified=True,fileCount=len(captured))


def _evaluation_bounds(markers,horizon):
    by_kind={row['sourceMarker']['kind']:row for row in markers}
    start=_integer(by_kind['H_START']['sourceMarker']['sourceElapsedNanos'],'original source H start')
    original_end=_integer(by_kind['H_END']['sourceMarker']['sourceElapsedNanos'],'original source H end')
    requested_end=start+int(horizon*1e9);end=min(requested_end,original_end)
    if not start<end:raise ValueError('positive common evaluation H required')
    return dict(scope='DERIVED_SOURCE_BOUNDS_NOT_CAPTURED_MARKERS',startElapsedNanos=start,endElapsedNanos=end,
        targetEndElapsedNanos=requested_end,unknownClippedTailNanos=requested_end-end,
        declaredHorizonSeconds=horizon,evaluatedHorizonSeconds=(end-start)/1e9,
        availableHorizonSeconds=(end-start)/1e9,
        originalMarkerHorizonSeconds=(original_end-start)/1e9,originalEndElapsedNanos=original_end,
        fullDeclaredHorizonAvailable=end==requested_end,
        markerRttNanos={kind:row.get('rttNanos') for kind,row in by_kind.items() if kind in ('H_START','H_END')},
        markerTransportUncertaintyPreserved=True)


def _evaluation_replay(attempt,run,markers,analysis,horizon,root,files):
    """Replay the same fixed source H from complete original CSV/publications.

    End sequence is derived only after proof of the complete submitted source
    prefix. request_outcomes independently checks every sequence/time boundary.
    Original markers remain untouched; derived bounds are explicitly labelled.
    """
    bounds=_evaluation_bounds(markers,horizon);passport=_load(run/'producer.json')
    session=passport['loadSessionId']
    if Path(session).name!=session or '\\' in session:raise ValueError('path-safe live source session required')
    directory=_owned(root,_relative(root,attempt/'runtime/load-output'/session))
    paths=[directory/name for name in ('observations.jsonl','source.json','producer.json','requests.csv')]
    for path in paths:_owned(root,_relative(root,path))
    files.update(paths);files.add(run/'requests.csv')
    descriptor,archived_passport=_load(paths[1]),_load(paths[2]);spec=_load(run/'experiment.json')['spec']
    if archived_passport!=passport or any(descriptor.get(key)!=passport.get(key) for key in ('loadSessionId','sourceInstanceId')) \
            or descriptor.get('schemaVersion')!=2 or descriptor.get('seed')!=spec['seed'] \
            or paths[3].read_bytes()!=(run/'requests.csv').read_bytes():
        raise ValueError('original source archive/producer/CSV differs from owned Runner input')
    archive=_rows(paths[0])
    if any(row.get('controlHash')!=descriptor.get('controlHash') for row in archive):
        raise ValueError('source publication control hash differs from original source descriptor')
    original=analysis['requests'];planned=original.get('plannedInH') or {}
    if original.get('rawRecordsComplete') is not True or original.get('drainComplete') is not True \
            or planned.get('notSubmitted')!=0 or planned.get('unknownAfterDrain')!=0:
        raise ValueError('complete submitted/drained original prefix required for derived request cohort')
    by_kind={row['sourceMarker']['kind']:row['sourceMarker'] for row in markers}
    submitted=_integer(by_kind['H_END']['actuallySubmitted'],'original submitted prefix')
    completion=_load(run/'source-completion.json');counts=completion.get('counters') or {}
    if counts.get('planned')!=submitted or counts.get('actuallySubmitted')!=submitted:
        raise ValueError('original source completion does not close the full submitted prefix')
    last=0
    with (run/'requests.csv').open(encoding='utf-8-sig',newline='') as stream:
        for row in csv.DictReader(stream):
            if int(row['plannedElapsedNanos'])<bounds['endElapsedNanos']:last=max(last,int(row['sequence'])+1)
    totals=dict(firstSequenceInclusive=by_kind['H_START']['plannedBefore'],lastSequenceExclusive=last,
        submittedPrefixCount=submitted,drainComplete=True)
    with (run/'requests.csv').open(encoding='utf-8-sig',newline='') as stream:
        requests=request_outcomes(csv.DictReader(stream),bounds['startElapsedNanos'],bounds['endElapsedNanos'],totals)
    if requests['clockDomain']!=original['clockDomain']:raise ValueError('derived request cohort source identity changed')
    requests.update(boundaryUncertain=original.get('boundaryUncertain'),evaluationBounds=bounds,
        plannedInHScope='CAPTURED_AVAILABLE_H_ONLY',targetHorizonSeconds=horizon,
        availableHorizonSeconds=requests['sourceHorizonSeconds'],
        fullTargetHRequestCohortAvailable=bounds['fullDeclaredHorizonAvailable'],
        fullTargetPlannedInH=requests['plannedInH'] if bounds['fullDeclaredHorizonAvailable'] else None)
    return bounds,requests,archive


def _completion_bound(source_rows, markers, evaluation_end_nanos=None):
    """Two real publications prove a causal pre-H query start despite caching.

    Pinned LoadMetricsService serializes snapshot creation and volatile publication
    under observationOutput. For distinct A -> B -> C, read(A) < publish(B) <
    create(C). Thus queryStart(A) precedes H when C.sourceElapsed <= H_END.
    One advance is insufficient: B may have been created before read(A), while
    awaiting persistence/publication. No source/collector clocks are subtracted.
    """
    bounds={row['sourceMarker']['kind']:row['sourceMarker'] for row in markers}
    start,end=bounds.get('H_START'),bounds.get('H_END');fields=('loadSessionId','sourceInstanceId')
    if start is None or end is None:return None
    identity=tuple(start.get(key) for key in fields)
    if any(not isinstance(value,str) or not value for value in identity) \
            or tuple(end.get(key) for key in fields)!=identity:return None
    limit=min(end['sourceElapsedNanos'],evaluation_end_nanos) if evaluation_end_nanos is not None else end['sourceElapsedNanos']
    anchors=[];previous_end=-1;sequence=-1;source_time=-1
    for row in source_rows:
        left,right=row.get('observerStartElapsedNanos'),row.get('observerElapsedNanos')
        if type(left) is not int or type(right) is not int or left<previous_end or not 0<=left<right:
            raise ValueError('causal source boundary requires sequential nonoverlapping collector query brackets')
        previous_end=right;body=row.get('body')
        if not isinstance(body,dict) or body.get('schemaVersion')!=2:continue
        current_seq,current_time=body.get('snapshotSequence'),body.get('sourceElapsedNanos')
        if tuple(body.get(key) for key in fields)!=identity \
                or type(current_seq) is not int or type(current_time) is not int or current_seq<0 or current_time<0:
            raise ValueError('causal source boundary requires same-source snapshot identity')
        if current_seq==sequence and current_time==source_time:continue
        if current_seq<=sequence or current_time<=source_time:
            raise ValueError('causal source boundary snapshot sequence/time regressed')
        sequence,source_time=current_seq,current_time
        if start['sourceElapsedNanos']<=source_time<=limit:anchors.append(row)
    return anchors[-3]['observerStartElapsedNanos'] if len(anchors)>=3 else None


def _censor_bound(source_rows,markers,evaluation_end_nanos=None):
    bounds={row['sourceMarker']['kind']:row['sourceMarker']['sourceElapsedNanos'] for row in markers}
    end=bounds.get('H_END')
    if end is None:return None
    if evaluation_end_nanos is not None:end=evaluation_end_nanos
    after=[row for row in source_rows if isinstance(row.get('body'),dict)
           and row['body'].get('schemaVersion')==2 and row['body'].get('sourceElapsedNanos',-1)>end]
    return after[0]['observerElapsedNanos'] if after else None


def _horizon_censor(frames,execution,bound,maximum_gap):
    """A fresh owned work snapshot at H proves right censoring, not completion."""
    available=[frame for frame in frames if bound is not None and frame['observerElapsedNanos']>=bound]
    if available:
        frame=available[0];state=(frame.get('body') or {}).get('ExecutorState') or {}
        lists=('pendingPartitionMovement','inProgressPartitionMovement','completedPartitionMovement')
        tasks=[task for key in ('pendingPartitionMovement','inProgressPartitionMovement','completedPartitionMovement')
               for task in state.get(key,[])]
        if frame['observerElapsedNanos']-bound<=maximum_gap*1e9 \
                and (state.get('triggeredUserTaskId') or state.get('triggeredSelfHealingTaskId'))==execution \
                and type(state.get('numTotalPartitionMovements')) is int and state['numTotalPartitionMovements']>0 \
                and len(tasks)==state['numTotalPartitionMovements'] \
                and all(type(task.get('executionId')) is int and task['executionId']>=0
                        and task.get('type')=='INTER_BROKER_REPLICA_ACTION' for task in tasks) \
                and all(task.get('state')==status for key,status in zip(lists,('PENDING','IN_PROGRESS','COMPLETED'))
                        for task in state.get(key,[])) \
                and len({task['executionId'] for task in tasks})==len(tasks) \
                and (state.get('pendingPartitionMovement') or state.get('inProgressPartitionMovement')) \
                and not any(state.get(key) for key in ('abortingPartitionMovement','abortedPartitionMovement','deadPartitionMovement')):
            return dict(verified=True,evidence='FRESH_OWNED_UNFINISHED_TASK_INVENTORY_AT_H',
                executionId=execution,observedElapsedNanos=frame['observerElapsedNanos'],horizonCollectorBoundNanos=bound)
    return dict(verified=False,evidence='UNFINISHED_WORK_AT_H_NOT_CONFIRMED')


def _lifetime_censor(frames,controls,execution,bound,analysis,markers,events,evaluation,expected_c):
    """Closed task history proves CC lifetime censoring, not Kafka byte progress.

    In this exclusive Runner-owned lab, stopRecovery(USER_REQUEST) is invoked
    during cleanup only after synchronous H_END persistence and cohort drain.
    CC COMPLETED is terminal: a never-admitted task or cleanup DEAD/ABORTED task
    therefore did not complete as a CC task before this operation ended.
    """
    unknown=dict(verified=False,evidence='CLOSED_OPERATION_LIFETIME_CENSOR_UNCONFIRMED')
    measurement=analysis['measurement'];timeline=measurement['timeline']
    if bound is None \
            or measurement.get('lifecycleComplete') is not True \
            or measurement.get('coveredDurationSeconds',-1)<measurement['horizonSeconds'] \
            or timeline.get('recoveryFinished') is not None \
            or (analysis['finalState'],analysis.get('reason')) not in (
                ('FAILED','RECOVERY_UNCONFIRMED_BY_HORIZON'),('COMPLETED','MEASUREMENT_HORIZON_COMPLETED')):
        return unknown
    stages={}
    for event in events:
        match=re.fullmatch(r'MEASUREMENT_STAGE_(H_END|COHORT_DRAIN|CLEANUP) runnerElapsedNanos=(\d+)',event.get('message',''))
        if match and event.get('source')=='runner':
            name,at=match.group(1),int(match.group(2))
            if name in stages and stages[name]!=at:return unknown
            stages[name]=at
    ends=[row for row in markers if row['sourceMarker']['kind']=='H_END']
    if len(ends)!=1 or set(stages)!={'H_END','COHORT_DRAIN','CLEANUP'}:return unknown
    marker=ends[0];before=marker.get('runnerBeforeElapsedNanos');after=marker.get('runnerAfterElapsedNanos')
    fault=(timeline.get('faultConfirmed') or {}).get('elapsedNanos')
    if type(before) is not int or type(after) is not int or type(fault) is not int \
            or marker.get('eventId')!=analysis.get('experimentId','')+':H_END' \
            or marker.get('rttNanos')!=after-before or marker['sourceMarker']['sourceElapsedNanos']<evaluation['endElapsedNanos'] \
            or not stages['H_END']<=before<=after<=stages['COHORT_DRAIN']<=stages['CLEANUP'] \
            or before<fault+measurement['horizonSeconds']*1e9:return unknown
    owned=_owned_proposals(frames,execution,bound)
    if owned is None:return unknown
    inventory,first_seen,total=owned
    for row in controls:
        control=(row.get('body') or {}).get('coordinatedControl') or {}
        if control.get('executionId')==execution and control.get('phase')=='CONTROL_ERROR':return unknown
    from .coordinated_pilot import admission_ledger
    try:replayed=admission_ledger(controls,execution)
    except ValueError:return unknown
    for row in controls:
        ledger=(row.get('body') or {}).get('coordinatedTaskEvents') or {};stop=ledger.get('stopMark') or {}
        history=ledger.get('events') or []
        if ledger.get('schemaVersion')!=1 or ledger.get('executionId')!=execution or ledger.get('finalized') is not True \
                or not history or ledger.get('nextSequence')!=len(history) \
                or [event.get('sequence') for event in history]!=list(range(len(history))) \
                or history!=replayed['events'] or max(first_seen.values())>row['observerElapsedNanos'] \
                or stop.get('cause')!='USER_REQUEST' or type(stop.get('beforeSequence')) is not int \
                or not 0<=stop['beforeSequence']<=len(history) or type(stop.get('elapsedNanos')) is not int or stop['elapsedNanos']<0:
            continue
        admitted=set();terminal={};valid=replayed['complete']
        for event in history:
            task=event.get('taskId');proposal=inventory.get(task);kind=event.get('kind')
            if proposal is None or kind not in ('ADMITTED','COMPLETED','ABORTING','ABORTED','DEAD'):
                valid=False;break
            part=proposal['topicPartition'];target=sorted(set(proposal['newReplicas'])-set(proposal['oldReplicas']))
            if event.get('topic')!=part['topic'] or event.get('partition')!=part['partition'] \
                    or event.get('sourceBroker')!=proposal['oldLeader'] or event.get('targetBrokers')!=target \
                    or not target or any(type(event.get(key)) is not int or event[key]!=expected_c
                        for key in ('actualManagerC','confirmedAdmissionC','effectiveAdmissionC')):
                valid=False;break
            if kind=='ADMITTED':
                if task in admitted or event['sequence']>=stop['beforeSequence'] or event['activeAfter']>expected_c:
                    valid=False;break
                admitted.add(task)
            elif kind in ('COMPLETED','ABORTED','DEAD'):
                if task in terminal:valid=False;break
                terminal[task]=kind
            if kind in ('ABORTING','ABORTED','DEAD') and (event['sequence']<stop['beforeSequence'] or event['elapsedNanos']<stop['elapsedNanos']):
                valid=False;break
        never=set(inventory)-admitted;incomplete={task for task,kind in terminal.items() if kind!='COMPLETED'}
        if valid and admitted==set(terminal) and history[-1]['activeAfter']==0 and (never or incomplete):
            return dict(verified=True,evidence='COMPLETE_CLOSED_OWNED_TASK_LIFETIME_AFTER_H_CLEANUP',
                scope='CC_TASK_LIFETIME_CENSORED_NOT_BYTE_TRANSFER_COMPLETION',executionId=execution,
                censorDeadlineClock='RUNNER_FAULT_CONFIRMED_MONOTONIC_H',
                taskCount=total,neverAdmittedTaskIds=sorted(never),nonCompletedTerminalTaskIds=sorted(incomplete),
                terminalOutcomes={str(task):kind for task,kind in terminal.items()},
                exclusiveRunnerCleanupStopAssumption=True,runnerLifecycleStages=stages,
                finalLedgerObservedElapsedNanos=row['observerElapsedNanos'])
    return unknown


def _candidate_outcome(analysis, adequate, censor):
    """Retain technical failures; horizon censoring is a separate method outcome."""
    measurement=analysis['measurement'];timeline=measurement['timeline']
    if (analysis['finalState'],analysis.get('reason')) in (
            ('FAILED','RECOVERY_UNCONFIRMED_BY_HORIZON'),('COMPLETED','MEASUREMENT_HORIZON_COMPLETED')) \
            and adequate and measurement.get('lifecycleComplete') is True \
            and measurement.get('coveredDurationSeconds',-1)>=measurement['horizonSeconds'] \
            and timeline.get('recoveryFinished') is None and timeline.get('measurementStopped') and censor['verified']:
        return 'TIMEOUT'
    return analysis['finalState']


def _bounded_schedule(schedule,horizon):
    remaining=horizon;result=[]
    for phase in schedule:
        length=min(remaining,duration_seconds(phase['duration']))
        if length<=0:break
        rate=phase['requestsPerSecond'];_integer(rate,'offered RPS')
        if result and result[-1][1]==rate:result[-1]=(result[-1][0]+length,rate)
        else:result.append((length,rate))
        remaining-=length
    if remaining>1e-6:raise ValueError('pilot schedule does not cover H')
    return result


def _producer_passport(run,spec,analysis,markers,source_rows,files):
    """Bind actual producer settings to raw requests, never to a seed passport."""
    path=run/'producer.json';completion_path=run/'source-completion.json';files.update((path,completion_path))
    passport,completion=_load(path),_load(completion_path)
    fields=('loadSessionId','sourceInstanceId');identity=tuple(passport.get(key) for key in fields)
    settings=passport.get('settings') or {};routing=passport.get('routing') or {};load=spec['load']
    if passport.get('schemaVersion')!=2 or any(not isinstance(value,str) or not value for value in identity) \
            or completion.get('schemaVersion')!=2 or tuple(completion.get(key) for key in fields)!=identity \
            or analysis['requests'].get('clockDomain')!=f'source:{identity[0]}/{identity[1]}' \
            or passport.get('settingsAvailable') is not True or settings.get('acks')!='-1' \
            or settings.get('enable.idempotence') is not True or settings.get('client.id')!=load['clientId'] \
            or passport.get('clientId')!=load['clientId'] or passport.get('messageSizeBytes')!=load['messageSizeBytes'] \
            or routing!={'topic':load['topic'],'targetPartitions':load['targetPartitions'],'partitionPolicy':'EXPLICIT_ROUND_ROBIN'}:
        raise ValueError('live producer passport differs from actual source/workload/settings')
    observed=[row['sourceMarker'] for row in markers]
    observed.extend(row['body'] for row in source_rows if isinstance(row.get('body'),dict) and row['body'].get('schemaVersion')==2)
    if not observed or any(tuple(row.get(key) for key in fields)!=identity for row in observed):
        raise ValueError('live producer passport/source identity differs from captured raw source')
    return dict(verified=True,loadSessionId=identity[0],sourceInstanceId=identity[1],
                brokerRoutingVerified=passport.get('brokerRoutingVerified') is True)


def _routing_replay(attempt,root,files):
    helper=Path(__file__).resolve().parents[1]/'infrastructure/tests/pilot-routing-audit.py'
    spec=importlib.util.spec_from_file_location('campaign_routing_replay',helper)
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    report=module.replay(attempt);files.add(helper)
    if report.get('scope')!='POST_H_DRAIN_ROUTING_ONLY_NOT_RECOVERY_PROOF' \
            or report.get('passed') is not True or report.get('brokerRoutingVerified') is not True:
        raise ValueError('independent live partition routing was not verified')
    for path in report['inputFiles']:
        path=_owned(root,_relative(root,path))
        if not path.is_relative_to(attempt):raise ValueError('routing evidence escapes its attempt')
        files.add(path)
    return {key:report[key] for key in ('scope','passed','brokerRoutingVerified','inputs')}


def _idle_control(frames, source_rows, markers, horizon, maximum_gap, evaluation_end_nanos=None):
    """Bound idle observations in collector time using source-H query brackets."""
    bounds={row['sourceMarker']['kind']:row['sourceMarker']['sourceElapsedNanos'] for row in markers}
    start,end=bounds.get('H_START'),bounds.get('H_END')
    if start is None or end is None:return dict(verified=False,reason='SOURCE_HORIZON_UNAVAILABLE')
    if evaluation_end_nanos is not None:end=min(end,evaluation_end_nanos)
    anchors=[row for row in source_rows if isinstance(row.get('body'),dict)
             and row['body'].get('schemaVersion')==2
             and start<=row['body'].get('sourceElapsedNanos',-1)<=end]
    if len(anchors)<2 or (anchors[-1]['body']['sourceElapsedNanos']-anchors[0]['body']['sourceElapsedNanos'])/1e9<horizon-2*maximum_gap:
        return dict(verified=False,reason='SOURCE_COLLECTOR_HORIZON_BRACKET_TOO_SHORT')
    left=anchors[0].get('observerStartElapsedNanos',anchors[0]['observerElapsedNanos'])/1e9
    right=anchors[-1]['observerElapsedNanos']/1e9
    idle=[]
    for frame in frames:
        stamp=frame['observerElapsedNanos']/1e9
        if not left-maximum_gap<=stamp<=right+maximum_gap:continue
        state=(frame.get('body') or {}).get('ExecutorState') or {}
        if state.get('state')=='NO_TASK_IN_PROGRESS' and not any(state.get(key,0)>0 for key in
                ('numTotalPartitionMovements','numPendingPartitionMovements','numInProgressPartitionMovements')):
            idle.append(stamp)
        elif state:
            return dict(verified=False,reason='EXECUTOR_NOT_EXPLICITLY_IDLE')
    if len(idle)<2 or idle[0]>left+maximum_gap or idle[-1]<right-maximum_gap \
            or any(b-a>maximum_gap for a,b in zip(idle,idle[1:])):
        return dict(verified=False,reason='IDLE_EXECUTOR_COVERAGE_UNAVAILABLE')
    return dict(verified=True,reason=None,observedIdleSamples=len(idle),
                collectorSpanSeconds=right-left,maximumObservationGapSeconds=maximum_gap)


def _runtime_resource_admission(snapshot):
    helper=Path(__file__).resolve().parents[1]/'infrastructure/tests/coordinated-pilot.py'
    spec=importlib.util.spec_from_file_location('campaign_resource_replay',helper)
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    return module.resource_admission(snapshot),helper


def _network_resource_audit(attempt, root, clock_id, files):
    """Replay live tc/IFB class readbacks and independent receiving measurements.

    Parsed helper fields must equal their raw JSON. Its pure admission checker
    checks HTB classes and IFB redirect topology; original booleans are not proof.
    Calibration and runtime must name the same engine boot, containers/interfaces.
    """
    def captured(relative):
        path=_owned(root,_relative(root,attempt/relative))
        if not path.is_relative_to(attempt): raise ValueError('network evidence escapes its attempt')
        files.add(path);return path
    original=_load(captured('resource-admission.json'))
    snapshot=_load(captured(original['resourceReadbackPath']))
    if snapshot.get('provenance')!='LIVE_OWNED_CONTAINER_RESOURCE_READBACK':
        raise ValueError('network runtime readback is not an owned-container observation')
    for readback in snapshot.get('brokers',{}).values():
        for network in readback.get('network',{}).values():
            if network.get('exitCode')!=0 or json.loads(network['raw'])!=network.get('qdiscs'):
                raise ValueError('network raw qdisc JSON differs from parsed fields')
    calculated,helper=_runtime_resource_admission(snapshot);files.add(helper)
    if any(original.get(key)!=value for key,value in calculated.items()) \
            or calculated.get('admitted') is not True or calculated.get('runtimeVerified') is not True:
        raise ValueError('network actual tc/HTB/IFB readback did not confirm admission')
    metadata=snapshot['metadata'];profile_path=_owned(root,'infrastructure/profiles/v2-network-only.yaml');files.add(profile_path)
    profile=_load(profile_path)
    if metadata.get('profile')!=profile or metadata.get('profileSha256')!=_sha(profile_path) \
            or calculated.get('profile')!='v2-network-only':
        raise ValueError('network installed profile differs from captured inputs')
    if not metadata.get('hostIdentity',{}).get('dockerServerId') or not metadata['hostIdentity'].get('bootId'):
        raise ValueError('network engine/boot identity is missing')
    if any(profile['network'][key]!=0 for key in ('delayMs','jitterMs','lossPercent')):
        raise ValueError('network-only gate does not qualify latency/jitter/loss distributions')
    environment=_load(captured('environment-verified.json'))
    expected={name:value['containerId'] for name,value in environment.get('brokers',{}).items()}
    if set(expected)!={f'broker-{i}' for i in range(1,7)} or expected!=calculated['environment']['brokers']:
        raise ValueError('network runtime and verified fixture container identities differ')
    for name,target in metadata['brokers'].items():
        if name not in expected or target['containerId']!=expected[name] \
                or set(snapshot['brokers'][name]['network'])!=set(target['interfaces']):
            raise ValueError('network target interfaces/containers differ from calibration scope')
    window=_load(captured(original['resourceReadbackWindowPath']))
    if window.get('observerClockId')!=clock_id or not isinstance(clock_id,str) or not clock_id \
            or not 0<=_integer(window.get('observerStartElapsedNanos'),'resource start')<_integer(window.get('observerElapsedNanos'),'resource end'):
        raise ValueError('network readback collector clock/window differs')
    calibration=captured(original['calibrationPath'])
    # Directories are containers of captured files, not file digests.
    files.discard(calibration)
    summary=_load(captured((calibration/'summary.json').relative_to(attempt).as_posix()))
    proof=_load(captured(original['admissionSnapshotPath']))
    if proof.get('profile')!='v2-network-only' or proof.get('profileSha256')!=metadata['profileSha256'] \
            or proof.get('hostIdentity')!=metadata['hostIdentity'] or proof.get('brokers')!=metadata['brokers'] \
            or proof.get('success') is not True or summary.get('success') is not True \
            or summary.get('matchedTarget') is not True or summary.get('cleanup',{}).get('success') is not True \
            or summary.get('unverifiedConstraints')!=[] or proof.get('network',{}).get('checks')!=summary.get('checks'):
        raise ValueError('network calibration belongs to another profile/boot/container/interface or failed')
    checks=summary['checks']
    expected_checks={(name,direction) for name in metadata['brokers'] for direction in ('egress','ingress')}
    if len(checks)!=len(expected_checks) or {(c['broker'],c['direction']) for c in checks}!=expected_checks:
        raise ValueError('network calibration needs both receiving directions for every target')
    for check in checks:
        broker,direction=check['broker'],check['direction']
        client=_load(captured((calibration/f'{broker}-{direction}-client.json').relative_to(attempt).as_posix()))
        server=_load(captured((calibration/f'{broker}-{direction}-server.json').relative_to(attempt).as_posix()))
        start=client.get('start',{});test=start.get('test_start',{});received=client.get('end',{}).get('sum_received',{})
        if client.get('error') or server.get('error') or test.get('protocol')!='TCP' \
                or test.get('reverse')!=int(direction=='ingress') or test.get('duration',0)<60 \
                or received.get('seconds',0)<59 or not start.get('cookie') or start['cookie']!=server.get('start',{}).get('cookie'):
            raise ValueError('network raw iperf session/direction/runtime is invalid')
        receiver=client if direction=='ingress' else server
        rates=[]
        for sample in receiver.get('intervals',[]):
            measured=sample.get('sum') or {}
            if measured.get('omitted',False): continue
            seconds=measured.get('seconds',0);count=measured.get('bytes')
            if type(seconds) not in (int,float) or not math.isfinite(seconds) or seconds<=0 \
                    or type(count) is not int or count<0:
                raise ValueError('network interval bytes/time are invalid')
            rate=count*8/seconds/1_000_000
            if not math.isclose(measured.get('bits_per_second',math.nan)/1_000_000,rate,rel_tol=0,abs_tol=1e-9):
                raise ValueError('network interval throughput differs from raw bytes/time')
            rates.append(rate)
        if not rates or any(type(value) not in (int,float) or not math.isfinite(value) or value<0 for value in rates):
            raise ValueError('network receiving interval samples are invalid')
        count=received.get('bytes')
        if type(count) is not int or count<=0:
            raise ValueError('network received byte count is missing')
        mean=count*8/received['seconds']/1_000_000
        if not math.isclose(received.get('bits_per_second',math.nan)/1_000_000,mean,rel_tol=0,abs_tol=1e-9):
            raise ValueError('network mean throughput differs from raw received bytes/time')
        target=profile['network'][direction+'Mbit'];p95=sorted(rates)[math.ceil(.95*len(rates))-1]
        if target is None or target<=0 or not math.isfinite(mean) or mean<=0 or abs(mean-target)/target>.1 \
                or check.get('passed') is not True or check.get('targetMbit')!=target \
                or check.get('intervalSource')!='receiver' or check.get('intervalSamples')!=len(rates) \
                or not math.isclose(check.get('meanMbit',math.nan),mean,rel_tol=0,abs_tol=1e-9) \
                or not math.isclose(check.get('p95Mbit',math.nan),p95,rel_tol=0,abs_tol=1e-9) \
                or not math.isclose(check.get('runtimeSeconds',math.nan),received['seconds'],rel_tol=0,abs_tol=1e-9) \
                or not math.isclose(check.get('deviationFraction',math.nan),abs(mean-target)/target,rel_tol=0,abs_tol=1e-12):
            raise ValueError('network raw receiving measurements do not confirm declared cap')
    return calculated


def _assessment(entry, case, protocol, root, files):
    """Recompute raw SLO and bind actual configs/manager C, never a PASS boolean."""
    from .coordinated_pilot import (_cleanup_audit, _observer, _resource_audit, _frames,
                                    _input_binding, _duration, copy_duration, source_quality)
    required = ('attemptDirectory','runDirectory','fixture','executorRows','cleanup')
    paths = {key:_owned(root, entry[key]) for key in required}
    attempt, run = paths['attemptDirectory'], paths['runDirectory']
    captured=_captured_raw_audit(attempt,root,files)
    files.update(paths[key] for key in ('fixture','executorRows','cleanup'))
    files.update(attempt/name for name in ('pilot-run.json','plan.json','input.json','resource-admission.json',
                                         'quota-audit-verified.json','runtime-cleanup.json'))
    files.update(path for path in attempt.rglob('*') if path.is_file() and path.suffix in {'.json','.jsonl','.csv','.txt','.yaml'})
    files.update(path for path in run.rglob('*') if path.is_file())
    binding = _load(attempt/'pilot-run.json')
    original_plan = _load(attempt/'plan.json')
    relative_pilot=protocol['baselinePilotProtocol'] if entry['scenario']=='stable' \
        else protocol['casePilotProtocols'][entry['scenario']]
    baseline_path=_owned(root,relative_pilot);files.add(baseline_path)
    captured_protocol=attempt/'protocol.yaml';files.add(captured_protocol);files.add(attempt/'protocol.sha256')
    expected_pilot=_load(baseline_path);digest=_sha(baseline_path)
    if _sha(captured_protocol)!=digest or (attempt/'protocol.sha256').read_text().split()[0]!=digest \
            or any(record.get('protocolSha256')!=digest or record.get('revision')!=expected_pilot['revision']
                   for record in (binding,original_plan)):
        raise ValueError('captured pilot protocol/revision differs from predeclared baseline input')
    experiment = _load(run/'experiment.json')
    spec = experiment['spec']
    declared_input=_load(attempt/'input.json')
    _input_binding(declared_input,spec)
    if spec.get('seed')!=protocol['pilotHypotheses']['workloadSeed']:
        raise ValueError('actual pilot workload seed differs from predeclared seed')
    if _canonical(original_plan.get('scenario'))!=_canonical(declared_input):
        raise ValueError('captured input differs from independently declared pilot plan')
    for group,values in declared_input['recovery']['control'].items():
        if group=='mode': continue
        for key,value in values.items():
            actual=spec['recovery']['control'][group].get(key)
            if value==actual:continue
            if isinstance(value,str) and isinstance(actual,str):
                try:
                    if _duration(value)==_duration(actual):continue
                except ValueError:pass
            raise ValueError(f'Runner changed declared control {group}.{key}')
    for key,value in declared_input['recovery']['execution'].items():
        if spec['recovery']['execution'].get(key)!=value:
            raise ValueError('Runner changed declared execution '+key)
    declared = original_plan.get('baseline') or {}
    if binding.get('scope')!=expected_pilot['scope'] or binding.get('environment') != 'REAL_KAFKA' \
            or binding.get('experimentId') != experiment['id'] or declared.get('scenario') != entry['scenario'] \
            or declared.get('kind') != entry['kind']:
        raise ValueError('independent original run scope/identity required')
    bound_run=_owned(root,_relative(root,attempt/binding['experimentDirectory']))
    bound_executor=_owned(root,_relative(root,attempt/binding['rawPaths']['executor']))
    if run != bound_run or paths['fixture'] != attempt/'fixture.json' \
            or paths['cleanup'] != attempt/'cleanup.json' \
            or paths['executorRows'] != bound_executor:
        raise ValueError('raw paths do not belong to declared independent attempt')
    if entry.get('observerClockId') != binding.get('observerClockId'):
        raise ValueError('foreign independent observer clock')
    if not _cleanup_audit(attempt)['passed']:
        raise ValueError('original reset/runtime cleanup not verified')
    quota = _load(attempt/'quota-audit-verified.json'); effective = quota.get('effective') or {}
    if quota.get('mode')!='none' or quota.get('liveCollected') is not True or quota.get('runtimeVerified') is not True \
            or effective.get('complete') is not True or effective.get('source')!='unlimited' \
            or any(effective.get(key) is not None or (effective.get('sources') or {}).get(key)!='unlimited'
                   for key in ('producer_byte_rate','consumer_byte_rate','request_percentage','controller_mutation_rate')):
        raise ValueError('actual unlimited client quotas were not verified')
    if case['profile']=='v2-network-only':
        resources=_network_resource_audit(attempt,root,entry['observerClockId'],files)
    else:
        resources, resource_files = _resource_audit(attempt,attempt/'resource-admission.json',case['profile'],entry['observerClockId'])
        files.update(resource_files)
    if not resources or resources.get('admitted') is not True or resources.get('runtimeVerified') is not True:
        raise ValueError('actual matching resource profile was not verified')
    expected_fault=protocol['_baseSpec']['fault']
    if spec['recovery'].get('riskOrderingEnabled') is not False or spec['measurement']['phaseAnchor'] != 'RECOVERY_STARTED' \
            or spec['resources']['profile'] != case['profile'] \
            or any(spec['fault'].get(key)!=value for key,value in expected_fault.items()):
        raise ValueError('pilot risk/profile/fault/phase differs from declared case')
    recovery=spec['recovery'];expected_recovery=protocol['_baseSpec']['recovery']
    if any(recovery.get(key)!=expected_recovery[key] for key in ('requiredCopies','requiredDomains')) \
            or any(recovery['execution'].get(key)!=value for key,value in expected_recovery['execution'].items()):
        raise ValueError('actual recovery goals/static caps/adjuster/redundancy differ from protocol')
    expected_load=dict(protocol['_baseSpec']['load'],targetPartitions=case['targetPartitions'])
    actual_slo,expected_slo=dict(spec['slo']),dict(protocol['_baseSpec']['slo'])
    for slo in (actual_slo,expected_slo):
        slo['maxViolationTime']=_duration(slo['maxViolationTime'])
    if actual_slo != expected_slo \
            or any(spec['load'].get(key)!=expected_load[key]
                   for key in ('clientId','topic','targetPartitions','messageSizeBytes')):
        raise ValueError('pilot user SLO or producer workload differs from declared case')
    analysis = analyze_run(run)
    if analysis['synthetic'] or not analysis['requests']['available'] or not analysis['requests']['rawRecordsComplete']:
        raise ValueError('complete raw physical request observations required')
    horizon = analysis['measurement']['horizonSeconds']
    observation=spec['recovery']['control']['observation'];quality=protocol['quality']
    if duration_seconds(observation['sloWindow'])!=quality['evaluationWindowSeconds'] \
            or observation['minSuccessfulSamples']!=quality['minimumSuccessfulSamples']:
        raise ValueError('actual observation window/sample threshold differs from frozen quality gate')
    source_path=_owned(root,_relative(root,attempt/binding['rawPaths']['source']));files.add(source_path)
    raw_source_rows=_rows(source_path);source_rows=_source_receipts(raw_source_rows,binding['observerClockId'])
    markers=_rows(run/'measurement-markers.jsonl')
    producer=_producer_passport(run,spec,analysis,markers,source_rows,files)
    routing=_routing_replay(attempt,root,files) if expected_pilot['scope']=='INDEPENDENT_CASE_ADMISSION_PILOT_NOT_FINAL' else None
    evaluation,requests_analysis,archive=_evaluation_replay(attempt,run,markers,analysis,horizon,root,files)
    collector=source_quality(source_rows,markers,spec,quality['sourceQuality'],requests_analysis,evaluation_bounds=evaluation)
    source=source_quality(source_rows,markers,spec,quality['sourceQuality'],requests_analysis,
                          archive_snapshots=archive,evaluation_bounds=evaluation)
    trace=source['integration']
    if horizon!=duration_seconds(spec['measurement']['horizon']) \
            or not math.isclose(source.get('sourceHorizonSeconds',-1),horizon,abs_tol=1e-8):
        raise ValueError('raw source/Runner measurement horizon differs from declared H')
    if _bounded_schedule(spec['load']['schedule'],horizon)!=_bounded_schedule(case['schedule'],horizon):
        raise ValueError('pilot workload phases differ inside H')
    coverage = trace['observed_seconds']/horizon
    structural=[reason for reason in source['reasons'] if reason!='HEALTHY_PHASE_INTERIOR_UNAVAILABLE']
    adequate = coverage >= quality['minimumCoverageRatio'] and not structural
    requests = requests_analysis['plannedInH']
    adequate &= requests['unknownAfterDrain'] == 0 and requests['notSubmitted'] == 0 and requests['planned'] > 0
    healthy = adequate and trace['violation_seconds'] == 0 and trace['latency_area_ms_s'] is not None \
        and source['cohortErrorRate'] is not None and source['cohortErrorRate']<=spec['slo']['maxErrorRate']
    source_summary={key:source[key] for key in ('status','fullHSloSatisfied','reasons','maximumUnknownGapSeconds','scheduling','phases')}
    source_summary.update(horizonScope=source.get('horizonScope'),evaluationBounds=evaluation,
                          integration=source['integration'],availableSourceHorizonSeconds=source.get('availableSourceHorizonSeconds'))
    collector_diagnostics=dict(scope='OTHER_HTTP_OBSERVER_NOT_REGULATOR_FEEDBACK',
        unavailableReceipts=[row for row in raw_source_rows if row['body'] is None],
        **{key:collector.get(key) for key in ('status','reasons','integration','maximumUnknownGapSeconds','httpUnavailableObservations')})
    frames = list(_frames(_rows(paths['executorRows'])))
    fixture = _load(paths['fixture'])
    payload = sum(topic['payloadBytes'] for topic in fixture['topics'])/MIB
    declared_case=expected_pilot['scenarios'][entry['scenario']]
    if horizon!=declared_case['horizonSeconds'] or payload!=declared_case['payloadMiB']:
        raise ValueError('actual H/payload differ from captured case pilot hypothesis')
    if entry['scenario']!='stable' and (spec['recovery']['control']['throttle']['initialBytesPerSecond']!=expected_pilot['fixedRateMiBps']*MIB
            or spec['recovery']['control']['concurrency']['initial']!=expected_pilot['fixedConcurrency']):
        raise ValueError('case pilot differs from predeclared fixed R/C')
    if entry['kind'] == 'no-recovery':
        if spec['measurement']['noRecoveryControl'] is not True \
                or any((frame.get('body') or {}).get('ExecutorState',{}).get('numTotalPartitionMovements',0)>0 for frame in frames):
            raise ValueError('no-recovery control contains recovery work')
        idle=_idle_control(frames,source_rows,markers,horizon,quality['maximumUnknownGapSeconds'],evaluation['endElapsedNanos'])
        admitted=healthy and source['admittedForActuatorPilot'] and analysis['finalState']=='COMPLETED' and idle['verified']
        return dict(scenario=entry['scenario'], kind='no-recovery', admitted=bool(admitted),
                    adequateCoverage=bool(adequate), observedSloSatisfied=bool(healthy),horizonSeconds=horizon,payloadMiB=payload,
                    sourceQuality=source_summary,originalOutcome=analysis['finalState'],executorNoRecoveryProof=idle,
                    producerPassport=producer,routingAudit=routing,capturedRawAudit=captured,
                    sourceCollectorDiagnostics=collector_diagnostics,evaluationRequestOutcomes=requests_analysis)
    control = spec['recovery']['control']; rate, concurrency = entry['rateMiBps'], entry['concurrency']
    if declared.get('rateMiBps')!=rate or declared.get('concurrency')!=concurrency:
        raise ValueError('candidate differs from captured independent plan')
    if control['mode'] != 'FIXED' or control['throttle']['initialBytesPerSecond'] != rate*MIB \
            or control['concurrency']['initial'] != concurrency or spec['measurement']['noRecoveryControl']:
        raise ValueError('candidate request differs from fixed R/C')
    independent = _owned(root,entry['independentRows'])
    if independent!=_owned(root,_relative(root,attempt/binding['rawPaths']['independent'])):
        raise ValueError('independent readbacks belong to another attempt')
    raw = _rows(independent)
    observer = _observer(); valid = []
    for row in raw:
        try:
            value = observer.validated_sample(row, entry['observerClockId'])
        except ValueError:
            continue
        if value['applied'] != dict(rateBytesPerSecond=rate*MIB, concurrency=concurrency):
            raise ValueError('actual broker/manager limits differ from candidate')
        valid.append(value)
    if not valid or len({row['executionId'] for row in valid}) != 1:
        raise ValueError('independent actual broker R and manager/admission C readback required')
    execution = valid[0]['executionId']
    recorded_executions={((row.get('controlStatus') or {}).get('executionId')) for row in _rows(run/'metrics-v2.jsonl')}
    if execution not in recorded_executions:
        raise ValueError('independent execution does not match Runner observations')
    bound=_completion_bound(source_rows,markers,evaluation['endElapsedNanos'])
    control_frames=[]
    if binding['rawPaths'].get('control'):
        control_path=_owned(root,_relative(root,attempt/binding['rawPaths']['control']))
        if not control_path.is_relative_to(attempt):raise ValueError('control evidence escapes its attempt')
        files.add(control_path);control_frames=list(_frames(_rows(control_path)))
    proof = completed_work(frames, execution, control_frames=control_frames,completion_bound_nanos=bound,
                           expected_concurrency=concurrency) \
        if bound is not None else dict(verified=False,completionObservedElapsedNanos=None,evidence='HORIZON_BOUND_UNAVAILABLE')
    timeline=analysis['measurement']['timeline']
    finished,fault=timeline.get('recoveryFinished'),timeline.get('faultConfirmed')
    if proof['verified'] and (not finished or not fault or
            finished['elapsedNanos']>fault['elapsedNanos']+horizon*1e9):
        proof=dict(verified=False,completionObservedElapsedNanos=None,evidence='RUNNER_COMPLETION_NOT_CONFIRMED_WITHIN_H')
    if payload <= 0:
        raise ValueError('positive fixture required; already-applied/no-work is not recovery')
    copy_completion_verified=proof['verified'];redundancy_verified=False
    if proof['verified']:
        affected={(topic['topic'],part['partition']) for topic in fixture['topics'] for part in topic['partitions']
                  if fixture['faultBroker'] in part['replicas']}
        repaired=set()
        for task in proof['completedTasks']:
            proposal=task.get('proposal') or {};part=proposal.get('topicPartition') or {}
            if fixture['faultBroker'] in proposal.get('oldReplicas',[]) and fixture['faultBroker'] not in proposal.get('newReplicas',[]):
                new=proposal.get('newReplicas',[])
                domains={fixture['brokerRacks'].get(str(broker)) for broker in new}
                if len(set(new))>=recovery['requiredCopies'] and None not in domains and len(domains)>=recovery['requiredDomains']:
                    repaired.add((part.get('topic'),part.get('partition')))
        redundancy_verified=bool(affected) and affected.issubset(repaired)
        if not redundancy_verified:
            proof=dict(verified=False,completionObservedElapsedNanos=None,evidence='AFFECTED_PARTITIONS_NOT_AT_REQUIRED_COPIES_AND_DOMAINS')
    timeline = analysis['measurement']['timeline']
    start, end = timeline.get('recoveryStarted'), timeline.get('recoveryFinished')
    duration = (end['elapsedNanos']-start['elapsedNanos'])/1e9 if proof['verified'] and start and end else None
    if duration is not None and duration < 0:
        raise ValueError('Runner completion clock regressed')
    span = copy_duration(frames, protocol['pilotHypotheses']['minimumFastestActiveRecoverySeconds'], 6)
    censor=_horizon_censor(frames,execution,_censor_bound(source_rows,markers,evaluation.get('targetEndElapsedNanos',evaluation['endElapsedNanos'])),quality['maximumUnknownGapSeconds'])
    events_path=run/'events.log'
    if not censor['verified'] and events_path.is_file():
        files.add(events_path)
        censor=_lifetime_censor(frames,control_frames,execution,bound,analysis,markers,_rows(events_path),evaluation,concurrency)
    return dict(scenario=entry['scenario'], kind='candidate', rateMiBps=rate, concurrency=concurrency,
        adequateCoverage=bool(adequate), observedSloSatisfied=bool(healthy),
        recoveryDurationUpperBoundSeconds=duration, workVerified=proof['verified'],
        outcome=_candidate_outcome(analysis,adequate,censor),censorProof=censor,
        violationSeconds=trace['violation_seconds'], latencyAreaMsSeconds=trace['latency_area_ms_s'],
        horizonSeconds=horizon, payloadMiB=payload, workProof=proof,
        activeRecoveryLowerBoundSeconds=span['observedWorkSpanLowerBoundSeconds'],
        originalOutcome=analysis['finalState'],originalReason=analysis.get('reason'),recordId=entry['id'],copyTaskCompletionVerified=copy_completion_verified,
        targetRedundancyVerified=redundancy_verified,sourceQuality=source_summary,producerPassport=producer,
        routingAudit=routing,capturedRawAudit=captured,sourceCollectorDiagnostics=collector_diagnostics,
        evaluationRequestOutcomes=requests_analysis)


def _config(protocol_path, root):
    protocol = _load(protocol_path)
    if protocol.get('schemaVersion') != 1 or protocol.get('scope') != 'COMPARATIVE_RECOVERY_PROTOCOL' \
            or not isinstance(protocol.get('revision'), str) or not protocol['revision']:
        raise ValueError('named V2 comparison protocol required')
    if _integer(protocol.get('repetitions'), 'repetitions', 1) < 5:
        raise ValueError('at least five planned attempts required; debugging is not a final campaign')
    methods_path, scenarios_path = (_owned(root, protocol[key]) for key in ('methodsFile','scenariosFile'))
    methods, scenarios = _load(methods_path), _load(scenarios_path)
    if tuple(row['id'] for row in methods['methods']) != METHODS or tuple(row['id'] for row in scenarios['scenarios']) != SCENARIOS:
        raise ValueError('the predeclared six methods and four cases must be retained')
    if methods.get('settingsRevision')!=protocol['revision'] or scenarios.get('settingsRevision')!=protocol['revision']:
        raise ValueError('method/scenario settings revision differs from protocol')
    roles=[('FIXED','low','selected',False),('FIXED','selected','selected',False),('STOCK','selected','stock',True),
           ('LEGACY_AIMD','low','legacy',False),('COORDINATED_RATE_ONLY','low','selected',False),('COORDINATED','low','adaptive',False)]
    if any(type(m.get('stockAdjuster')) is not bool for m in methods['methods']) \
            or [(m.get('mode'),m.get('rate'),m.get('concurrency'),m.get('stockAdjuster')) for m in methods['methods']]!=roles:
        raise ValueError('fixed/adaptive/stock/legacy method semantics changed')
    selection=protocol['baselineSelection']
    if selection['ratesMiBps']!=[1,2,4] or selection['concurrencies']!=[1,2,4,6] \
            or any(name not in SCENARIOS for name in _names(selection['pilotSelectionScenarios'],'pilot selection scenarios')):
        raise ValueError('predeclared independent candidate grid required')
    quality=protocol['quality'];source_quality=quality['sourceQuality']
    if quality.get('retrospectiveSloSource')!='COMPLETE_OWNED_HASH_VERIFIED_PUBLISHED_SOURCE_ARCHIVE' \
            or quality.get('evaluationBounds')!='ORIGINAL_SOURCE_HSTART_PLUS_DECLARED_H_CLIPPED_TO_ORIGINAL_HEND' \
            or quality.get('clippedTail')!='UNKNOWN_WITH_UNCHANGED_COVERAGE_AND_MAXIMUM_GAP_THRESHOLDS' \
            or quality.get('collectorDiagnostics')!='OTHER_HTTP_OBSERVER_NOT_REGULATOR_FEEDBACK' \
            or quality['evaluationWindowSeconds']!=15 or quality['minimumSuccessfulSamples']!=100 \
            or source_quality['coverageMinRatio']!=quality['minimumCoverageRatio'] \
            or source_quality['maxUnknownGapSeconds']!=quality['maximumUnknownGapSeconds']:
        raise ValueError('explicit common SLO and source-quality gates required')
    proof=protocol['workProof']
    if proof.get('censorDeadlineClock')!='RUNNER_FAULT_CONFIRMED_MONOTONIC_H' \
            or proof.get('censor')!='OWNED_FRESH_POST_H_PENDING_OR_CLOSED_CC_TASK_LIFETIME_AFTER_H_CLEANUP' \
            or proof.get('completion')!=COMPLETION_POLICY \
            or proof.get('completionBoundary')!='TWO_SOURCE_ADVANCES_IN_H_WITH_SEQUENTIAL_COLLECTOR_QUERY_BRACKETS' \
            or any(proof.get(key) is not value for key,value in {'positiveFixtureRequired':True,'activePollRequired':False,
            'nonzeroMovementBytesRequired':False,'httpCompletedAloneSufficient':False,'beforeCleanupRequired':True}.items()):
        raise ValueError('work-proof policy differs from implemented independent evidence rules')
    _integer(methods['hardGlobalMax'],'hard global cap',1);_integer(methods['perBrokerMax'],'per-broker cap',1)
    if methods['riskOrderingEnabled'] is not False or methods['hardGlobalMax'] != methods['perBrokerMax'] \
            or methods['hardGlobalMax'] < max(protocol['baselineSelection']['concurrencies']):
        raise ValueError('shared static caps and riskOFF required')
    for pattern in protocol['sourcePatterns']:
        _owned(root, pattern)
    for case in scenarios['scenarios']:
        if not _owned(root,case['profileFile']).is_file():
            raise ValueError('required resource profile is missing')
        targets=case.get('targetPartitions')
        if not isinstance(targets,list) or not targets or len(set(targets))!=len(targets) \
                or any(type(value) is not int or not 0<=value<12 for value in targets):
            raise ValueError('explicit distinct per-case producer target partitions required')
    if protocol['failureRules'] != dict(plannedAttemptsPerPair=protocol['repetitions'],timeout='RIGHT_CENSORED_NOT_COMPLETED_AT_H',
            technicalFailure='KEEP_ORIGINAL_OUTCOME',maximumAdditionalTechnicalRetries=1,
            retryInput='IDENTICAL_CANONICAL_INPUT_NEW_ATTEMPT_ID',replaceTimeoutWithRetry=False,dropFailedAttempts=False):
        raise ValueError('all planned failures/timeouts and bounded technical retries must be retained')
    pilot_path=_owned(root,protocol['baselinePilotProtocol']);pilot=_load(pilot_path)
    template=_owned(root,pilot['template']);_load(template)
    pilot_cases=selection['pilotSelectionScenarios'];hypothesis=protocol['pilotHypotheses']
    if pilot.get('schemaVersion')!=1 or pilot.get('scope')!='INDEPENDENT_BASELINE_PILOT_NOT_FINAL' \
            or pilot.get('selectionScenarios')!=pilot_cases or pilot.get('rateCandidatesMiBps')!=selection['ratesMiBps'] \
            or pilot.get('concurrencyCandidates')!=selection['concurrencies'] \
            or pilot.get('seed')!=hypothesis['workloadSeed'] \
            or pilot.get('minimumFastCopySecondsHypothesis')!=hypothesis['minimumFastestActiveRecoverySeconds'] \
            or pilot.get('executionGoals')!=scenarios['baseSpec']['recovery']['execution']['goal'] \
            or any(pilot['scenarios'][name]['horizonSeconds']!=hypothesis['horizonSeconds']
                   or pilot['scenarios'][name]['payloadMiB']!=hypothesis['payloadMiB'] for name in pilot_cases):
        raise ValueError('independent pilot protocol differs from selector/hypotheses/goals')
    case_paths=protocol.get('casePilotProtocols')
    if not isinstance(case_paths,dict) or set(case_paths)!=set(SCENARIOS)-{'stable'}:
        raise ValueError('explicit nonstable case pilot protocol mapping required')
    files={protocol_path,methods_path,scenarios_path,pilot_path,template}
    for name,relative in case_paths.items():
        path=_owned(root,relative);case_pilot=_load(path);case=next(row for row in scenarios['scenarios'] if row['id']==name)
        files.update((path,_owned(root,case_pilot['template'])))
        _load(_owned(root,case_pilot['template']))
        declared=case_pilot['scenarios'].get(name) or {}
        if case_pilot.get('schemaVersion')!=1 or case_pilot.get('scope')!='INDEPENDENT_CASE_ADMISSION_PILOT_NOT_FINAL' \
                or set(case_pilot['scenarios'])!=set(SCENARIOS)-{'stable'} \
                or case_pilot.get('seed')!=hypothesis['workloadSeed'] \
                or case_pilot.get('fixedRateMiBps')!=max(selection['ratesMiBps']) \
                or case_pilot.get('fixedConcurrency')!=max(selection['concurrencies']) \
                or case_pilot.get('minimumFastCopySecondsHypothesis')!=hypothesis['minimumFastestActiveRecoverySeconds'] \
                or case_pilot.get('executionGoals')!=scenarios['baseSpec']['recovery']['execution']['goal'] \
                or declared.get('horizonSeconds')!=hypothesis['horizonSeconds'] \
                or declared.get('payloadMiB')!=hypothesis['payloadMiB'] \
                or declared.get('resourceProfile')!=case['profile'] or declared.get('loadMode')!=case['loadMode'] \
                or declared.get('targetPartitions')!=case['targetPartitions'] \
                or declared.get('messageSizeBytes')!=scenarios['baseSpec']['load']['messageSizeBytes'] \
                or declared.get('faultAtSeconds')!=duration_seconds(scenarios['baseSpec']['fault']['at']):
            raise ValueError('independent case pilot differs from predeclared case/hypotheses/goals')
        schedule=[dict(duration=f"PT{_integer(p['durationSeconds'],'case phase duration',1)}S",requestsPerSecond=p['requestsPerSecond'])
                  for p in declared['schedule']]
        if _bounded_schedule(schedule,hypothesis['horizonSeconds'])!=_bounded_schedule(case['schedule'],hypothesis['horizonSeconds']):
            raise ValueError('independent case pilot workload differs inside H')
    return protocol, methods, scenarios, files


def _inventory(root, patterns, extra):
    paths = set(extra)
    for pattern in patterns:
        _owned(root, pattern)
        paths.update(path.absolute() for path in root.glob(pattern) if path.is_file())
    inventory={}
    for path in sorted(paths):
        relative=path.absolute().relative_to(root).as_posix()
        bound=_owned(root,relative)
        inventory[relative]=_sha(bound) if bound.is_file() else None
    return inventory


def _preparation_failure(row,records,reports,root,files):
    """Retain the one allowed before-POST collector failure, never a method run."""
    if not isinstance(row,dict) or set(row)!={'attemptDirectory','retryRecordId'}:
        raise ValueError('preparation failure requires exact attempt/retry link')
    attempt=_owned(root,row['attemptDirectory'])
    files.update(path for path in attempt.rglob('*') if path.is_file())
    _captured_raw_audit(attempt,root,files)
    matches=[record for record in records if record.get('id')==row['retryRecordId']]
    eligible=[report for report in reports if report.get('recordId')==row['retryRecordId']]
    if len(matches)!=1 or len(eligible)!=1 or matches[0].get('kind')!='candidate':
        raise ValueError('preparation failure must link one eligible candidate retry')
    record,report=matches[0],eligible[0];retry=_owned(root,record['attemptDirectory'])
    if retry==attempt or any(report.get(key)!=record[key] for key in ('scenario','kind','rateMiBps','concurrency')) \
            or report.get('adequateCoverage') is not True \
            or not (report.get('outcome')=='COMPLETED' and report.get('workVerified') is True
                    or report.get('outcome')=='TIMEOUT' and (report.get('censorProof') or {}).get('verified') is True):
        raise ValueError('retry must preserve its qualified original method outcome')
    names=('pilot-run.json','plan.json','input.json')
    original,replacement=[{name:_load(directory/name) for name in names} for directory in (attempt,retry)]
    files.update(directory/name for directory in (attempt,retry) for name in (*names,'protocol.yaml','protocol.sha256'))
    binding=original['pilot-run.json'];driver=_load(attempt/'driver-result.json')
    runtime=_load(attempt/'runtime-cleanup.json');process=_load(attempt/'source-collector-process-cleanup.json')
    if driver.get('reason')!='SOURCE_COLLECTOR_START_FAILED' or driver.get('status')!='FAILED' \
            or driver.get('collected') is not False or any(driver.get(key,'MISSING') is not None for key in ('runnerOutcome','runnerState','runnerReason')) \
            or binding.get('experimentId','MISSING') is not None or binding.get('experimentDirectory','MISSING') is not None \
            or (binding.get('rawPaths') or {}).get('runner','MISSING') is not None \
            or (attempt/'accepted.json').exists() or any((attempt/'runtime/experiments').glob('*/experiment.json')):
        raise ValueError('preparation failure was submitted or is not the allowed collector startup failure')
    if runtime.get('success') is not True or runtime.get('stoppedRuntime') is not True or runtime.get('remainingResources')!=[] \
            or process.get('processGroupGone') is not True or type(process.get('pid')) is not int or process['pid']<1:
        raise ValueError('preparation failure runtime/source process cleanup is unconfirmed')
    expected={key:record[key] for key in ('scenario','kind','rateMiBps','concurrency')}
    case=f"{record['scenario']}-r{record['rateMiBps']}-c{record['concurrency']}"
    digest=_sha(attempt/'protocol.yaml')
    if digest!=_sha(retry/'protocol.yaml') or _canonical(original['input.json'])!=_canonical(replacement['input.json']):
        raise ValueError('preparation retry must preserve identical canonical input and protocol')
    for data,directory in ((original,attempt),(replacement,retry)):
        plan=data['plan.json'];owner=data['pilot-run.json']
        if plan.get('baseline')!=expected or plan.get('case')!=case or owner.get('case')!=case \
                or owner.get('environment')!='REAL_KAFKA' or _canonical(plan.get('scenario'))!=_canonical(data['input.json']) \
                or any(owner.get(key)!=binding.get(key) or plan.get(key)!=binding.get(key) for key in ('scope','revision','protocolSha256')) \
                or owner.get('protocolSha256')!=digest or (directory/'protocol.sha256').read_text().split()[0]!=digest:
            raise ValueError('preparation/retry original case/R/C/protocol/input bindings differ')
    control=original['input.json']['recovery']['control']
    if control['mode']!='FIXED' or control['throttle']['initialBytesPerSecond']!=record['rateMiBps']*MIB \
            or control['concurrency']['initial']!=record['concurrency']:
        raise ValueError('preparation original fixed request differs from linked candidate')
    return dict(row,verified=True,neverSubmitted=True,runtimeCleanupVerified=True,sourceProcessGroupGone=True,
                originalDriverResult=driver,scope='PREPARATION_FAILURE_NOT_A_METHOD_OUTCOME')


def freeze_protocol(protocol, pilot_evidence, *, root=None):
    root = Path(root or ROOT).resolve()
    relative_protocol, relative_pilot = _relative(root,protocol), _relative(root,pilot_evidence)
    protocol_path,pilot = _owned(root,relative_protocol),_owned(root,relative_pilot)
    definition, methods, scenarios, files = _config(protocol_path, root)
    cases = {case['id']:case for case in scenarios['scenarios']}
    files.update(_owned(root,case['profileFile']) for case in cases.values())
    index_path = pilot/'baseline-pilot-index.json'
    index = _load(index_path) if index_path.is_file() else None
    reports, errors, preparation = [], [], []
    if index is None:
        errors.append('INDEPENDENT_BASELINE_PILOT_INDEX_MISSING')
    else:
        files.add(index_path)
        if index.get('schemaVersion') != 1 or index.get('scope') != SCOPE or index.get('revision') != definition['revision']:
            raise ValueError('independent baseline pilot scope/revision required; actuator pilots cannot select baseline')
        internal = dict(definition, _baseSpec=scenarios['baseSpec'])
        for entry in index.get('records', []):
            if entry.get('scenario') not in cases or entry.get('kind') not in ('candidate','no-recovery'):
                raise ValueError('unknown pilot kind/scenario')
            try:
                reports.append(_assessment(entry,cases[entry['scenario']],internal,root,files))
            except (ValueError, KeyError, TypeError, OSError) as error:
                errors.append(f"PILOT_RECORD_UNQUALIFIED:{entry.get('id','unknown')}:{error}")
        seen_preparation=set();seen_retries=set()
        preparation_rows=index.get('preparationFailures',[])
        if not isinstance(preparation_rows,list) or any(not isinstance(row,dict) for row in preparation_rows):
            raise ValueError('preparationFailures must be a list of original attempt/retry link objects')
        for row in preparation_rows:
            try:
                audit=_preparation_failure(row,index.get('records',[]),reports,root,files)
                if row['attemptDirectory'] in seen_preparation or row['retryRecordId'] in seen_retries:
                    raise ValueError('duplicate preparation failure/retry link')
                seen_preparation.add(row['attemptDirectory']);seen_retries.add(row['retryRecordId']);preparation.append(audit)
            except (ValueError,KeyError,TypeError,OSError) as error:
                preparation.append(dict(row,verified=False,error=str(error)));errors.append('PREPARATION_FAILURE_UNQUALIFIED:'+str(error))
    selection_rule = definition['baselineSelection']
    try:
        selected = select_baselines([row for row in reports if row['kind']=='candidate' and row['scenario'] in selection_rule['pilotSelectionScenarios']],
            selection_rule['pilotSelectionScenarios'], selection_rule['ratesMiBps'], selection_rule['concurrencies'])
    except ValueError as error:
        errors.append(str(error))
        selected = dict(status='BLOCKED',fixedPilot=None,rateOnlyConcurrency=None,selectionRule=None,paretoCandidates=[])
    admission = {}
    for name, case in cases.items():
        blockers = []
        controls = [row for row in reports if row['scenario']==name and row['kind']=='no-recovery']
        if len(controls)!=1 or not controls[0]['admitted']:
            blockers.append('MATCHING_NO_RECOVERY_CONTROL_UNQUALIFIED')
        settings = (index or {}).get('scenarioSettings',{}).get(name)
        if not isinstance(settings,dict) or not isinstance(settings.get('derivedFrom'),list) or not settings['derivedFrom']:
            blockers.append('FINAL_HORIZON_AND_PAYLOAD_NOT_PILOT_DERIVED')
            settings = None
        else:
            _integer(settings.get('horizonSeconds'),'final horizon',1);_integer(settings.get('payloadMiB'),'final payload',1)
            derived=[row for row in reports if row.get('recordId') in settings['derivedFrom']]
            if len(derived)!=len(settings['derivedFrom']) or not all(row['workVerified'] and row['scenario']==name
                    and row['payloadMiB']==settings['payloadMiB'] and row['horizonSeconds']==settings['horizonSeconds']
                    for row in derived):
                blockers.append('FINAL_SETTINGS_EVIDENCE_MISMATCH')
            if not any(row.get('rateMiBps')==max(selection_rule['ratesMiBps']) and row.get('concurrency')==max(selection_rule['concurrencies'])
                       and (row.get('activeRecoveryLowerBoundSeconds') or 0)>=definition['pilotHypotheses']['minimumFastestActiveRecoverySeconds']
                       for row in derived):
                blockers.append('MINIMUM_FAST_RECOVERY_DURATION_UNQUALIFIED')
            if controls and (controls[0]['horizonSeconds']!=settings['horizonSeconds'] or controls[0]['payloadMiB']!=settings['payloadMiB']):
                blockers.append('CONTROL_HORIZON_OR_PAYLOAD_MISMATCH')
        if selected['status']!='SELECTED':
            blockers.append('STRONG_INDEPENDENT_BASELINE_NOT_SELECTED')
        admission[name]=dict(status='ADMITTED' if not blockers else 'BLOCKED',reasons=blockers,settings=settings)
    status='ADMITTED' if all(case['status']=='ADMITTED' for case in admission.values()) and not errors else 'BLOCKED'
    order=blocked_order(SCENARIOS,METHODS,definition['repetitions'],definition['randomSeed'])
    manifest=dict(schemaVersion=1,revision=definition['revision'],scope='FROZEN_COMPARISON_INPUTS',status=status,
        protocolPath=relative_protocol,pilotEvidencePath=relative_pilot,
        canonicalInputs=dict(protocol=definition,methods=methods,scenarios=scenarios),
        baselineSelection=selected,scenarioAdmission=admission,pilotAssessments=reports,preparationFailures=preparation,blockedReasons=sorted(set(errors)),
        order=order,plannedAttempts=len(order),
        sourceInventory=_inventory(root,definition['sourcePatterns'],files),
        expectedAbsentFiles=[] if index else [_relative(root,index_path)],
        interpretation='Integrity-valid BLOCKED snapshots are planning only; not final execution admission. SLO feasibility is on observed coverage, not a proof over unknown intervals.')
    manifest['manifestSha256']=hashlib.sha256(_canonical(manifest)).hexdigest()
    return manifest


def verify_manifest(manifest, *, root=None):
    root=Path(root or ROOT).resolve()
    if not isinstance(manifest,dict) or manifest.get('schemaVersion')!=1:
        raise ValueError('versioned frozen manifest required')
    body={key:value for key,value in manifest.items() if key!='manifestSha256'}
    if hashlib.sha256(_canonical(body)).hexdigest()!=manifest.get('manifestSha256'):
        raise ValueError('manifest content hash changed')
    for relative,digest in manifest['sourceInventory'].items():
        path=_owned(root,relative)
        if digest is None:
            if path.exists(): raise ValueError(f'previously missing input appeared: {relative}')
            continue
        if not path.is_file() or _sha(path)!=digest:
            raise ValueError(f'frozen input changed or disappeared: {relative}')
    for relative in manifest['expectedAbsentFiles']:
        if _owned(root,relative).exists():
            raise ValueError(f'new evidence requires a new revision: {relative}')
    patterns=manifest['canonicalInputs']['protocol']['sourcePatterns']
    current=_inventory(root,patterns,[])
    previous={key:value for key,value in manifest['sourceInventory'].items() if any(Path(key).match(pattern) for pattern in patterns)}
    # glob is also recomputed to detect additions; Path.match treats ** differently
    # on Python versions, so retain only actual glob-discovered source paths.
    if any(key not in manifest['sourceInventory'] for key in current) or any(current.get(key)!=value for key,value in previous.items()):
        raise ValueError('frozen source inventory changed')
    return dict(integrityValid=True,status=manifest['status'],executionAllowed=manifest['status']=='ADMITTED',
                plannedAttempts=manifest['plannedAttempts'],manifestSha256=manifest['manifestSha256'])


def render_input(manifest, order):
    _integer(order,'order',1)
    if manifest.get('status')!='ADMITTED':
        raise ValueError('BLOCKED global manifest: physical qualification is incomplete')
    rows=[row for row in manifest['order'] if row['order']==order]
    if len(rows)!=1:
        raise ValueError('order is outside frozen plan')
    row=rows[0];admission=manifest['scenarioAdmission'][row['scenario']]
    if manifest['baselineSelection']['status']!='SELECTED' or admission['status']!='ADMITTED':
        raise ValueError('BLOCKED scenario or baseline: physical qualification is incomplete')
    inputs=manifest['canonicalInputs'];methods=inputs['methods'];case=next(c for c in inputs['scenarios']['scenarios'] if c['id']==row['scenario'])
    method=next(m for m in methods['methods'] if m['id']==row['method'])
    spec=copy.deepcopy(inputs['scenarios']['baseSpec']);control=copy.deepcopy(methods['sharedControl'])
    selected=manifest['baselineSelection']['fixedPilot'];c=manifest['baselineSelection']['rateOnlyConcurrency']
    control['mode']=method['mode']
    control['throttle']['initialBytesPerSecond']=(selected['rateMiBps'] if method['rate']=='selected' else methods['rateBoundsMiBps']['min'])*MIB
    control['concurrency']['initial']=methods['hardGlobalMax'] if method['concurrency'] in ('stock','legacy') else c
    control['concurrency']['min']=c if method['mode'] in ('FIXED','COORDINATED_RATE_ONLY') else 1
    control['concurrency']['max']=c if method['mode'] in ('FIXED','COORDINATED_RATE_ONLY') else methods['hardGlobalMax']
    if method['mode']=='LEGACY_AIMD':
        for group,values in methods['legacyOverrides'].items(): control[group].update(values)
    spec['name']=f"{manifest['revision']}-{row['scenario']}-{row['method']}-r{row['repetition']}"
    spec['seed']=row['seed'];spec['load']['mode']=case['loadMode'];spec['load']['schedule']=copy.deepcopy(case['schedule'])
    spec['load']['targetPartitions']=case['targetPartitions'].copy()
    spec['resources']['profile']=case['profile'];spec['measurement']['horizon']=f"PT{admission['settings']['horizonSeconds']}S"
    spec['recovery']['riskOrderingEnabled']=False;spec['recovery']['control']=control
    spec['recovery']['execution'].update(concurrentMovements=methods['perBrokerMax'],maxClusterMovements=methods['hardGlobalMax'],
                                        stockConcurrencyAdjusterEnabled=method['stockAdjuster'])
    return spec


def _write_new(path,value,*,csv_rows=False):
    path.parent.mkdir(parents=True,exist_ok=True)
    with path.open('x',encoding='utf-8',newline='') as stream:
        if csv_rows:
            writer=csv.DictWriter(stream,fieldnames=('order','scenario','repetition','method','seed','block'))
            writer.writeheader();writer.writerows(value)
        else: stream.write(json.dumps(value,ensure_ascii=False,sort_keys=True,indent=2,allow_nan=False)+'\n')
    path.chmod(stat.S_IREAD | stat.S_IRGRP | stat.S_IROTH)


def main(argv=None):
    parser=argparse.ArgumentParser(description=__doc__);commands=parser.add_subparsers(dest='command',required=True)
    freeze=commands.add_parser('freeze');freeze.add_argument('--protocol',required=True);freeze.add_argument('--pilot-evidence',required=True);freeze.add_argument('--output',required=True)
    for command in ('plan','render','verify'):
        sub=commands.add_parser(command);sub.add_argument('--manifest',required=True)
        if command!='verify': sub.add_argument('--output',required=True)
        if command=='render': sub.add_argument('--order',type=int,required=True)
    arguments=parser.parse_args(argv)
    try:
        if arguments.command=='freeze':
            manifest=freeze_protocol(arguments.protocol,arguments.pilot_evidence)
            _write_new(Path(arguments.output),manifest)
        else:
            manifest=_load(arguments.manifest);verify_manifest(manifest)
            if arguments.command=='plan': _write_new(Path(arguments.output),manifest['order'],csv_rows=True)
            elif arguments.command=='render': _write_new(Path(arguments.output),render_input(manifest,arguments.order))
        print(json.dumps(verify_manifest(manifest),ensure_ascii=False));return 0
    except (ValueError,KeyError,TypeError,OSError) as error:
        print(json.dumps(dict(error=str(error)),ensure_ascii=False));return 2


if __name__=='__main__':
    raise SystemExit(main())
