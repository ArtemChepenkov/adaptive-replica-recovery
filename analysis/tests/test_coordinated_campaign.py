"""Frozen V2 inputs must remain separate from unqualified calibration attempts."""
import json
import copy
from pathlib import Path
import stat

import pytest
import yaml

from analysis.coordinated_campaign import (blocked_order, freeze_protocol, verify_manifest,
    render_input, select_baselines, completed_work, main)

METHODS = ['fixed-low', 'fixed-pilot', 'stock', 'legacy', 'rate-only', 'coordinated']
SCENARIOS = ['stable', 'load-step', 'network', 'disk']
ROOT = Path(__file__).resolve().parents[2]


def test_json_reports_accept_tabs_bom_and_json_numeric_types(tmp_path):
    from analysis.coordinated_campaign import _load
    path=tmp_path/'iperf.json'
    expected={'start':{'enabled':True},'rate':1e-9,'optional':None}
    path.write_text(json.dumps(expected,indent='\t'),encoding='utf-8-sig')
    assert _load(path)==expected
    assert isinstance(_load(path)['rate'],float)


@pytest.mark.parametrize('content',['rate: 20','[1,2]','{"rate": NaN}'])
def test_json_report_rejects_non_json_non_object_or_nonfinite_values(tmp_path,content):
    from analysis.coordinated_campaign import _load
    path=tmp_path/'report.json';path.write_text(content,encoding='utf-8')
    with pytest.raises(ValueError):_load(path)


def test_yaml_protocol_configuration_is_still_supported(tmp_path):
    from analysis.coordinated_campaign import _load
    path=tmp_path/'protocol.yaml';path.write_text('name: pilot\nrates: [1, 2, 4]\n',encoding='utf-8')
    assert _load(path)=={'name':'pilot','rates':[1,2,4]}


def test_each_block_contains_all_six_methods_once():
    rows = blocked_order(SCENARIOS, METHODS, 5, 20261128)
    assert len(rows) == 120
    assert [r['order'] for r in rows] == list(range(1, 121))
    for scenario in SCENARIOS:
        for repeat in range(1, 6):
            block = [r for r in rows if r['scenario'] == scenario and r['repetition'] == repeat]
            assert sorted(r['method'] for r in block) == sorted(METHODS)
            assert len({r['seed'] for r in block}) == 1
    assert rows == blocked_order(SCENARIOS, METHODS, 5, 20261128)
    assert rows != blocked_order(SCENARIOS, METHODS, 5, 20261129)


@pytest.mark.parametrize('scenarios,methods,repeats,seed', [
    ([], METHODS, 5, 1), (['x','x'], METHODS, 5, 1), (['x'], ['a','a'], 5, 1),
    (['x'], METHODS, True, 1), (['x'], METHODS, 0, 1), (['x'], METHODS, 5, True),
])
def test_bad_order_inputs_fail(scenarios, methods, repeats, seed):
    with pytest.raises(ValueError):
        blocked_order(scenarios, methods, repeats, seed)


def candidates():
    return [dict(scenario='stable', rateMiBps=r, concurrency=c, adequateCoverage=True,
        observedSloSatisfied=True, recoveryDurationUpperBoundSeconds=20 if (r,c)==(2,4) else 100,
        violationSeconds=0, latencyAreaMsSeconds=0, workVerified=True, outcome='COMPLETED')
        for r in [1,2,4] for c in [1,2,4,6]]


def test_baseline_selection_does_not_keep_default_c2():
    result = select_baselines(candidates(), ['stable'], [1,2,4], [1,2,4,6])
    assert result['status'] == 'SELECTED'
    assert result['fixedPilot'] == {'rateMiBps':2, 'concurrency':4}
    assert result['rateOnlyConcurrency'] == 4
    assert result['selectionRule'] == 'OBSERVED_SLO_THEN_COMPLETION_UPPER_BOUND'


def test_selection_requires_predeclared_complete_grid():
    with pytest.raises(ValueError, match='complete'):
        select_baselines(candidates()[:-1], ['stable'], [1,2,4], [1,2,4,6])
    with pytest.raises(ValueError, match='duplicate'):
        select_baselines(candidates()+candidates()[:1], ['stable'], [1,2,4], [1,2,4,6])


def test_timeout_or_unknown_work_is_not_fast_completion():
    rows = candidates()
    rows[6].update(outcome='TIMEOUT', recoveryDurationUpperBoundSeconds=None)
    assert select_baselines(rows, ['stable'], [1,2,4], [1,2,4,6])['fixedPilot'] != {'rateMiBps':2,'concurrency':4}
    for row in rows:
        row.update(workVerified=False)
    assert select_baselines(rows, ['stable'], [1,2,4], [1,2,4,6])['status']=='BLOCKED'


def test_no_slo_feasible_candidate_has_explicit_pareto_label():
    rows = candidates()
    for row in rows:
        row.update(observedSloSatisfied=False, violationSeconds=10)
    result=select_baselines(rows, ['stable'], [1,2,4], [1,2,4,6])
    assert result['selectionRule']=='PARETO_COMPROMISE_NOT_SLO_FEASIBLE'
    assert result['paretoCandidates']


def test_terminal_inventory_proves_fast_work_without_active_poll():
    state={'triggeredUserTaskId':'own','numTotalPartitionMovements':2,
        'completedPartitionMovement':[{'executionId':i,'type':'INTER_BROKER_REPLICA_ACTION','state':'COMPLETED'} for i in [1,2]],
        **{k:[] for k in ('pendingPartitionMovement','inProgressPartitionMovement','abortingPartitionMovement',
                           'abortedPartitionMovement','deadPartitionMovement')}}
    frames=[{'observerElapsedNanos':10,'body':{'ExecutorState':state}}]
    assert completed_work(frames,'own')['verified']
    state['completedPartitionMovement'][1]['state']='ABORTED'
    assert not completed_work(frames,'own')['verified']


def owned_ledger_fixture():
    # Exact Executor/ledger JSON shape emitted by the real stable-r4-c6-r3-01.
    tasks=[{'executionId':i,'type':'INTER_BROKER_REPLICA_ACTION','state':'IN_PROGRESS',
        'proposal':{'topicPartition':{'topic':'final-recovery','partition':i},
                    'oldReplicas':[1,2,6],'newReplicas':[1,2,3],'oldLeader':1}} for i in range(12)]
    state={'state':'INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS','triggeredUserTaskId':'own',
        'numTotalPartitionMovements':12,'inProgressPartitionMovement':tasks[:6],
        'pendingPartitionMovement':tasks[6:],'completedPartitionMovement':[],
        'abortingPartitionMovement':[],'abortedPartitionMovement':[],'deadPartitionMovement':[]}
    frames=[{'observerElapsedNanos':10,'body':{'ExecutorState':state}},
            {'observerElapsedNanos':1000,'body':{'ExecutorState':{'state':'NO_TASK_IN_PROGRESS'}}}]
    events=[]
    for batch in (range(6),range(6,12)):
        for kind in ('ADMITTED','COMPLETED'):
            for position,i in enumerate(batch):
                before=position if kind=='ADMITTED' else 6-position
                events.append(dict(sequence=len(events),elapsedNanos=len(events),kind=kind,taskId=i,
                    topic='final-recovery',partition=i,sourceBroker=1,targetBrokers=[3],
                    activeBefore=before,activeAfter=before+(1 if kind=='ADMITTED' else -1),
                    actualManagerC=6,confirmedAdmissionC=6,effectiveAdmissionC=6))
    ledger=dict(schemaVersion=1,executionId='own',clockId='own:coordinated',monotonicOriginNanos=500,
        firstRetainedSequence=0,nextSequence=24,droppedEvents=0,truncated=False,finalized=True,
        currentManagerC=None,currentConfirmedAdmissionC=None,stopMark=None,events=events)
    controls=[{'observerElapsedNanos':900,'body':{'coordinatedTaskEvents':ledger}}]
    return frames,controls


def test_finalized_owned_ledger_bridges_missing_terminal_executor_poll():
    frames,controls=owned_ledger_fixture()
    assert not completed_work(frames,'own')['verified']
    proof=completed_work(frames,'own',control_frames=controls)
    assert proof['verified'] and proof['taskCount']==12
    assert proof['evidence']=='COMPLETE_OWNED_FINALIZED_LEDGER_AND_PROPOSAL_INVENTORY'
    assert len(proof['completedTasks'])==12
    assert all(t['state']=='COMPLETED' for t in proof['completedTasks'])
    assert not completed_work(frames,'own',control_frames=controls,completion_bound_nanos=899)['verified']
    assert not completed_work(frames,'own',control_frames=controls,expected_concurrency=4)['verified']


@pytest.mark.parametrize('state',['STARTING_EXECUTION','INITIALIZING_PROPOSAL_EXECUTION',
                                 'GENERATING_PROPOSALS_FOR_EXECUTION'])
def test_owned_empty_startup_precedes_complete_proposal_inventory(state):
    frames,controls=owned_ledger_fixture()
    frames.insert(0,{'observerElapsedNanos':1,'body':{'ExecutorState':{
        'state':state,'triggeredUserTaskId':'own','triggeredSelfHealingTaskId':'',
        'triggeredTaskReason':'preparing owned execution'}}})
    proof=completed_work(frames,'own',control_frames=controls,expected_concurrency=6)
    assert proof['verified'] and proof['taskCount']==12
    assert proof['evidence']=='COMPLETE_OWNED_FINALIZED_LEDGER_AND_PROPOSAL_INVENTORY'


@pytest.mark.parametrize('bad',['unknown-state','movement-state','explicit-null-total',
    'zero-total','nonempty-tasks','empty-tasks','after-inventory','only-startup'])
def test_startup_tolerance_cannot_hide_missing_or_contradictory_inventory(bad):
    frames,controls=owned_ledger_fixture()
    startup={'observerElapsedNanos':1,'body':{'ExecutorState':{
        'state':'GENERATING_PROPOSALS_FOR_EXECUTION','triggeredUserTaskId':'own'}}}
    state=startup['body']['ExecutorState']
    if bad=='unknown-state':state['state']='UNKNOWN'
    elif bad=='movement-state':state['state']='INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS'
    elif bad=='explicit-null-total':state['numTotalPartitionMovements']=None
    elif bad=='zero-total':state['numTotalPartitionMovements']=0
    elif bad=='nonempty-tasks':state['pendingPartitionMovement']=[{'executionId':99}]
    elif bad=='empty-tasks':state['pendingPartitionMovement']=[]
    elif bad=='after-inventory':startup['observerElapsedNanos']=20
    if bad=='only-startup':frames=[startup,frames[-1]]
    elif bad=='after-inventory':frames.insert(1,startup)
    else:frames.insert(0,startup)
    assert not completed_work(frames,'own',control_frames=controls)['verified']


def test_direct_terminal_inventory_cannot_bypass_observed_fixed_c_history():
    frames,controls=owned_ledger_fixture();state=frames[0]['body']['ExecutorState']
    state['completedPartitionMovement']=state['inProgressPartitionMovement']+state['pendingPartitionMovement']
    for task in state['completedPartitionMovement']:task['state']='COMPLETED'
    state['inProgressPartitionMovement']=[];state['pendingPartitionMovement']=[]
    assert completed_work(frames,'own',control_frames=controls,expected_concurrency=6)['verified']
    assert not completed_work(frames,'own',control_frames=controls,expected_concurrency=4)['verified']


def boundary_source(sequence,source,collector):
    return {'observerStartElapsedNanos':collector,'observerElapsedNanos':collector+1,
        'body':{'schemaVersion':2,'snapshotSequence':sequence,'sourceElapsedNanos':source,
                'loadSessionId':'session','sourceInstanceId':'source'}}


def test_cached_in_h_snapshot_receipts_after_h_do_not_admit_post_h_completion():
    from analysis.coordinated_campaign import _completion_bound
    markers=[{'sourceMarker':{'kind':kind,'sourceElapsedNanos':elapsed,'loadSessionId':'session','sourceInstanceId':'source'}}
             for kind,elapsed in [('H_START',0),('H_END',100)]]
    rows=[boundary_source(0,90,1000),boundary_source(1,95,2000),boundary_source(2,99,3000),
          boundary_source(2,99,9000)]
    # Two genuine source publications after A establish requestStart(A)<creation(C)<=H.
    # A cached copy fetched later cannot create a new source-advancement witness.
    assert _completion_bound(rows,markers)==1000
    frames,controls=owned_ledger_fixture();controls[0]['observerElapsedNanos']=8000
    frames[-1]['observerElapsedNanos']=10000
    assert not completed_work(frames,'own',control_frames=controls,
                              completion_bound_nanos=_completion_bound(rows,markers))['verified']
    late_first_receipt=[boundary_source(0,10,1000),boundary_source(1,20,2000),boundary_source(2,30,3000),
                        boundary_source(3,99,9000),boundary_source(3,99,10000)]
    assert _completion_bound(late_first_receipt,markers)==2000


@pytest.mark.parametrize('rows',[
    [boundary_source(0,99,8000),boundary_source(0,99,9000)],
    [boundary_source(0,98,8000),boundary_source(1,99,9000)],
    [boundary_source(0,98,8000),boundary_source(1,99,9000),boundary_source(2,101,10000)]])
def test_first_receipt_or_one_advance_is_not_a_causal_pre_h_bound(rows):
    from analysis.coordinated_campaign import _completion_bound
    markers=[{'sourceMarker':{'kind':kind,'sourceElapsedNanos':elapsed,'loadSessionId':'session','sourceInstanceId':'source'}}
             for kind,elapsed in [('H_START',0),('H_END',100)]]
    assert _completion_bound(rows,markers) is None


@pytest.mark.parametrize('bad',['overlap','foreign','missing-sequence','changed-time','regressed','missing-marker-identity'])
def test_causal_completion_bound_requires_valid_query_and_source_publication_order(bad):
    from analysis.coordinated_campaign import _completion_bound
    markers=[{'sourceMarker':{'kind':kind,'sourceElapsedNanos':elapsed,'loadSessionId':'session','sourceInstanceId':'source'}}
             for kind,elapsed in [('H_START',0),('H_END',100)]]
    rows=[boundary_source(0,90,1000),boundary_source(1,95,2000),boundary_source(2,99,3000)]
    if bad=='overlap':rows[1]['observerStartElapsedNanos']=1000
    elif bad=='foreign':rows[1]['body']['sourceInstanceId']='foreign'
    elif bad=='missing-sequence':rows[1]['body'].pop('snapshotSequence')
    elif bad=='changed-time':rows[1]['body']['snapshotSequence']=0
    elif bad=='regressed':rows[2]['body']['sourceElapsedNanos']=94
    else:markers[-1]['sourceMarker'].pop('sourceInstanceId')
    if bad=='missing-marker-identity':assert _completion_bound(rows,markers) is None
    else:
        with pytest.raises(ValueError):_completion_bound(rows,markers)


@pytest.mark.parametrize('mutation',['missing','duplicate','gap','foreign','truncated','unfinalized',
    'stop','dropped','next','abort','metadata','source','proposal-missing','proposal-changed',
    'after-cleanup','wrong-origin','duplicate-partition','late-proposal','contradictory-history'])
def test_finalized_ledger_requires_complete_owned_consistent_precleanup_evidence(mutation):
    frames,controls=owned_ledger_fixture();ledger=controls[0]['body']['coordinatedTaskEvents']
    if mutation=='missing':ledger['events'].pop()
    elif mutation=='duplicate':ledger['events'][-1]=copy.deepcopy(ledger['events'][-2])
    elif mutation=='gap':ledger['events'][-1]['sequence']=25
    elif mutation=='foreign':ledger['executionId']='other'
    elif mutation=='truncated':ledger['truncated']=True
    elif mutation=='unfinalized':ledger['finalized']=False
    elif mutation=='stop':ledger['stopMark']={'elapsedNanos':22}
    elif mutation=='dropped':ledger['droppedEvents']=1
    elif mutation=='next':ledger['nextSequence']=25
    elif mutation=='abort':ledger['events'][-1]['kind']='ABORTED'
    elif mutation=='metadata':ledger['events'][-1]['targetBrokers']=[4]
    elif mutation=='source':ledger['events'][-1]['sourceBroker']=2
    elif mutation=='proposal-missing':frames[0]['body']['ExecutorState']['pendingPartitionMovement'].pop()
    elif mutation=='proposal-changed':
        earlier=copy.deepcopy(frames[0]);earlier['observerElapsedNanos']=5
        earlier['body']['ExecutorState']['pendingPartitionMovement'][0]['proposal']['newReplicas']=[1,2,4]
        frames.insert(0,earlier)
    elif mutation=='after-cleanup':controls[0]['observerElapsedNanos']=1001
    elif mutation=='wrong-origin':ledger['clockId']='foreign:coordinated'
    elif mutation=='late-proposal':
        later=copy.deepcopy(frames[0]);later['observerElapsedNanos']=950
        frames[0]['body']['ExecutorState']['pendingPartitionMovement'].pop();frames.insert(1,later)
    elif mutation=='contradictory-history':
        earlier=copy.deepcopy(controls[0]);earlier['observerElapsedNanos']=800
        earlier['body']['coordinatedTaskEvents']['events'][0]['sourceBroker']=2;controls.insert(0,earlier)
    else:frames[0]['body']['ExecutorState']['pendingPartitionMovement'][0]['proposal']['topicPartition']['partition']=0
    assert not completed_work(frames,'own',control_frames=controls)['verified']


def test_real_stable_archive_finalization_proof_without_rewriting_raw():
    from analysis.coordinated_pilot import _frames
    attempt=ROOT/'results/coordinated-v2/task17-baseline-2026-12-25/stable-r4-c6-r3-01'
    if not attempt.exists():pytest.skip('local physical archive is not distributed with unit tests')
    paths=[attempt/name for name in ('executor-samples.jsonl','control-samples.jsonl')]
    original=[path.read_bytes() for path in paths]
    frames,controls=[list(_frames([json.loads(line) for line in raw.splitlines()])) for raw in original]
    assert not completed_work(frames,'ce1358a6-8b0f-4372-ad3e-c0033d02ebe0')['verified']
    proof=completed_work(frames,'ce1358a6-8b0f-4372-ad3e-c0033d02ebe0',control_frames=controls)
    assert proof['verified'] and proof['taskCount']==12
    assert proof['completionObservedElapsedNanos']==881838905559
    assert [path.read_bytes() for path in paths]==original


def test_real_network_archive_startup_does_not_poison_complete_work_proof():
    from analysis.coordinated_campaign import _completion_bound
    from analysis.coordinated_pilot import _frames
    attempt=ROOT/'results/coordinated-v2/task17-case-admission-2026-12-25/network-r4-c6-r2-01'
    if not attempt.exists():pytest.skip('local physical archive is not distributed with unit tests')
    binding=json.loads((attempt/'pilot-run.json').read_text(encoding='utf-8'))
    paths=[attempt/name for name in ('executor-samples.jsonl','control-samples.jsonl','source-samples.jsonl')]
    original=[path.read_bytes() for path in paths]
    executor,control,source=[[json.loads(line) for line in raw.splitlines()] for raw in original]
    markers=[json.loads(line) for line in
        (attempt/binding['experimentDirectory']/'measurement-markers.jsonl').read_bytes().splitlines()]
    start=next(row['sourceMarker']['sourceElapsedNanos'] for row in markers if row['sourceMarker']['kind']=='H_START')
    bound=_completion_bound(source,markers,start+600_000_000_000)
    assert any((row.get('body') or {}).get('ExecutorState',{}).get('state')==
               'GENERATING_PROPOSALS_FOR_EXECUTION' for row in executor)
    proof=completed_work(list(_frames(executor)),'44fc3e58-8138-4d11-87a9-189339f64d41',
        control_frames=list(_frames(control)),completion_bound_nanos=bound,expected_concurrency=6)
    assert proof['verified'] and proof['taskCount']==12
    assert proof['completionObservedElapsedNanos']==1215225935624 < bound
    assert all(6 in task['proposal']['oldReplicas'] and 6 not in task['proposal']['newReplicas']
               and len(set(task['proposal']['newReplicas']))==3 for task in proof['completedTasks'])
    assert [path.read_bytes() for path in paths]==original


def project(tmp_path):
    for name in ['methods.yaml','scenarios.yaml']:
        target=tmp_path/'infrastructure/scenarios/coordinated-v2'/name
        target.parent.mkdir(parents=True,exist_ok=True)
        target.write_bytes((ROOT/'infrastructure/scenarios/coordinated-v2'/name).read_bytes())
    target=tmp_path/'docs/experiments/coordinated-v2/final-protocol.yaml'
    target.parent.mkdir(parents=True,exist_ok=True)
    protocol=yaml.safe_load((ROOT/'docs/experiments/coordinated-v2/final-protocol.yaml').read_text(encoding='utf-8'))
    pilot_path=tmp_path/protocol['baselinePilotProtocol'];pilot_path.parent.mkdir(parents=True,exist_ok=True)
    pilot_path.write_bytes((ROOT/protocol['baselinePilotProtocol']).read_bytes())
    for relative in set(protocol.get('casePilotProtocols',{}).values()):
        case_path=tmp_path/relative;case_path.parent.mkdir(parents=True,exist_ok=True)
        case_path.write_bytes((ROOT/relative).read_bytes())
    pilot=yaml.safe_load(pilot_path.read_text(encoding='utf-8'))
    template=tmp_path/pilot['template'];template.parent.mkdir(parents=True,exist_ok=True)
    template.write_bytes((ROOT/pilot['template']).read_bytes())
    protocol['sourcePatterns']=['analysis/*.py']
    target.write_text(yaml.safe_dump(protocol),encoding='utf-8')
    source=tmp_path/'analysis/policy.py'; source.parent.mkdir(parents=True); source.write_text('version=1\n')
    for name in ['normal','v2-network-only','v2-disk-only']:
        profile=tmp_path/'infrastructure/profiles'/f'{name}.yaml';profile.parent.mkdir(parents=True,exist_ok=True)
        profile.write_bytes((ROOT/'infrastructure/profiles'/f'{name}.yaml').read_bytes())
    evidence=tmp_path/'results/independent-pilot'; evidence.mkdir(parents=True)
    return target,evidence,source


def test_missing_independent_pilot_creates_only_blocked_snapshot(tmp_path):
    protocol,evidence,_=project(tmp_path)
    manifest=freeze_protocol(protocol,evidence,root=tmp_path)
    assert manifest['status']=='BLOCKED'
    assert manifest['baselineSelection']['status']=='BLOCKED'
    assert manifest['baselineSelection']['fixedPilot'] is None
    assert len(manifest['order'])==120
    assert all(c['status']=='BLOCKED' for c in manifest['scenarioAdmission'].values())
    assert verify_manifest(manifest,root=tmp_path)['integrityValid']
    with pytest.raises(ValueError,match='BLOCKED'):
        render_input(manifest,1)


@pytest.mark.parametrize('mutation',['change','remove','new','method','profile','manifest','new-evidence'])
def test_frozen_inventory_detects_mutation(tmp_path,mutation):
    protocol,evidence,source=project(tmp_path)
    manifest=freeze_protocol(protocol,evidence,root=tmp_path)
    if mutation=='change': source.write_text('version=2\n')
    elif mutation=='remove': source.unlink()
    elif mutation=='new': (source.parent/'new.py').write_text('new=True\n')
    elif mutation=='method': (tmp_path/'infrastructure/scenarios/coordinated-v2/methods.yaml').write_text('changed')
    elif mutation=='profile': (tmp_path/'infrastructure/profiles/normal.yaml').write_text('changed')
    elif mutation=='manifest': manifest['order'][0]['method']='changed'
    else: (evidence/'baseline-pilot-index.json').write_text('{}')
    with pytest.raises(ValueError): verify_manifest(manifest,root=tmp_path)


def test_opaque_admitted_booleans_cannot_select_baseline(tmp_path):
    protocol,evidence,_=project(tmp_path)
    (evidence/'baseline-pilot-index.json').write_text(json.dumps({'schemaVersion':1,'scope':'INDEPENDENT_BASELINE_PILOT',
        'revision':yaml.safe_load(protocol.read_text())['revision'],
        'admitted':True,'records':[],'scenarioSettings':{},'fixedGlobalAdmissionQualified':True}))
    manifest=freeze_protocol(protocol,evidence,root=tmp_path)
    assert manifest['status']=='BLOCKED'


def test_source_escape_and_too_few_repeats_are_rejected(tmp_path):
    protocol,evidence,_=project(tmp_path)
    data=yaml.safe_load(protocol.read_text())
    data['sourcePatterns']=['../outside/*.py'];protocol.write_text(yaml.safe_dump(data))
    with pytest.raises(ValueError,match='relative'): freeze_protocol(protocol,evidence,root=tmp_path)
    data['sourcePatterns']=['analysis/*.py'];data['repetitions']=1;protocol.write_text(yaml.safe_dump(data))
    with pytest.raises(ValueError,match='five'): freeze_protocol(protocol,evidence,root=tmp_path)


def test_cli_freeze_plan_verify_and_blocked_render(tmp_path,monkeypatch,capsys):
    import analysis.coordinated_campaign as module
    protocol,evidence,_=project(tmp_path)
    monkeypatch.setattr(module,'ROOT',tmp_path)
    manifest=tmp_path/'results/frozen/manifest.json'
    assert main(['freeze','--protocol',str(protocol),'--pilot-evidence',str(evidence),'--output',str(manifest)])==0
    assert not manifest.stat().st_mode & stat.S_IWUSR
    assert main(['verify','--manifest',str(manifest)])==0
    order=manifest.with_name('order.csv')
    assert main(['plan','--manifest',str(manifest),'--output',str(order)])==0
    assert len(order.read_text().splitlines())==121
    output=manifest.with_name('input.json')
    assert main(['render','--manifest',str(manifest),'--order','1','--output',str(output)])==2
    assert not output.exists()
    assert main(['freeze','--protocol',str(protocol),'--pilot-evidence',str(evidence),'--output',str(manifest)])==2
    # Keep immutability assertion above, then release only our temp fixture files
    # so pytest can clean its own directory on Windows.
    manifest.chmod(stat.S_IREAD | stat.S_IWRITE);order.chmod(stat.S_IREAD | stat.S_IWRITE)


def admitted_for_render(tmp_path):
    # Pure rendering fixture only; never written as admitted physical evidence.
    protocol,evidence,_=project(tmp_path)
    result=freeze_protocol(protocol,evidence,root=tmp_path)
    result['baselineSelection'].update(status='SELECTED',fixedPilot={'rateMiBps':2,'concurrency':4},rateOnlyConcurrency=4)
    result['status']='ADMITTED'
    result['scenarioAdmission']['stable'].update(status='ADMITTED',settings={'horizonSeconds':360,'payloadMiB':1536})
    return result


def test_six_rendered_methods_share_hard_caps_and_correct_fixed_c(tmp_path):
    manifest=admitted_for_render(tmp_path)
    values={}
    for row in manifest['order']:
        if row['scenario']=='stable' and row['repetition']==1:
            spec=render_input(manifest,row['order']);values[row['method']]=spec
            assert spec['recovery']['execution']['maxClusterMovements']==6
            assert spec['recovery']['execution']['concurrentMovements']==6
            assert spec['recovery']['riskOrderingEnabled'] is False
            assert spec['measurement']['horizon']=='PT360S'
    assert len({spec['seed'] for spec in values.values()})==1
    for name in ('fixed-low','fixed-pilot','rate-only'):
        control=values[name]['recovery']['control']
        assert [control['concurrency'][k] for k in ('initial','min','max')]==[4,4,4]
    assert values['fixed-pilot']['recovery']['control']['throttle']['initialBytesPerSecond']==2*1048576
    assert values['fixed-low']['recovery']['control']['throttle']['initialBytesPerSecond']==1048576
    new=values['coordinated']['recovery']['control']
    assert [new['concurrency'][k] for k in ('initial','min','max')]==[4,1,6]
    stock=values['stock']['recovery']
    assert stock['execution']['stockConcurrencyAdjusterEnabled'] is True
    assert stock['control']['concurrency']['initial']==6
    legacy=values['legacy']['recovery']['control']
    assert legacy['concurrency']['initial']==6
    assert legacy['observation']['fastPeriod']=='PT10S'
    assert legacy['observation']['sloWindow']=='PT15S'
    assert legacy['reaction']['minIncreaseInterval']=='PT20S'
    assert legacy['progress']['stalledFor']=='PT100S'
    assert legacy['throttle']['additiveStepBytesPerSecond']==1048576


@pytest.mark.parametrize('change',['stock-adjuster','legacy-selected-c','revision','missing-profile'])
def test_unfair_or_missing_method_inputs_are_not_frozen(tmp_path,change):
    protocol,evidence,_=project(tmp_path)
    path=tmp_path/'infrastructure/scenarios/coordinated-v2/methods.yaml'
    methods=yaml.safe_load(path.read_text(encoding='utf-8'))
    if change=='stock-adjuster': methods['methods'][2]['stockAdjuster']=False
    elif change=='legacy-selected-c': methods['methods'][3]['concurrency']='selected'
    elif change=='revision': methods['settingsRevision']='other-revision'
    else: (tmp_path/'infrastructure/profiles/v2-disk-only.yaml').unlink()
    path.write_text(yaml.safe_dump(methods),encoding='utf-8')
    with pytest.raises(ValueError): freeze_protocol(protocol,evidence,root=tmp_path)


@pytest.mark.parametrize('bad',[float('nan'),float('inf'),-1,True])
def test_nonfinite_or_negative_candidate_metrics_rejected(bad):
    records=candidates();records[0]['violationSeconds']=bad
    with pytest.raises(ValueError): select_baselines(records,['stable'],[1,2,4],[1,2,4,6])


def test_global_blocked_manifest_does_not_render_locally_admitted_case(tmp_path):
    manifest=admitted_for_render(tmp_path);manifest['status']='BLOCKED'
    row=next(row for row in manifest['order'] if row['scenario']=='stable')
    with pytest.raises(ValueError,match='global'):render_input(manifest,row['order'])


@pytest.mark.parametrize('outcome',['FAILED','CANCELLED','TIMEOUT'])
def test_original_technical_failure_is_not_selected_despite_completed_work(outcome):
    rows=candidates()
    chosen=next(row for row in rows if (row['rateMiBps'],row['concurrency'])==(2,4))
    chosen['outcome']=outcome
    assert select_baselines(rows,['stable'],[1,2,4],[1,2,4,6])['fixedPilot']!={'rateMiBps':2,'concurrency':4}


def test_symlink_input_binding_is_rejected(tmp_path):
    protocol,evidence,source=project(tmp_path)
    target=source.with_name('target.py');target.write_text('target=True')
    try:
        source.unlink();source.symlink_to(target)
    except OSError:
        pytest.skip('Windows symlink creation privilege unavailable')
    with pytest.raises(ValueError,match='link'):freeze_protocol(protocol,evidence,root=tmp_path)


def assessment_fixture(tmp_path,monkeypatch,outcome='COMPLETED'):
    """Synthetic unit boundary fixture; never frozen as physical pilot evidence."""
    import analysis.coordinated_campaign as module
    import analysis.coordinated_pilot as pilot
    import types
    protocol_path,evidence,_=project(tmp_path)
    definition=yaml.safe_load(protocol_path.read_text())
    scenarios=yaml.safe_load((tmp_path/definition['scenariosFile']).read_text())
    methods=yaml.safe_load((tmp_path/definition['methodsFile']).read_text())
    spec=json.loads(json.dumps(scenarios['baseSpec']))
    spec['recovery']['control']=json.loads(json.dumps(methods['sharedControl']))
    spec['recovery']['control'].update(mode='FIXED')
    spec['recovery']['control']['concurrency'].update(initial=4,min=4,max=4)
    spec['recovery']['control']['throttle']['initialBytesPerSecond']=2*1048576
    spec['load']['schedule']=[{'duration':'PT900S','requestsPerSecond':20}]
    spec['measurement']['horizon']='PT360S'
    attempt=evidence/'synthetic-unit-attempt';run=attempt/'runtime/experiments/run';run.mkdir(parents=True)
    def write(path,value):path.write_text(json.dumps(value),encoding='utf-8')
    pilot_path=tmp_path/definition['baselinePilotProtocol'];pilot_definition=yaml.safe_load(pilot_path.read_text())
    pilot_definition['scenarios']['stable']['horizonSeconds']=360
    pilot_path.write_text(yaml.safe_dump(pilot_definition))
    digest=module._sha(pilot_path)
    (attempt/'protocol.yaml').write_bytes(pilot_path.read_bytes());(attempt/'protocol.sha256').write_text(digest+'  protocol.yaml\n')
    write(attempt/'pilot-run.json',{'scope':'INDEPENDENT_BASELINE_PILOT_NOT_FINAL','environment':'REAL_KAFKA',
        'revision':pilot_definition['revision'],'protocolSha256':digest,
        'experimentId':'run','experimentDirectory':'runtime/experiments/run','observerClockId':'clock',
        'rawPaths':{'executor':'executor.jsonl','source':'source.jsonl','independent':'independent.jsonl'}})
    plan={'baseline':{'scenario':'stable','kind':'candidate','rateMiBps':2,'concurrency':4},
              'revision':pilot_definition['revision'],'protocolSha256':digest}
    write(run/'experiment.json',{'id':'run','spec':spec})
    declared=json.loads(json.dumps(spec));declared['fault']['at']='30s';declared['measurement']['horizon']='360s'
    declared['slo']['maxViolationTime']='90s';declared['recovery']['control']['reaction']['settleTime']='4s'
    write(attempt/'input.json',declared)
    plan['scenario']=declared;write(attempt/'plan.json',plan)
    write(attempt/'quota-audit-verified.json',{'mode':'none','liveCollected':True,'runtimeVerified':True,
        'effective':{'complete':True,'source':'unlimited','sources':{key:'unlimited' for key in
            ('producer_byte_rate','consumer_byte_rate','request_percentage','controller_mutation_rate')}}})
    write(attempt/'fixture.json',{'faultBroker':6,'brokerRacks':{'1':'a','2':'b','3':'c','6':'c'},
        'topics':[{'topic':'final-recovery','payloadBytes':1536*1048576,'partitions':[{'partition':0,'replicas':[1,2,6]}]}]})
    task={'executionId':1,'type':'INTER_BROKER_REPLICA_ACTION','state':'COMPLETED',
        'proposal':{'topicPartition':{'topic':'final-recovery','partition':0},'oldReplicas':[1,2,6],'newReplicas':[1,2,3]}}
    state={'triggeredUserTaskId':'own','numTotalPartitionMovements':1,'completedPartitionMovement':[task],
        **{key:[] for key in ('pendingPartitionMovement','inProgressPartitionMovement','abortingPartitionMovement',
                              'abortedPartitionMovement','deadPartitionMovement')}}
    write(attempt/'executor.jsonl',{'observerElapsedNanos':100,'body':{'ExecutorState':state}})
    (attempt/'source.jsonl').write_text('\n'.join(json.dumps({'observerStartElapsedNanos':elapsed-1,
        'observerElapsedNanos':elapsed,'body':{'schemaVersion':2,'sourceElapsedNanos':elapsed,
            'snapshotSequence':sequence,'loadSessionId':'session','sourceInstanceId':'source'}})
        for sequence,elapsed in enumerate((1,120_000_000_000,240_000_000_000,360_000_000_000,361_000_000_000))))
    write(attempt/'independent.jsonl',{})
    write(run/'metrics-v2.jsonl',{'controlStatus':{'executionId':'own'}})
    (run/'measurement-markers.jsonl').write_text('\n'.join(json.dumps({'sourceMarker':
        {'kind':kind,'sourceElapsedNanos':elapsed,'loadSessionId':'session','sourceInstanceId':'source'}})
        for kind,elapsed in [('H_START',0),('H_END',360_000_000_000)]))
    write(run/'producer.json',{'schemaVersion':2,'loadSessionId':'session','sourceInstanceId':'source',
        'clientId':spec['load']['clientId'],'messageSizeBytes':1024,'settingsAvailable':True,
        'settings':{'acks':'-1','enable.idempotence':True,'client.id':spec['load']['clientId']},
        'routing':{'topic':'final-recovery','targetPartitions':[0,4,8],'partitionPolicy':'EXPLICIT_ROUND_ROBIN'},
        'brokerRoutingVerified':False})
    write(run/'source-completion.json',{'schemaVersion':2,'loadSessionId':'session','sourceInstanceId':'source'})
    analysis={'synthetic':False,'finalState':outcome,'requests':{'available':True,'rawRecordsComplete':True,'clockDomain':'source:session/source',
        'plannedInH':{'unknownAfterDrain':0,'notSubmitted':0,'planned':100}},
        'trace':{'observed_seconds':360,'violation_seconds':0,'latency_area_ms_s':0},
        'measurement':{'horizonSeconds':360,'coveredDurationSeconds':360,'lifecycleComplete':True,
            'timeline':{'faultConfirmed':{'elapsedNanos':1},'measurementStopped':{'elapsedNanos':360_000_000_001},
            'recoveryStarted':{'elapsedNanos':10_000_000_000},
            'recoveryFinished':{'elapsedNanos':40_000_000_000}}}}
    source={'status':'CONTROL_OBSERVED_HEALTHY','fullHSloSatisfied':True,'reasons':[],'maximumUnknownGapSeconds':0,
        'scheduling':{'persistentExcessiveBacklog':False},'phases':[],'cohortErrorRate':0,
        'sourceHorizonSeconds':360,'admittedForActuatorPilot':True}
    source['integration']=analysis['trace']
    monkeypatch.setattr(module,'analyze_run',lambda run:analysis)
    monkeypatch.setattr(module,'_captured_raw_audit',lambda *args:{'verified':True})
    monkeypatch.setattr(module,'_evaluation_replay',lambda attempt,run,markers,analysis,horizon,*args:
        (dict(startElapsedNanos=0,endElapsedNanos=int(horizon*1e9),declaredHorizonSeconds=horizon,
            evaluatedHorizonSeconds=horizon,fullDeclaredHorizonAvailable=True),analysis['requests'],[]))
    monkeypatch.setattr(pilot,'_cleanup_audit',lambda attempt:{'passed':True})
    monkeypatch.setattr(pilot,'_resource_audit',lambda *args:({'admitted':True,'runtimeVerified':True},[]))
    monkeypatch.setattr(pilot,'source_quality',lambda *args,**kwargs:source)
    monkeypatch.setattr(pilot,'copy_duration',lambda *args:{'observedWorkSpanLowerBoundSeconds':180})
    monkeypatch.setattr(pilot,'_observer',lambda:types.SimpleNamespace(validated_sample=lambda *args:
        {'applied':{'rateBytesPerSecond':2*1048576,'concurrency':4},'executionId':'own'}))
    entry={'id':'synthetic-unit','scenario':'stable','kind':'candidate','rateMiBps':2,'concurrency':4,
        'attemptDirectory':attempt.relative_to(tmp_path).as_posix(),'runDirectory':run.relative_to(tmp_path).as_posix(),
        'fixture':(attempt/'fixture.json').relative_to(tmp_path).as_posix(),
        'executorRows':(attempt/'executor.jsonl').relative_to(tmp_path).as_posix(),
        'independentRows':(attempt/'independent.jsonl').relative_to(tmp_path).as_posix(),
        'cleanup':(attempt/'cleanup.json').relative_to(tmp_path).as_posix(),'observerClockId':'clock'}
    return module,entry,scenarios['scenarios'][0],dict(definition,_baseSpec=scenarios['baseSpec']),spec,run,source


@pytest.mark.parametrize('outcome',['COMPLETED','FAILED','CANCELLED'])
def test_raw_assessment_preserves_original_outcome_with_completed_task_proof(tmp_path,monkeypatch,outcome):
    module,entry,case,definition,spec,run,source=assessment_fixture(tmp_path,monkeypatch,outcome)
    report=module._assessment(entry,case,definition,tmp_path,set())
    assert report['outcome']==report['originalOutcome']==outcome
    assert report['copyTaskCompletionVerified'] is True
    assert report['targetRedundancyVerified'] is True


@pytest.mark.parametrize('outcome,reason',[('FAILED','RECOVERY_UNCONFIRMED_BY_HORIZON'),('COMPLETED','MEASUREMENT_HORIZON_COMPLETED')])
@pytest.mark.parametrize('bad',[None,'reason','cancelled','incomplete','uncovered','bad-quality','finished','no-work','stale-work','pre-H-only','no-post-H-source'])
def test_method_timeout_is_only_confirmed_horizon_censoring(tmp_path,monkeypatch,bad,outcome,reason):
    module,entry,case,definition,spec,run,source=assessment_fixture(tmp_path,monkeypatch,outcome)
    raw=module.analyze_run(run);raw['reason']=reason
    raw['measurement']['timeline']['recoveryFinished']=None
    path=tmp_path/entry['executorRows'];frame=json.loads(path.read_text());state=frame['body']['ExecutorState']
    frame['observerElapsedNanos']=362_000_000_000
    if bad!='no-work':
        state['inProgressPartitionMovement']=state['completedPartitionMovement'];state['completedPartitionMovement']=[]
        state['inProgressPartitionMovement'][0]['state']='IN_PROGRESS'
    if bad=='stale-work':frame['observerElapsedNanos']+=7_000_000_000
    if bad=='pre-H-only':frame['observerElapsedNanos']=360_000_000_000-2
    if bad=='no-post-H-source':
        source_path=tmp_path/entry['attemptDirectory']/'source.jsonl'
        source_path.write_text('\n'.join(source_path.read_text().splitlines()[:2]))
    path.write_text(json.dumps(frame))
    if bad=='reason':raw['reason']='SOMETHING_FAILED'
    elif bad=='cancelled':raw['finalState']='CANCELLED'
    elif bad=='incomplete':raw['measurement']['lifecycleComplete']=False
    elif bad=='uncovered':raw['measurement']['coveredDurationSeconds']=359
    elif bad=='bad-quality':source['reasons']=['PERSISTENT_GENERATOR_SCHEDULING_BACKLOG']
    elif bad=='finished':raw['measurement']['timeline']['recoveryFinished']={'elapsedNanos':40_000_000_000}
    report=module._assessment(entry,case,definition,tmp_path,set())
    assert report['outcome']==('TIMEOUT' if bad is None else raw['finalState'])
    assert report['originalOutcome']==raw['finalState']
    assert report['originalReason']==raw['reason']


@pytest.mark.parametrize('bad',['missing','session','source','unavailable','acks','idempotence','client','routing','topic','size','clock'])
def test_actual_live_producer_passport_is_bound_to_source_and_workload(tmp_path,monkeypatch,bad):
    module,entry,case,definition,spec,run,source=assessment_fixture(tmp_path,monkeypatch)
    path=run/'producer.json';passport=json.loads(path.read_text())
    if bad=='missing':path.unlink()
    elif bad=='session':passport['loadSessionId']='foreign'
    elif bad=='source':passport['sourceInstanceId']='foreign'
    elif bad=='unavailable':passport['settingsAvailable']=False
    elif bad=='acks':passport['settings']['acks']='1'
    elif bad=='idempotence':passport['settings']['enable.idempotence']=False
    elif bad=='client':passport['settings']['client.id']='foreign'
    elif bad=='routing':passport['routing']['targetPartitions']=[0]
    elif bad=='topic':passport['routing']['topic']='other'
    elif bad=='size':passport['messageSizeBytes']=1
    elif bad=='clock':module.analyze_run(run)['requests']['clockDomain']='source:other/source'
    if bad!='missing':path.write_text(json.dumps(passport))
    with pytest.raises((ValueError,FileNotFoundError)):module._assessment(entry,case,definition,tmp_path,set())


def test_completed_copies_first_seen_after_h_cannot_qualify(tmp_path,monkeypatch):
    module,entry,case,definition,spec,run,source=assessment_fixture(tmp_path,monkeypatch)
    raw=module.analyze_run(run);raw['measurement']['timeline']['recoveryFinished']={'elapsedNanos':361_000_000_000}
    assert module._assessment(entry,case,definition,tmp_path,set())['workVerified'] is False


@pytest.mark.parametrize('budget',['PT1M30S','PT90S','90s'])
def test_raw_assessment_accepts_equivalent_normalized_slo_budget(tmp_path,monkeypatch,budget):
    module,entry,case,definition,spec,run,source=assessment_fixture(tmp_path,monkeypatch)
    document=json.loads((run/'experiment.json').read_text())
    document['spec']['slo']['maxViolationTime']=budget
    (run/'experiment.json').write_text(json.dumps(document))
    assert module._assessment(entry,case,definition,tmp_path,set())['workVerified'] is True


@pytest.mark.parametrize('field,value',[('maxViolationTime','PT91S'),('produceP99Ms',2400.0),
                                      ('maxErrorRate',0.04),('maxViolationAreaMsSeconds',190000.0)])
def test_raw_assessment_rejects_changed_predeclared_slo(tmp_path,monkeypatch,field,value):
    module,entry,case,definition,spec,run,source=assessment_fixture(tmp_path,monkeypatch)
    attempt=tmp_path/entry['attemptDirectory']
    for path in (run/'experiment.json',attempt/'input.json',attempt/'plan.json'):
        document=json.loads(path.read_text())
        target=document['spec'] if path.name=='experiment.json' else document['scenario'] if path.name=='plan.json' else document
        target['slo'][field]=value
        path.write_text(json.dumps(document))
    with pytest.raises(ValueError,match='user SLO'):
        module._assessment(entry,case,definition,tmp_path,set())


@pytest.mark.parametrize('field,value',[('maxClusterMovements',2),('concurrentMovements',2),('stockConcurrencyAdjusterEnabled',True)])
def test_raw_assessment_rejects_different_static_caps_or_adjuster(tmp_path,monkeypatch,field,value):
    module,entry,case,definition,spec,run,source=assessment_fixture(tmp_path,monkeypatch)
    document=json.loads((run/'experiment.json').read_text());document['spec']['recovery']['execution'][field]=value
    (run/'experiment.json').write_text(json.dumps(document))
    declared=tmp_path/entry['attemptDirectory']/'input.json';raw=json.loads(declared.read_text())
    raw['recovery']['execution'][field]=value;declared.write_text(json.dumps(raw))
    path=declared.with_name('plan.json');plan=json.loads(path.read_text());plan['scenario']=raw;path.write_text(json.dumps(plan))
    with pytest.raises(ValueError,match='static caps'):module._assessment(entry,case,definition,tmp_path,set())


def test_raw_assessment_generator_catching_up_by_end_is_not_adequate(tmp_path,monkeypatch):
    module,entry,case,definition,spec,run,source=assessment_fixture(tmp_path,monkeypatch)
    source['reasons']=['PERSISTENT_GENERATOR_SCHEDULING_BACKLOG']
    report=module._assessment(entry,case,definition,tmp_path,set())
    assert report['adequateCoverage'] is False
    assert report['observedSloSatisfied'] is False


def test_raw_completed_copies_in_two_domains_do_not_establish_target_redundancy(tmp_path,monkeypatch):
    module,entry,case,definition,spec,run,source=assessment_fixture(tmp_path,monkeypatch)
    attempt=tmp_path/entry['attemptDirectory'];fixture=json.loads((attempt/'fixture.json').read_text())
    fixture['brokerRacks']['3']='a';(attempt/'fixture.json').write_text(json.dumps(fixture))
    report=module._assessment(entry,case,definition,tmp_path,set())
    assert report['copyTaskCompletionVerified'] is True
    assert report['targetRedundancyVerified'] is False
    assert report['workVerified'] is False


def network_fixture(tmp_path):
    import analysis.coordinated_campaign as module
    protocol,evidence,_=project(tmp_path)
    attempt=evidence/'synthetic-network-unit';calibration=attempt/'network-calibration';calibration.mkdir(parents=True)
    def write(path,value):path.write_text(json.dumps(value),encoding='utf-8')
    def captured(rows,key):return {'exitCode':0,'raw':json.dumps(rows),key:rows}
    profile=yaml.safe_load((tmp_path/'infrastructure/profiles/v2-network-only.yaml').read_text())
    metadata={'profile':profile,'profileSha256':module._sha(tmp_path/'infrastructure/profiles/v2-network-only.yaml'),
        'hostIdentity':{'dockerServerId':'engine','bootId':'boot'},
        'brokers':{'broker-4':{'containerId':'container-4','interfaces':['eth0'],'device':'8:16','devicePath':'/dev/sdb'}}}
    qdiscs=[{'kind':'htb','root':True,'handle':'9a:'}]
    classes=[{'class':'htb','handle':'9a:1','rate':2500000,'ceil':2500000}]
    filtered=[{'pref':49152,'protocol':'all','options':{'actions':[{'kind':'mirred',
        'mirred_action':'redirect','direction':'egress','to_dev':'recovery-ifb0'}]}}]
    brokers={}
    for i in range(1,7):
        network=captured([{'kind':'noqueue'}],'qdiscs')
        if i==4:
            network=captured(qdiscs+[{'kind':'ingress'}],'qdiscs')
            network['classes']=captured(classes,'classes')
            network['ingressIfb']={'name':'recovery-ifb0','qdisc':captured(qdiscs,'qdiscs'),'classes':captured(classes,'classes')}
            network['ingressFilters']=captured(filtered,'filters')
        brokers[f'broker-{i}']={'containerId':f'container-{i}','running':i!=6,
            'resources':{'NanoCpus':1000000000,'CpuPeriod':0,'CpuQuota':0},'network':{'eth0':network},
            'ioMax':{'exitCode':0,'raw':''}}
    snapshot={'provenance':'LIVE_OWNED_CONTAINER_RESOURCE_READBACK','metadata':metadata,'brokers':brokers,
              'calibrationVerified':True,'capacityMeasured':False}
    admission,_=module._runtime_resource_admission(snapshot)
    assert admission['admitted'],admission
    write(attempt/'resource-readback.json',snapshot);write(attempt/'resource-admission.json',admission)
    write(attempt/'resource-readback-window.json',{'observerClockId':'clock','observerStartElapsedNanos':1,'observerElapsedNanos':2})
    write(attempt/'environment-verified.json',{'brokers':{name:{'containerId':value['containerId']} for name,value in brokers.items()}})
    checks=[]
    for direction in ('egress','ingress'):
        intervals=[{'sum':{'seconds':1,'bytes':2375000,'bits_per_second':19000000,'omitted':False}} for _ in range(60)]
        client={'start':{'cookie':'session-'+direction,'test_start':{'protocol':'TCP','duration':60,'reverse':int(direction=='ingress')}},
            'end':{'sum_received':{'seconds':60,'bytes':142500000,'bits_per_second':19000000}},'intervals':intervals}
        server={'start':{'cookie':'session-'+direction},'intervals':intervals}
        write(calibration/f'broker-4-{direction}-client.json',client);write(calibration/f'broker-4-{direction}-server.json',server)
        checks.append({'broker':'broker-4','direction':direction,'targetMbit':20,'deviationFraction':.05,
            'passed':True,'meanMbit':19,'p95Mbit':19,'runtimeSeconds':60,'intervalSamples':60,'intervalSource':'receiver'})
    summary={'success':True,'matchedTarget':True,'unverifiedConstraints':[],'runtimeSeconds':60,
             'checks':checks,'cleanup':{'success':True}}
    proof={'profile':'v2-network-only','profileSha256':metadata['profileSha256'],'hostIdentity':metadata['hostIdentity'],
           'brokers':metadata['brokers'],'success':True,'network':{'checks':checks}}
    write(calibration/'summary.json',summary);write(calibration/'admission-snapshot.json',proof)
    return module,attempt,calibration


def test_network_raw_calibration_and_runtime_identity_are_replayed(tmp_path):
    module,attempt,calibration=network_fixture(tmp_path)
    files=set();result=module._network_resource_audit(attempt,tmp_path,'clock',files)
    assert result['admitted']
    assert calibration/'broker-4-egress-client.json' in files
    assert calibration/'broker-4-egress-server.json' in files


@pytest.mark.parametrize('bad',['engine','boot','container','interfaces','short','reverse','cookie','mean','bytes',
    'p95','receiver-source','missing-direction','cleanup','tc-class','ifb','raw-parsed'])
def test_network_false_summary_or_other_runtime_cannot_qualify(tmp_path,bad):
    module,attempt,calibration=network_fixture(tmp_path)
    def mutate(path,change):
        value=json.loads(path.read_text());change(value);path.write_text(json.dumps(value))
    proof=calibration/'admission-snapshot.json';summary=calibration/'summary.json'
    client=calibration/'broker-4-egress-client.json';snapshot=attempt/'resource-readback.json'
    if bad=='engine':mutate(proof,lambda value:value['hostIdentity'].update(dockerServerId='other'))
    elif bad=='boot':mutate(proof,lambda value:value['hostIdentity'].update(bootId='other'))
    elif bad=='container':mutate(proof,lambda value:value['brokers']['broker-4'].update(containerId='other'))
    elif bad=='interfaces':mutate(proof,lambda value:value['brokers']['broker-4'].update(interfaces=['eth1']))
    elif bad=='short':mutate(client,lambda value:value['start']['test_start'].update(duration=10))
    elif bad=='reverse':mutate(client,lambda value:value['start']['test_start'].update(reverse=1))
    elif bad=='cookie':mutate(client,lambda value:value['start'].update(cookie='other'))
    elif bad=='mean':mutate(client,lambda value:value['end']['sum_received'].update(bits_per_second=20000000))
    elif bad=='bytes':mutate(client,lambda value:value['end']['sum_received'].update(bytes=100000000))
    elif bad=='p95':
        mutate(summary,lambda value:value['checks'][0].update(p95Mbit=20))
        mutate(proof,lambda value:value['network']['checks'][0].update(p95Mbit=20))
    elif bad=='receiver-source':
        mutate(summary,lambda value:value['checks'][0].update(intervalSource='sender'))
        mutate(proof,lambda value:value['network']['checks'][0].update(intervalSource='sender'))
    elif bad=='missing-direction':
        mutate(summary,lambda value:value.update(checks=value['checks'][:1]))
        mutate(proof,lambda value:value['network'].update(checks=value['network']['checks'][:1]))
    elif bad=='cleanup':mutate(summary,lambda value:value['cleanup'].update(success=False))
    elif bad=='tc-class':mutate(snapshot,lambda value:value['brokers']['broker-4']['network']['eth0']['classes']['classes'][0].update(rate=999))
    elif bad=='ifb':mutate(snapshot,lambda value:value['brokers']['broker-4']['network']['eth0']['ingressIfb'].update(name='other-ifb'))
    else:mutate(snapshot,lambda value:value['brokers']['broker-1']['network']['eth0'].update(raw='[]'))
    with pytest.raises(ValueError):module._network_resource_audit(attempt,tmp_path,'clock',set())


def test_per_case_workload_targets_are_frozen_for_every_method(tmp_path):
    manifest=admitted_for_render(tmp_path)
    for name in SCENARIOS:
        manifest['scenarioAdmission'][name].update(status='ADMITTED',settings={'horizonSeconds':360,'payloadMiB':1536})
    for row in manifest['order']:
        spec=render_input(manifest,row['order'])
        assert spec['load']['targetPartitions']==([0,4,8] if row['scenario']=='stable' else list(range(12)))


def test_baseline_pilot_protocol_is_a_required_frozen_input(tmp_path):
    protocol,evidence,_=project(tmp_path)
    manifest=freeze_protocol(protocol,evidence,root=tmp_path)
    pilot_path=manifest['canonicalInputs']['protocol']['baselinePilotProtocol']
    assert pilot_path in manifest['sourceInventory']
    path=tmp_path/pilot_path;data=yaml.safe_load(path.read_text());data['scenarios']['stable']['payloadMiB']=192
    path.write_text(yaml.safe_dump(data))
    with pytest.raises(ValueError):verify_manifest(manifest,root=tmp_path)
    with pytest.raises(ValueError,match='hypotheses'):freeze_protocol(protocol,evidence,root=tmp_path)


def test_nonstable_pilot_protocol_is_a_required_distinct_frozen_input(tmp_path):
    protocol,evidence,_=project(tmp_path);definition=yaml.safe_load(protocol.read_text())
    assert set(definition['casePilotProtocols'])=={'load-step','network','disk'}
    assert set(definition['casePilotProtocols'].values())!={definition['baselinePilotProtocol']}
    manifest=freeze_protocol(protocol,evidence,root=tmp_path)
    relative=definition['casePilotProtocols']['network']
    assert relative in manifest['sourceInventory']
    path=tmp_path/relative;path.write_text(path.read_text()+'\n# changed binding\n')
    with pytest.raises(ValueError):verify_manifest(manifest,root=tmp_path)


@pytest.mark.parametrize('bad',['scope','rate','concurrency','seed','targets','schedule','profile','goals','mapping','missing'])
def test_case_pilot_protocol_does_not_silently_change_declared_case(tmp_path,bad):
    protocol,evidence,_=project(tmp_path);definition=yaml.safe_load(protocol.read_text())
    path=tmp_path/definition['casePilotProtocols']['network'];case=yaml.safe_load(path.read_text())
    if bad=='scope':case['scope']='INDEPENDENT_BASELINE_PILOT_NOT_FINAL'
    elif bad=='rate':case['fixedRateMiBps']=2
    elif bad=='concurrency':case['fixedConcurrency']=4
    elif bad=='seed':case['seed']=1
    elif bad=='targets':case['scenarios']['network']['targetPartitions']=[0,4,8]
    elif bad=='schedule':case['scenarios']['load-step']['schedule'][1]['requestsPerSecond']=999
    elif bad=='profile':case['scenarios']['network']['resourceProfile']='normal'
    elif bad=='goals':case['executionGoals']='ReplicaDistributionGoal'
    elif bad=='mapping':
        definition['casePilotProtocols']['stable']=definition['baselinePilotProtocol'];protocol.write_text(yaml.safe_dump(definition))
    elif bad=='missing':path.unlink()
    if bad!='missing':path.write_text(yaml.safe_dump(case))
    with pytest.raises((ValueError,FileNotFoundError)):freeze_protocol(protocol,evidence,root=tmp_path)


def test_unsupported_work_proof_policy_cannot_be_frozen(tmp_path):
    protocol,evidence,_=project(tmp_path);definition=yaml.safe_load(protocol.read_text())
    for field in ('completion','censorDeadlineClock'):
        invalid=copy.deepcopy(definition);invalid['workProof'][field]='UNSUPPORTED_POLICY'
        protocol.write_text(yaml.safe_dump(invalid))
        with pytest.raises(ValueError,match='work-proof'):freeze_protocol(protocol,evidence,root=tmp_path)


def test_raw_declared_control_is_bound_to_normalized_actual_spec(tmp_path,monkeypatch):
    module,entry,case,definition,spec,run,source=assessment_fixture(tmp_path,monkeypatch)
    path=tmp_path/entry['attemptDirectory']/'input.json';declared=json.loads(path.read_text())
    declared['recovery']['control']['throttle']['initialBytesPerSecond']=3*1048576
    path.write_text(json.dumps(declared))
    plan_path=path.with_name('plan.json');plan=json.loads(plan_path.read_text());plan['scenario']=declared;plan_path.write_text(json.dumps(plan))
    with pytest.raises(ValueError,match='declared control'):module._assessment(entry,case,definition,tmp_path,set())


def test_raw_measurement_horizon_cannot_replace_declared_h(tmp_path,monkeypatch):
    module,entry,case,definition,spec,run,source=assessment_fixture(tmp_path,monkeypatch)
    source['sourceHorizonSeconds']=30
    with pytest.raises(ValueError,match='horizon'):module._assessment(entry,case,definition,tmp_path,set())


@pytest.mark.parametrize('bad',['seed','captured-protocol'])
def test_actual_pilot_is_bound_to_predeclared_protocol_and_seed(tmp_path,monkeypatch,bad):
    module,entry,case,definition,spec,run,source=assessment_fixture(tmp_path,monkeypatch)
    attempt=tmp_path/entry['attemptDirectory']
    if bad=='seed':
        raw=json.loads((run/'experiment.json').read_text());raw['spec']['seed']=99
        (run/'experiment.json').write_text(json.dumps(raw))
        declared=json.loads((attempt/'input.json').read_text());declared['seed']=99
        (attempt/'input.json').write_text(json.dumps(declared))
        plan=json.loads((attempt/'plan.json').read_text());plan['scenario']=declared
        (attempt/'plan.json').write_text(json.dumps(plan))
    else:
        path=attempt/'protocol.yaml';path.write_text(path.read_text()+'\n# changed capture\n')
    with pytest.raises(ValueError,match='seed|captured pilot'):module._assessment(entry,case,definition,tmp_path,set())


@pytest.mark.parametrize('availability',['idle','empty','unavailable','single-idle'])
def test_no_recovery_requires_fresh_explicit_idle_executor_stream(tmp_path,monkeypatch,availability):
    module,entry,case,definition,spec,run,source=assessment_fixture(tmp_path,monkeypatch)
    attempt=tmp_path/entry['attemptDirectory'];entry['kind']='no-recovery'
    raw=json.loads((run/'experiment.json').read_text());raw['spec']['measurement']['noRecoveryControl']=True
    (run/'experiment.json').write_text(json.dumps(raw))
    declared=json.loads((attempt/'input.json').read_text());declared['measurement']['noRecoveryControl']=True
    (attempt/'input.json').write_text(json.dumps(declared))
    plan=json.loads((attempt/'plan.json').read_text());plan['scenario']=declared;plan['baseline']['kind']='no-recovery'
    (attempt/'plan.json').write_text(json.dumps(plan))
    frames=[{'observerElapsedNanos':i*6_000_000_000,'body':{'ExecutorState':{'state':'NO_TASK_IN_PROGRESS'}}} for i in range(61)]
    if availability=='empty':frames=[]
    elif availability=='unavailable':frames=[{'observerElapsedNanos':i*6_000_000_000,'body':None,'unavailable':'HTTP_REQUEST_FAILED'} for i in range(61)]
    elif availability=='single-idle':frames=frames[:1]
    (attempt/'executor.jsonl').write_text(''.join(json.dumps(row)+'\n' for row in frames))
    anchors=[{'observerStartElapsedNanos':i*360_000_000_000,'observerElapsedNanos':i*360_000_000_000+1,
        'body':{'schemaVersion':2,'sourceElapsedNanos':i*360_000_000_000,
        'loadSessionId':'session','sourceInstanceId':'source'}} for i in range(2)]
    (attempt/'source.jsonl').write_text(''.join(json.dumps(row)+'\n' for row in anchors))
    markers=[{'sourceMarker':{'kind':kind,'sourceElapsedNanos':i*360_000_000_000,
        'loadSessionId':'session','sourceInstanceId':'source'}} for i,kind in enumerate(('H_START','H_END'))]
    (run/'measurement-markers.jsonl').write_text(''.join(json.dumps(row)+'\n' for row in markers))
    report=module._assessment(entry,case,definition,tmp_path,set())
    assert report['admitted'] is (availability=='idle')
    assert report['executorNoRecoveryProof']['verified'] is (availability=='idle')


def preparation_failure_fixture(tmp_path):
    import analysis.coordinated_campaign as module
    protocol,evidence,_=project(tmp_path);failed=evidence/'setup-01';retry=evidence/'retry-02'
    spec={'recovery':{'control':{'mode':'FIXED','throttle':{'initialBytesPerSecond':2*1048576},'concurrency':{'initial':4}}}}
    baseline={'scenario':'stable','kind':'candidate','rateMiBps':2,'concurrency':4}
    for path in (failed,retry):
        path.mkdir();(path/'protocol.yaml').write_text('revision: independent-pilot\n')
        digest=module._sha(path/'protocol.yaml');(path/'protocol.sha256').write_text(digest)
        (path/'input.json').write_text(json.dumps(spec))
        (path/'plan.json').write_text(json.dumps(dict(case='stable-r2-c4',scope='INDEPENDENT_BASELINE_PILOT_NOT_FINAL',
            revision='independent-pilot',protocolSha256=digest,baseline=baseline,scenario=spec)))
        (path/'pilot-run.json').write_text(json.dumps(dict(case='stable-r2-c4',scope='INDEPENDENT_BASELINE_PILOT_NOT_FINAL',
            revision='independent-pilot',protocolSha256=digest,environment='REAL_KAFKA',experimentId=None,
            experimentDirectory=None,rawPaths={'runner':None})))
    (failed/'driver-result.json').write_text(json.dumps(dict(status='FAILED',collected=False,cleanupVerified=False,
        reason='SOURCE_COLLECTOR_START_FAILED',runnerOutcome=None,runnerState=None,runnerReason=None)))
    (failed/'runtime-cleanup.json').write_text(json.dumps(dict(success=True,stoppedRuntime=True,remainingResources=[])))
    (failed/'source-collector-process-cleanup.json').write_text(json.dumps(dict(pid=123,processGroupGone=True,exitCode=1)))
    seal_preparation(failed)
    row={'attemptDirectory':failed.relative_to(tmp_path).as_posix(),'retryRecordId':'retry'}
    record=dict(baseline,id='retry',attemptDirectory=retry.relative_to(tmp_path).as_posix())
    assessment=dict(baseline,recordId='retry',outcome='TIMEOUT',adequateCoverage=True,observedSloSatisfied=False,
        workVerified=False,censorProof={'verified':True})
    return module,protocol,evidence,row,[record],[assessment],failed,retry


def seal_preparation(attempt):
    import analysis.coordinated_campaign as module
    captured={path.relative_to(attempt).as_posix():module._sha(path) for path in attempt.rglob('*')
              if path.is_file() and path.name!='raw-sha256.json'}
    (attempt/'raw-sha256.json').write_text(json.dumps(captured))


def test_before_post_setup_failure_remains_separate_from_eligible_timeout(tmp_path):
    module,_,_,row,records,reports,failed,_=preparation_failure_fixture(tmp_path);files=set()
    audit=module._preparation_failure(row,records,reports,tmp_path,files)
    assert audit['verified'] and audit['neverSubmitted']
    assert audit['originalDriverResult']['cleanupVerified'] is False
    assert audit['runtimeCleanupVerified'] and audit['sourceProcessGroupGone']
    assert reports[0]['outcome']=='TIMEOUT' and reports[0]['observedSloSatisfied'] is False
    assert 'outcome' not in audit and failed/'raw-sha256.json' in files


@pytest.mark.parametrize('bad',['accepted','submitted','collected','reason','runtime','process','input','protocol','same-dir','ineligible','missing-record','raw-hash'])
def test_preparation_audit_cannot_hide_method_attempt_or_change_retry_inputs(tmp_path,bad):
    module,_,_,row,records,reports,failed,retry=preparation_failure_fixture(tmp_path)
    if bad=='accepted':(failed/'accepted.json').write_text('{"id":"a-real-run"}')
    elif bad in ('submitted','collected','reason','runtime','process'):
        name={'submitted':'pilot-run.json','collected':'driver-result.json','reason':'driver-result.json',
              'runtime':'runtime-cleanup.json','process':'source-collector-process-cleanup.json'}[bad]
        path=failed/name;data=json.loads(path.read_text())
        key,value={'submitted':('experimentId','real-run'),'collected':('collected',True),'reason':('reason','OTHER_FAILURE'),
            'runtime':('remainingResources',['owned-container']),'process':('processGroupGone',False)}[bad]
        data[key]=value;path.write_text(json.dumps(data))
    elif bad=='input':(retry/'input.json').write_text('{"different":true}')
    elif bad=='protocol':(retry/'protocol.yaml').write_text('revision: different\n')
    elif bad=='same-dir':records[0]['attemptDirectory']=row['attemptDirectory']
    elif bad=='ineligible':reports[0]['outcome']='CANCELLED'
    elif bad=='missing-record':records=[]
    elif bad=='raw-hash':(failed/'input.json').write_text('{"changed":true}')
    if bad!='raw-hash':seal_preparation(failed)
    with pytest.raises((ValueError,KeyError)):module._preparation_failure(row,records,reports,tmp_path,set())


def test_frozen_preparation_failure_retains_all_raw_inputs_and_retry_outcome(tmp_path,monkeypatch):
    module,protocol,evidence,row,records,reports,failed,_=preparation_failure_fixture(tmp_path)
    definition=yaml.safe_load(protocol.read_text())
    index=dict(schemaVersion=1,scope='INDEPENDENT_BASELINE_PILOT',revision=definition['revision'],records=records,
               preparationFailures=[row])
    (evidence/'baseline-pilot-index.json').write_text(json.dumps(index))
    monkeypatch.setattr(module,'_assessment',lambda *args:reports[0])
    manifest=freeze_protocol(protocol,evidence,root=tmp_path)
    assert manifest['preparationFailures'][0]['verified']
    assert manifest['pilotAssessments'][0]['outcome']=='TIMEOUT'
    assert (failed/'driver-result.json').relative_to(tmp_path).as_posix() in manifest['sourceInventory']
    assert verify_manifest(manifest,root=tmp_path)['integrityValid']
    (failed/'source-collector-process-cleanup.json').write_text('{"changed":true}')
    with pytest.raises(ValueError):verify_manifest(manifest,root=tmp_path)


@pytest.mark.parametrize('negative',[
    {'unavailable':'HTTP_STATUS_409','httpStatus':409},{'unavailable':'HTTP_STATUS_404','httpStatus':404},
    {'unavailable':'HTTP_REQUEST_FAILED','httpStatus':0,'transportExitCode':7,'error':'connection failed'},
    {'unavailable':'HTTP_DEADLINE_EXCEEDED'},{'unavailable':'HTTP_BODY_TOO_LARGE','httpStatus':200},
    {'unavailable':'INVALID_JSON','httpStatus':200,'error':'source response must be an object'}])
def test_typed_source_receipts_preserve_all_rows_without_fabricating_body_evidence(negative):
    import analysis.coordinated_campaign as module
    rows=[{'observerClockId':'clock','observerStartElapsedNanos':1,'observerElapsedNanos':2,
        'body':None,**negative},boundary_source(0,0,3)]
    original=copy.deepcopy(rows);view=module._source_receipts(rows,'clock')
    assert rows==original and len(view)==2
    assert view[0]['body'] is None and view[0]['unavailable']=='HTTP_REQUEST_FAILED'
    assert view[0]['reportedUnavailable']==negative['unavailable']
    if 'httpStatus' in negative:assert view[0]['httpStatus']==negative['httpStatus']
    assert view[1]['body']==original[1]['body']


@pytest.mark.parametrize('bad',['overlap','zero','regress','foreign','missing-body','untyped','mismatched-status',
    'successful-status','object-error','missing-transport','zero-transport','deadline-status','unknown'])
def test_invalid_source_receipts_cannot_be_dropped_or_used_as_causal_anchors(bad):
    import analysis.coordinated_campaign as module
    rows=[{'observerClockId':'clock','observerStartElapsedNanos':1,'observerElapsedNanos':2,
        'body':None,'unavailable':'HTTP_STATUS_409','httpStatus':409},boundary_source(0,0,3)]
    row=rows[0]
    if bad=='overlap':rows[1]['observerStartElapsedNanos']=1
    elif bad=='zero':row['observerStartElapsedNanos']=2
    elif bad=='regress':rows.reverse()
    elif bad=='foreign':row['observerClockId']='foreign'
    elif bad=='missing-body':row.pop('body')
    elif bad=='untyped':row.pop('unavailable')
    elif bad=='mismatched-status':row['httpStatus']=404
    elif bad=='successful-status':row.update(unavailable='HTTP_STATUS_200',httpStatus=200)
    elif bad=='object-error':row['body']={'schemaVersion':2}
    elif bad in ('missing-transport','zero-transport'):
        row.update(unavailable='HTTP_REQUEST_FAILED',httpStatus=0,error='transport failed')
        if bad=='zero-transport':row['transportExitCode']=0
    elif bad=='deadline-status':row['unavailable']='HTTP_DEADLINE_EXCEEDED'
    else:row['unavailable']='UNRECOGNIZED'
    with pytest.raises(ValueError):module._source_receipts(rows,'clock')


def test_http_negative_after_valid_receipt_remains_collector_unknown():
    import analysis.coordinated_campaign as module
    from analysis.coordinated_pilot import source_quality
    from analysis.tests.test_coordinated_pilot import source_fixture,pilot_protocol
    rows,markers,spec,requests=source_fixture()
    for row in rows:row['observerStartElapsedNanos']=row['observerElapsedNanos']-1
    rows[30].update(body=None,unavailable='HTTP_STATUS_503',httpStatus=503)
    result=source_quality(module._source_receipts(rows,'clock'),markers,spec,pilot_protocol()['controlQuality'],requests)
    assert result['integration']['missing_seconds']==4
    assert result['fullHSloSatisfied'] is None
    assert result['httpUnavailableSourceBrackets']==[{'startSourceSeconds':58,'endSourceSeconds':62}]


def test_real_retry_http_bootstrap_receipts_do_not_discard_physical_evidence():
    import analysis.coordinated_campaign as module
    attempt=ROOT/'results/coordinated-v2/task17-baseline-2026-12-25/stable-r2-c4-r3-02'
    if not attempt.exists():pytest.skip('local physical archive is not distributed with unit tests')
    binding=module._load(attempt/'pilot-run.json');raw=module._rows(attempt/'source-samples.jsonl')
    assert len(raw)==362 and [row.get('unavailable')for row in raw[:16]]==['HTTP_STATUS_409']*16
    assert all(isinstance(row['body'],dict) for row in raw[16:])
    view=module._source_receipts(raw,binding['observerClockId'])
    assert len(view)==362 and all(row['body'] is None for row in view[:16])
    protocol,_,scenarios,files=module._config(ROOT/'docs/experiments/coordinated-v2/final-protocol.yaml',ROOT)
    entry=dict(id=attempt.name,scenario='stable',kind='candidate',rateMiBps=2,concurrency=4,
        observerClockId=binding['observerClockId'],attemptDirectory=attempt.relative_to(ROOT).as_posix())
    for key,path in [('runDirectory',attempt/binding['experimentDirectory']),('fixture',attempt/'fixture.json'),
        ('executorRows',attempt/'executor-samples.jsonl'),('independentRows',attempt/'independent-kafka-samples.jsonl'),('cleanup',attempt/'cleanup.json')]:
        entry[key]=path.relative_to(ROOT).as_posix()
    report=module._assessment(entry,scenarios['scenarios'][0],dict(protocol,_baseSpec=scenarios['baseSpec']),ROOT,files)
    assert report['adequateCoverage'] and report['outcome']=='TIMEOUT'
    negatives=report['sourceCollectorDiagnostics']['unavailableReceipts']
    assert len(negatives)==16 and negatives[0]['unavailable']=='HTTP_STATUS_409'


@pytest.mark.parametrize('bad',[None,'alter','delete','missing','escape','empty','incomplete','unlisted'])
def test_original_captured_raw_hashes_are_replayed(tmp_path,bad):
    import analysis.coordinated_campaign as module
    attempt=tmp_path/'attempt';attempt.mkdir();raw=attempt/'raw.json';raw.write_text('{"original":true}')
    for name in ('protocol.yaml','protocol.sha256','plan.json','input.json','pilot-run.json'):(attempt/name).write_text('fixture')
    captured={path.name:module._sha(path) for path in attempt.iterdir()}
    manifest=attempt/'raw-sha256.json';manifest.write_text(json.dumps(captured))
    if bad=='alter':raw.write_text('{"original":false}')
    elif bad=='delete':raw.unlink()
    elif bad=='missing':manifest.unlink()
    elif bad=='escape':manifest.write_text(json.dumps({'../outside.json':'0'*64}))
    elif bad=='empty':manifest.write_text('{}')
    elif bad=='incomplete':manifest.write_text(json.dumps({'raw.json':module._sha(raw)}))
    elif bad=='unlisted':(attempt/'extra.json').write_text('{}')
    if bad is None:
        files=set();assert module._captured_raw_audit(attempt,tmp_path,files)['verified']
        assert files==set(attempt.iterdir())
    else:
        with pytest.raises((ValueError,FileNotFoundError)):module._captured_raw_audit(attempt,tmp_path,set())


def test_real_stable_archive_original_hash_manifest_is_intact():
    import analysis.coordinated_campaign as module
    attempt=ROOT/'results/coordinated-v2/task17-baseline-2026-12-25/stable-r4-c6-r3-01'
    if not attempt.exists():pytest.skip('local physical archive is not distributed with unit tests')
    assert module._captured_raw_audit(attempt,ROOT,set())['verified']


def test_common_source_evaluation_h_is_not_stretched_by_marker_rpc():
    import analysis.coordinated_campaign as module
    markers=[{'sourceMarker':{'kind':kind,'sourceElapsedNanos':elapsed},'rttNanos':rtt}
        for kind,elapsed,rtt in [('H_START',10_000_000_000,20),('H_END',614_000_000_000,30)]]
    bounds=module._evaluation_bounds(markers,600)
    assert bounds['startElapsedNanos']==10_000_000_000 and bounds['endElapsedNanos']==610_000_000_000
    assert bounds['declaredHorizonSeconds']==bounds['evaluatedHorizonSeconds']==600
    assert bounds['originalMarkerHorizonSeconds']==604
    assert bounds['markerRttNanos']=={'H_START':20,'H_END':30}
    markers[-1]['sourceMarker']['sourceElapsedNanos']=609_000_000_000
    bounds=module._evaluation_bounds(markers,600)
    assert bounds['evaluatedHorizonSeconds']==599 and not bounds['fullDeclaredHorizonAvailable']
    assert bounds['targetEndElapsedNanos']==610_000_000_000 and bounds['unknownClippedTailNanos']==1_000_000_000


def test_real_short_control_does_not_claim_a_complete_target_request_cohort():
    import analysis.coordinated_campaign as module
    attempt=ROOT/'results/coordinated-v2/task17-baseline-2026-12-25/stable-no-recovery-r3-03'
    if not attempt.exists():pytest.skip('local physical archive is not distributed with unit tests')
    binding=module._load(attempt/'pilot-run.json');run=attempt/binding['experimentDirectory']
    bounds,requests,_=module._evaluation_replay(attempt,run,module._rows(run/'measurement-markers.jsonl'),module.analyze_run(run),600,ROOT,set())
    assert bounds['unknownClippedTailNanos']==13_183_244
    assert requests['plannedInHScope']=='CAPTURED_AVAILABLE_H_ONLY'
    assert requests['fullTargetHRequestCohortAvailable'] is False
    assert requests['fullTargetPlannedInH'] is None
    assert requests['targetHorizonSeconds']==600


@pytest.mark.parametrize('field',['retrospectiveSloSource','evaluationBounds','clippedTail','collectorDiagnostics'])
def test_retrospective_evaluation_contract_is_enforced(tmp_path,field):
    protocol,evidence,_=project(tmp_path);definition=yaml.safe_load(protocol.read_text())
    definition['quality'][field]='UNSUPPORTED_POLICY';protocol.write_text(yaml.safe_dump(definition))
    with pytest.raises(ValueError,match='quality'):freeze_protocol(protocol,evidence,root=tmp_path)


def test_real_slow_archive_common_h_retains_breach_and_exact_request_cohort():
    import analysis.coordinated_campaign as module
    from analysis.coordinated_pilot import source_quality
    attempt=ROOT/'results/coordinated-v2/task17-baseline-2026-12-25/stable-r1-c1-r3-01'
    if not attempt.exists():pytest.skip('local physical archive is not distributed with unit tests')
    binding=module._load(attempt/'pilot-run.json');run=attempt/binding['experimentDirectory']
    analysis=module.analyze_run(run);markers=module._rows(run/'measurement-markers.jsonl')
    files=set();bounds,requests,archive=module._evaluation_replay(attempt,run,markers,analysis,600,ROOT,files)
    assert bounds['evaluatedHorizonSeconds']==600
    assert requests['sourceHorizonSeconds']==600
    assert requests['plannedInH']['planned']==12000 and requests['plannedInH']['successful']==12000
    spec=module._load(run/'experiment.json')['spec'];definition=module._load(ROOT/'docs/experiments/coordinated-v2/final-protocol.yaml')
    result=source_quality(module._rows(attempt/'source-samples.jsonl'),markers,spec,definition['quality']['sourceQuality'],requests,
        archive_snapshots=archive,evaluation_bounds=bounds)
    assert result['sourceHorizonSeconds']==600
    assert 15<result['integration']['violation_seconds']<16
    assert result['integration']['missing_seconds']<1
    assert result['maximumUnknownGapSeconds']<1
    assert result['fullHSloSatisfied'] is False


def lifetime_fixture():
    frames,controls=owned_ledger_fixture();ledger=controls[0]['body']['coordinatedTaskEvents'];events=[]
    for i in range(5):
        events.append(dict(sequence=i,elapsedNanos=i,kind='ADMITTED',taskId=i,topic='final-recovery',partition=i,
            sourceBroker=1,targetBrokers=[3],activeBefore=i,activeAfter=i+1,
            actualManagerC=6,confirmedAdmissionC=6,effectiveAdmissionC=6))
    for i in range(5):
        events.append(dict(sequence=len(events),elapsedNanos=len(events)+1,kind='COMPLETED' if i<4 else 'DEAD',
            taskId=i,topic='final-recovery',partition=i,sourceBroker=1,targetBrokers=[3],
            activeBefore=5-i,activeAfter=4-i,actualManagerC=6,confirmedAdmissionC=6,effectiveAdmissionC=6))
    ledger.update(events=events,nextSequence=10,stopMark={'elapsedNanos':9,'beforeSequence':9,'cause':'USER_REQUEST'})
    analysis={'experimentId':'run','finalState':'FAILED','reason':'RECOVERY_UNCONFIRMED_BY_HORIZON',
        'measurement':{'horizonSeconds':360,'coveredDurationSeconds':360,'lifecycleComplete':True,
            'timeline':{'faultConfirmed':{'elapsedNanos':1},'recoveryFinished':None,'measurementStopped':{'elapsedNanos':360_000_000_001}}}}
    markers=[{'eventId':'run:H_END','runnerBeforeElapsedNanos':361_000_000_010,'runnerAfterElapsedNanos':361_000_000_020,
        'rttNanos':10,'sourceMarker':{'kind':'H_END','sourceElapsedNanos':400_000_000_000,
            'loadSessionId':'session','sourceInstanceId':'source'}}]
    log=[{'source':'runner','message':f'MEASUREMENT_STAGE_{kind} runnerElapsedNanos={at}'}
         for kind,at in [('H_END',361_000_000_000),('COHORT_DRAIN',362_000_000_000),('CLEANUP',363_000_000_000)]]
    evaluation={'endElapsedNanos':360_000_000_000,'fullDeclaredHorizonAvailable':True}
    return frames,controls,analysis,markers,log,evaluation


def test_closed_lifetime_ledger_proves_cc_task_censoring_after_h_cleanup():
    import analysis.coordinated_campaign as module
    frames,controls,analysis,markers,log,evaluation=lifetime_fixture()
    proof=module._lifetime_censor(frames,controls,'own',500,analysis,markers,log,evaluation,6)
    assert proof['verified'] and proof['neverAdmittedTaskIds']==list(range(5,12))
    assert proof['nonCompletedTerminalTaskIds']==[4]
    assert proof['scope']=='CC_TASK_LIFETIME_CENSORED_NOT_BYTE_TRANSFER_COMPLETION'


def test_all_admitted_tasks_ending_dead_after_cleanup_are_still_cc_lifetime_censored():
    import analysis.coordinated_campaign as module
    frames,_,analysis,markers,log,evaluation=lifetime_fixture();_,controls=owned_ledger_fixture()
    ledger=controls[0]['body']['coordinatedTaskEvents'];ledger['stopMark']={'elapsedNanos':20,'beforeSequence':20,'cause':'USER_REQUEST'}
    for event in ledger['events'][20:]:event['kind']='DEAD'
    proof=module._lifetime_censor(frames,controls,'own',500,analysis,markers,log,evaluation,6)
    assert proof['verified'] and proof['neverAdmittedTaskIds']==[]
    assert proof['nonCompletedTerminalTaskIds']==[8,9,10,11]


def test_short_source_h_does_not_change_a_confirmed_runner_censor_deadline():
    import analysis.coordinated_campaign as module
    frames,controls,analysis,markers,log,evaluation=lifetime_fixture()
    evaluation.update(fullDeclaredHorizonAvailable=False,endElapsedNanos=359_987_000_000,
                      targetEndElapsedNanos=360_000_000_000,unknownClippedTailNanos=13_000_000)
    markers[0]['sourceMarker']['sourceElapsedNanos']=359_987_000_000
    proof=module._lifetime_censor(frames,controls,'own',500,analysis,markers,log,evaluation,6)
    assert proof['verified']
    assert proof['censorDeadlineClock']=='RUNNER_FAULT_CONFIRMED_MONOTONIC_H'
    assert evaluation['fullDeclaredHorizonAvailable'] is False


def test_cleanup_before_runner_h_cannot_be_method_timeout_even_with_closed_ledger():
    import analysis.coordinated_campaign as module
    frames,controls,analysis,markers,log,evaluation=lifetime_fixture()
    markers[0].update(runnerBeforeElapsedNanos=359_000_000_010,runnerAfterElapsedNanos=359_000_000_020)
    log=[{'source':'runner','message':f'MEASUREMENT_STAGE_{kind} runnerElapsedNanos={at}'}
         for kind,at in [('H_END',358_000_000_000),('COHORT_DRAIN',359_100_000_000),('CLEANUP',359_200_000_000)]]
    assert not module._lifetime_censor(frames,controls,'own',500,analysis,markers,log,evaluation,6)['verified']


@pytest.mark.parametrize('bad',['truncated','dropped','gap','foreign','missing-proposal','metadata','early-dead',
    'stop-cause','early-cleanup','wrong-marker','double-terminal','control-error','unfinished-ledger','runner-H-not-reached','complete-proof'])
def test_lifetime_censor_cannot_relabel_infrastructure_failure_or_unknown(bad):
    import analysis.coordinated_campaign as module
    frames,controls,analysis,markers,log,evaluation=lifetime_fixture();ledger=controls[0]['body']['coordinatedTaskEvents']
    if bad=='truncated':ledger['truncated']=True
    elif bad=='dropped':ledger['droppedEvents']=1
    elif bad=='gap':ledger['events'][-1]['sequence']=11
    elif bad=='foreign':ledger['executionId']='other'
    elif bad=='missing-proposal':frames[0]['body']['ExecutorState']['pendingPartitionMovement'].pop()
    elif bad=='metadata':ledger['events'][-1]['targetBrokers']=[4]
    elif bad=='early-dead':ledger['stopMark']['beforeSequence']=10
    elif bad=='stop-cause':ledger['stopMark']['cause']='CONTROL_ERROR'
    elif bad=='early-cleanup':log[-1]['message']='MEASUREMENT_STAGE_CLEANUP runnerElapsedNanos=360000000000'
    elif bad=='wrong-marker':markers[0]['eventId']='foreign:H_END'
    elif bad=='double-terminal':ledger['events'][-1]['taskId']=0
    elif bad=='control-error':controls[0]['body']['coordinatedControl']={'executionId':'own','phase':'CONTROL_ERROR'}
    elif bad=='unfinished-ledger':ledger['finalized']=False
    elif bad=='runner-H-not-reached':analysis['measurement']['timeline']['faultConfirmed']['elapsedNanos']=2_000_000_000
    else:analysis['measurement']['timeline']['recoveryFinished']={'elapsedNanos':350_000_000_000}
    assert not module._lifetime_censor(frames,controls,'own',500,analysis,markers,log,evaluation,6)['verified']


def case_assessment_fixture(tmp_path,monkeypatch):
    import types
    import analysis.coordinated_pilot as pilot
    module,entry,_,definition,spec,run,source=assessment_fixture(tmp_path,monkeypatch)
    scenarios=yaml.safe_load((tmp_path/definition['scenariosFile']).read_text())
    case=next(row for row in scenarios['scenarios'] if row['id']=='load-step')
    attempt=tmp_path/entry['attemptDirectory'];entry.update(scenario='load-step',rateMiBps=4,concurrency=6)
    pilot_path=tmp_path/definition['casePilotProtocols']['load-step'];declared_pilot=yaml.safe_load(pilot_path.read_text())
    digest=module._sha(pilot_path)
    (attempt/'protocol.yaml').write_bytes(pilot_path.read_bytes());(attempt/'protocol.sha256').write_text(digest+'  protocol.yaml\n')
    binding=json.loads((attempt/'pilot-run.json').read_text());binding.update(scope=declared_pilot['scope'],
        revision=declared_pilot['revision'],protocolSha256=digest)
    (attempt/'pilot-run.json').write_text(json.dumps(binding))
    spec['load'].update(mode=case['loadMode'],targetPartitions=case['targetPartitions'],schedule=case['schedule'])
    spec['measurement']['horizon']='PT600S'
    spec['recovery']['control']['throttle']['initialBytesPerSecond']=4*1048576
    spec['recovery']['control']['concurrency'].update(initial=6,min=6,max=6)
    (run/'experiment.json').write_text(json.dumps({'id':'run','spec':spec}));(attempt/'input.json').write_text(json.dumps(spec))
    plan=json.loads((attempt/'plan.json').read_text());plan.update(revision=declared_pilot['revision'],protocolSha256=digest,scenario=spec)
    plan['baseline'].update(scenario='load-step',rateMiBps=4,concurrency=6);(attempt/'plan.json').write_text(json.dumps(plan))
    passport=json.loads((run/'producer.json').read_text());passport['routing']['targetPartitions']=case['targetPartitions']
    (run/'producer.json').write_text(json.dumps(passport))
    analysis=module.analyze_run(run);analysis['trace']['observed_seconds']=600;analysis['measurement']['horizonSeconds']=600
    analysis['measurement']['coveredDurationSeconds']=600;source['sourceHorizonSeconds']=600
    for path in (attempt/'source.jsonl',run/'measurement-markers.jsonl'):
        path.write_text(path.read_text().replace('360000000000','600000000000').replace('359999999999','599999999999')
            .replace('361000000000','601000000000').replace('360999999999','600999999999'))
    monkeypatch.setattr(pilot,'_observer',lambda:types.SimpleNamespace(validated_sample=lambda *args:
        {'applied':{'rateBytesPerSecond':4*1048576,'concurrency':6},'executionId':'own'}))
    calls=[]
    monkeypatch.setattr(module,'_routing_replay',lambda *args:calls.append(args[0]) or {'passed':True})
    return module,entry,case,definition,run,attempt,calls


def test_case_assessment_uses_its_own_protocol_and_live_routing_gate(tmp_path,monkeypatch):
    module,entry,case,definition,run,attempt,calls=case_assessment_fixture(tmp_path,monkeypatch)
    report=module._assessment(entry,case,definition,tmp_path,set())
    assert report['workVerified'] and report['routingAudit']=={'passed':True}
    assert calls==[attempt]


@pytest.mark.parametrize('bad',['stable-protocol','scope','fixed-rate','horizon','payload','routing'])
def test_nonstable_assessment_rejects_wrong_protocol_hypothesis_or_routing(tmp_path,monkeypatch,bad):
    module,entry,case,definition,run,attempt,calls=case_assessment_fixture(tmp_path,monkeypatch)
    if bad=='stable-protocol':
        path=tmp_path/definition['baselinePilotProtocol'];pilot=yaml.safe_load(path.read_text());digest=module._sha(path)
        (attempt/'protocol.yaml').write_bytes(path.read_bytes());(attempt/'protocol.sha256').write_text(digest)
        for name in ('pilot-run.json','plan.json'):
            raw=json.loads((attempt/name).read_text());raw.update(revision=pilot['revision'],protocolSha256=digest)
            (attempt/name).write_text(json.dumps(raw))
    elif bad=='scope':
        path=attempt/'pilot-run.json';raw=json.loads(path.read_text());raw['scope']='INDEPENDENT_BASELINE_PILOT_NOT_FINAL'
        path.write_text(json.dumps(raw))
    elif bad in ('fixed-rate','horizon'):
        for path in (run/'experiment.json',attempt/'input.json',attempt/'plan.json'):
            raw=json.loads(path.read_text());spec=raw['spec'] if path.name=='experiment.json' else raw['scenario'] if path.name=='plan.json' else raw
            if bad=='fixed-rate':spec['recovery']['control']['throttle']['initialBytesPerSecond']=2*1048576
            else:spec['measurement']['horizon']='PT360S'
            path.write_text(json.dumps(raw))
    elif bad=='payload':
        path=attempt/'fixture.json';raw=json.loads(path.read_text());raw['topics'][0]['payloadBytes']=1
        path.write_text(json.dumps(raw))
    else:
        def fail(*args):raise ValueError('live routing failed')
        monkeypatch.setattr(module,'_routing_replay',fail)
    with pytest.raises(ValueError):module._assessment(entry,case,definition,tmp_path,set())
