#!/usr/bin/env python3
"""Predeclared independent fixed-grid inputs using the existing isolated pilot runtime."""
import argparse
import copy
import importlib.util
import json
from pathlib import Path
import re

import yaml

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_PROTOCOL = ROOT/'docs/experiments/coordinated-v2/baseline-pilot-protocol-r3.yaml'
spec = importlib.util.spec_from_file_location('actuator_pilot_runtime', ROOT/'infrastructure/tests/coordinated-pilot.py')
base = importlib.util.module_from_spec(spec)
spec.loader.exec_module(base)


def real_path(path):
    path = Path(path).absolute()
    for candidate in (path,*path.parents):
        if candidate.is_symlink() or getattr(candidate,'is_junction',lambda:False)():
            raise ValueError('symlink or junction in pilot input/output path')
    return path.resolve()


def case_admission_plan(case, protocol, protocol_path, output, payload_mib):
    """Prepare paired case qualification, never extend the stable selection grid."""
    if protocol.get('executionGoals') != 'RackAwareGoal,ReplicaDistributionGoal' \
            or type(protocol.get('seed')) is not int or not 0 <= protocol['seed'] <= 2**63-1:
        raise ValueError('declared rack-aware goals and signed-long seed required')
    if type(protocol.get('fixedRateMiBps')) is not int or protocol['fixedRateMiBps'] != 4 \
            or type(protocol.get('fixedConcurrency')) is not int or protocol['fixedConcurrency'] != 6:
        raise ValueError('case qualification requires the declared fixed R4/C6 pair')
    budget = protocol.get('resourceBudget')
    if budget != dict(replicationFactor=3,replicaOverheadRatio=.15,
            readbackReserveRatio=1.0,logReserveGiB=1,freeReserveGiB=3) \
            or any(type(value) not in (int,float) for value in budget.values()):
        raise ValueError('unsupported resource budget')
    minimum_copy = protocol.get('minimumFastCopySecondsHypothesis')
    if type(minimum_copy) is not int or not 1 <= minimum_copy <= 900:
        raise ValueError('bounded positive minimum-copy hypothesis required')
    profiles = {'load-step':'normal','network':'v2-network-only','disk':'v2-disk-only'}
    scenarios = protocol.get('scenarios')
    if not isinstance(scenarios,dict) or set(scenarios) != set(profiles):
        raise ValueError('three explicit case-admission scenarios required')
    for name,entry in scenarios.items():
        if not isinstance(entry,dict) or entry.get('resourceProfile') != profiles[name] \
                or entry.get('loadMode') != ('STEP' if name == 'load-step' else 'CONSTANT'):
            raise ValueError('isolated case resource profile and workload mode required')
        if type(entry.get('payloadMiB')) is not int or not 1 <= entry['payloadMiB'] <= 4096 \
                or type(entry.get('horizonSeconds')) is not int or not 180 <= entry['horizonSeconds'] <= 900 \
                or minimum_copy > entry['horizonSeconds']:
            raise ValueError('bounded payload, horizon and minimum-copy hypothesis required')
        targets = entry.get('targetPartitions')
        if not isinstance(targets,list) or targets != list(range(12)) or any(type(value) is not int for value in targets):
            raise ValueError('case workload must declare all twelve target partitions')
        if type(entry.get('messageSizeBytes')) is not int or not 1 <= entry['messageSizeBytes'] <= 2**31-1 \
                or type(entry.get('faultAtSeconds')) is not int or not 1 <= entry['faultAtSeconds'] < 180:
            raise ValueError('bounded message size and fault timing required')
        schedule = entry.get('schedule')
        if not isinstance(schedule,list) or len(schedule) != (3 if name == 'load-step' else 1):
            raise ValueError('explicit constant or low-high-low schedule required')
        for phase in schedule:
            if not isinstance(phase,dict) or set(phase) != {'durationSeconds','requestsPerSecond'} \
                    or any(type(phase[key]) is not int or not 1 <= phase[key] <= 2**31-1 for key in phase):
                raise ValueError('positive integer phase durations and rates required')
        if sum(phase['durationSeconds'] for phase in schedule) < entry['horizonSeconds']+180:
            raise ValueError('workload schedule must cover the horizon and preparation reserve')
        if name == 'load-step' and (schedule[0]['requestsPerSecond'] != schedule[2]['requestsPerSecond'] \
                or schedule[1]['requestsPerSecond'] <= schedule[0]['requestsPerSecond'] \
                or sum(phase['durationSeconds'] for phase in schedule[:2]) >= entry['horizonSeconds']):
            raise ValueError('growth and decline must both occur inside the case horizon')
    match = re.fullmatch(r'(load-step|network|disk)-(no-recovery|r4-c6)',case or '')
    if match is None:
        raise ValueError('unknown predeclared case-admission attempt')
    name,kind = match.groups();control = kind == 'no-recovery';entry = scenarios[name]
    if payload_mib is not None and (type(payload_mib) is not int or payload_mib != entry['payloadMiB']):
        raise ValueError('change payload in a newly named protocol revision')
    template = real_path(ROOT/protocol['template'])
    if not template.is_relative_to((ROOT/'infrastructure/scenarios/coordinated-v2').resolve()) or not template.is_file():
        raise ValueError('owned scenario template required')
    output = real_path(output)
    if output.exists():
        raise ValueError('fresh independent pilot output required')
    scenario = copy.deepcopy(yaml.safe_load(template.read_text(encoding='utf-8')))
    if not isinstance(scenario,dict) or type(scenario.get('schemaVersion')) is not int or scenario['schemaVersion'] != 2 \
            or scenario.get('load',{}).get('clientId') != 'replica-recovery-v2' \
            or scenario['load'].get('topic') != 'final-recovery' \
            or scenario['load'].get('targetPartitions') != [0,4,8] \
            or scenario.get('measurement',{}).get('phaseAnchor') != 'RECOVERY_STARTED' \
            or scenario.get('fault',{}).get('action') != 'STOP_BROKER' \
            or scenario['fault'].get('target') != 'broker-6' \
            or scenario.get('recovery',{}).get('execution',{}).get('operation') != 'REBALANCE':
        raise ValueError('schema2 template must match the declared final-broker-failure fixture')
    horizon = entry['horizonSeconds']
    scenario.update(name='case-admission-pilot-'+case,seed=protocol['seed'],timeout=f'{horizon+300}s')
    scenario['measurement'].update(horizon=f'{horizon}s',noRecoveryControl=control)
    scenario['resources'] = {'profile':entry['resourceProfile']}
    scenario['fault']['at'] = f"{entry['faultAtSeconds']}s"
    scenario['load'].update(messageSizeBytes=entry['messageSizeBytes'],mode=entry['loadMode'],
        targetPartitions=entry['targetPartitions'].copy(),schedule=[
            dict(duration=f"{phase['durationSeconds']}s",requestsPerSecond=phase['requestsPerSecond'])
            for phase in entry['schedule']])
    recovery = scenario['recovery'];recovery['riskOrderingEnabled'] = False
    recovery['control']['mode'] = 'FIXED'
    recovery['control']['throttle'] = {'initialBytesPerSecond':4*base.MIB,
        'minBytesPerSecond':base.MIB,'maxBytesPerSecond':4*base.MIB}
    recovery['control']['concurrency'] = {'initial':6,'min':6,'max':6}
    recovery['execution'].update(goal=protocol['executionGoals'],concurrentMovements=6,
        maxClusterMovements=6,stockConcurrencyAdjusterEnabled=False)
    return dict(schemaVersion=1,case=case,scope=protocol['scope'],revision=protocol['revision'],
        protocolPath=str(protocol_path),protocolSha256=base.sha(protocol_path),
        scenarioPath=str(template),scenarioSha256=base.sha(template),scenario=scenario,
        payloadMiB=entry['payloadMiB'],resourceProfile=entry['resourceProfile'],pilotProfile=None,
        fixture=dict(scenario='final-broker-failure',schemaVersion=2,clientQuotaMode='none'),
        minimumCopySeconds=minimum_copy,observerAvailable=not control,
        baseline=dict(scenario=name,kind='no-recovery' if control else 'candidate',rateMiBps=4,concurrency=6))


def plan(case, protocol_path, output, payload_mib=None):
    protocol_path = real_path(protocol_path)
    if not protocol_path.is_file() or protocol_path.stat().st_size > 65536:
        raise ValueError('bounded named baseline protocol required')
    protocol = yaml.safe_load(protocol_path.read_text(encoding='utf-8'))
    if not isinstance(protocol,dict) or type(protocol.get('schemaVersion')) is not int or protocol['schemaVersion'] != 1 \
            or protocol.get('scope') not in ('INDEPENDENT_BASELINE_PILOT_NOT_FINAL','INDEPENDENT_CASE_ADMISSION_PILOT_NOT_FINAL') \
            or not isinstance(protocol.get('revision'),str) or not protocol['revision'].strip():
        raise ValueError('explicit independent baseline protocol required')
    if protocol['scope'] == 'INDEPENDENT_CASE_ADMISSION_PILOT_NOT_FINAL':
        return case_admission_plan(case,protocol,protocol_path,output,payload_mib)
    if protocol.get('selectionScenarios') != ['stable'] \
            or protocol.get('rateCandidatesMiBps') != [1,2,4] \
            or protocol.get('concurrencyCandidates') != [1,2,4,6]:
        raise ValueError('unsupported predeclared candidate grid')
    if protocol.get('executionGoals') != 'RackAwareGoal,ReplicaDistributionGoal':
        raise ValueError('shared rack-aware recovery goals required')
    if type(protocol.get('seed')) is not int or not 0 <= protocol['seed'] <= 2**63-1:
        raise ValueError('nonnegative signed-long workload seed required')
    if any(type(v) is not int for key in ('rateCandidatesMiBps','concurrencyCandidates') for v in protocol[key]):
        raise ValueError('integer candidate grid required')
    order = protocol.get('candidateOrder')
    grid = {(r,c) for r in (1,2,4) for c in (1,2,4,6)}
    if not isinstance(order,list) or len(order) != 12 \
            or any(not isinstance(row,list) or len(row) != 2 or any(type(v) is not int for v in row) for row in order) \
            or {tuple(row) for row in order} != grid:
        raise ValueError('complete predeclared candidate order required')
    if protocol.get('resourceBudget') != dict(replicationFactor=3,replicaOverheadRatio=.15,
            readbackReserveRatio=1.0,logReserveGiB=1,freeReserveGiB=3):
        raise ValueError('unsupported resource budget')
    if any(type(v) not in (int,float) for v in protocol['resourceBudget'].values()):
        raise ValueError('numeric resource budget required')
    minimum_copy = protocol.get('minimumFastCopySecondsHypothesis')
    if type(minimum_copy) is not int or not 1 <= minimum_copy <= 900:
        raise ValueError('bounded positive minimum-copy hypothesis required')
    control = case == 'stable-no-recovery'
    match = re.fullmatch(r'stable-r(1|2|4)-c(1|2|4|6)',case or '')
    if not control and match is None:
        raise ValueError('unknown predeclared baseline case')
    rate,concurrency = (4,6) if control else tuple(map(int,match.groups()))
    entry = protocol['scenarios']['stable']
    payload = entry['payloadMiB']
    horizon = entry['horizonSeconds']
    if type(payload) is not int or not 1 <= payload <= 4096 \
            or type(horizon) is not int or not 180 <= horizon <= 900:
        raise ValueError('bounded payload and horizon required')
    if minimum_copy > horizon:
        raise ValueError('minimum-copy hypothesis exceeds the measurement horizon')
    if payload_mib is not None and payload_mib != payload:
        raise ValueError('change payload in a newly named protocol revision')
    for key in ('loadRps','messageSizeBytes','faultAtSeconds'):
        if type(entry.get(key)) is not int or not 1 <= entry[key] <= 2**31-1:
            raise ValueError('positive predeclared '+key+' required')
    if entry['faultAtSeconds'] >= 180:
        raise ValueError('fault must leave enough load schedule for the complete horizon')
    if entry['resourceProfile'] != 'normal':
        raise ValueError('this independent stable pilot requires normal resources')
    template = real_path(ROOT/protocol['template'])
    if not template.is_relative_to((ROOT/'infrastructure/scenarios/coordinated-v2').resolve()) \
            or not template.is_file() or template.is_symlink():
        raise ValueError('owned scenario template required')
    output = real_path(output)
    if output.exists():
        raise ValueError('fresh independent pilot output required')
    scenario = copy.deepcopy(yaml.safe_load(template.read_text(encoding='utf-8')))
    if not isinstance(scenario,dict) or type(scenario.get('schemaVersion')) is not int or scenario['schemaVersion'] != 2 \
            or scenario.get('load',{}).get('clientId') != 'replica-recovery-v2' \
            or scenario['load'].get('topic') != 'final-recovery' \
            or scenario['load'].get('targetPartitions') != [0,4,8] \
            or scenario.get('measurement',{}).get('phaseAnchor') != 'RECOVERY_STARTED' \
            or scenario.get('fault',{}).get('action') != 'STOP_BROKER' \
            or scenario['fault'].get('target') != 'broker-6' \
            or scenario.get('recovery',{}).get('execution',{}).get('operation') != 'REBALANCE':
        raise ValueError('schema2 template must match the declared final-broker-failure fixture')
    scenario['name'] = 'baseline-pilot-'+case
    scenario['seed'] = protocol['seed']
    scenario['timeout'] = f'{horizon+300}s'
    scenario['measurement'].update(horizon=f'{horizon}s',noRecoveryControl=control)
    scenario['resources'] = {'profile':'normal'}
    scenario['fault']['at'] = f"{entry['faultAtSeconds']}s"
    scenario['load'].update(messageSizeBytes=entry['messageSizeBytes'],mode='CONSTANT',
        schedule=[{'duration':f'{horizon+180}s','requestsPerSecond':entry['loadRps']}])
    recovery = scenario['recovery']
    recovery['riskOrderingEnabled'] = False
    recovery['control']['mode'] = 'FIXED'
    recovery['control']['throttle'] = {'initialBytesPerSecond':rate*base.MIB,
        'minBytesPerSecond':base.MIB,'maxBytesPerSecond':4*base.MIB}
    recovery['control']['concurrency'] = {'initial':concurrency,'min':concurrency,'max':concurrency}
    recovery['execution'].update(goal=protocol['executionGoals'],concurrentMovements=6,maxClusterMovements=6,
                                 stockConcurrencyAdjusterEnabled=False)
    return dict(schemaVersion=1,case=case,scope=protocol['scope'],revision=protocol['revision'],
        protocolPath=str(protocol_path),protocolSha256=base.sha(protocol_path),
        scenarioPath=str(template),scenarioSha256=base.sha(template),scenario=scenario,
        payloadMiB=payload,resourceProfile='normal',pilotProfile=None,
        fixture=dict(scenario='final-broker-failure',schemaVersion=2,clientQuotaMode='none'),
        minimumCopySeconds=protocol['minimumFastCopySecondsHypothesis'],observerAvailable=not control,
        baseline=dict(scenario='stable',kind='no-recovery' if control else 'candidate',
                      rateMiBps=rate,concurrency=concurrency))


def prepare(value, output):
    expected = plan(value['case'],value['protocolPath'],output,value['payloadMiB'])
    if expected != value:
        raise ValueError('declared baseline inputs changed before capture')
    base.prepare(value,output)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command',choices=('plan','prepare','budget','capture','resources','admission'))
    parser.add_argument('--case')
    parser.add_argument('--protocol',type=Path,default=DEFAULT_PROTOCOL)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--payload-mib',type=int)
    parser.add_argument('--data-free-bytes',type=int)
    parser.add_argument('--experiment',type=Path)
    parser.add_argument('--profile',choices=('normal','v2-network-only','v2-disk-only'),default='normal')
    args = parser.parse_args(argv)
    try:
        if args.command in ('plan','prepare'):
            value = plan(args.case,args.protocol,args.output,args.payload_mib)
            if args.command == 'prepare':
                if not real_path(args.output).is_relative_to((ROOT/'results').resolve()):
                    raise ValueError('physical pilot output must stay under workspace results')
                prepare(value,args.output)
        elif args.command == 'budget':
            value = base.resource_budget(args.payload_mib,base.shutil.disk_usage(ROOT).free,args.data_free_bytes)
        elif args.command == 'capture':
            value = base.capture_runner_artifacts(args.output,args.experiment)
        elif args.command == 'resources':
            value = base.resource_snapshot(args.profile)
        else:
            value = base.resource_admission(json.loads((args.output/'resource-readback.json').read_text()))
        print(json.dumps(value))
        return 0
    except (ValueError,KeyError,TypeError,OSError) as error:
        print(json.dumps({'error':str(error)}))
        return 2


if __name__ == '__main__':
    raise SystemExit(main())
