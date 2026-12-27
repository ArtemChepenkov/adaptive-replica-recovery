"""Case admission pilots keep matched controls and physical calibration explicit."""
import importlib.util
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import uuid

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
CASES = ('load-step', 'network', 'disk')


@pytest.fixture
def helper():
    spec = importlib.util.spec_from_file_location('case_admission_pilot',
        ROOT/'infrastructure/tests/coordinated-baseline-pilot.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def definition():
    scenarios = {}
    for name in CASES:
        scenarios[name] = dict(horizonSeconds=600, payloadMiB=1536,
            resourceProfile={'load-step':'normal','network':'v2-network-only','disk':'v2-disk-only'}[name],
            loadMode='STEP' if name=='load-step' else 'CONSTANT',
            targetPartitions=list(range(12)), messageSizeBytes=1024, faultAtSeconds=30,
            schedule=[dict(durationSeconds=60,requestsPerSecond=20),
                      dict(durationSeconds=180,requestsPerSecond=1000),
                      dict(durationSeconds=540,requestsPerSecond=20)] if name=='load-step'
                     else [dict(durationSeconds=780,requestsPerSecond=20)])
    return dict(schemaVersion=1, revision='task17-case-admission-r1',
        scope='INDEPENDENT_CASE_ADMISSION_PILOT_NOT_FINAL', seed=20261128,
        template='infrastructure/scenarios/coordinated-v2/pilot-dataset-duration.yaml',
        executionGoals='RackAwareGoal,ReplicaDistributionGoal', fixedRateMiBps=4,
        fixedConcurrency=6, minimumFastCopySecondsHypothesis=180,
        resourceBudget=dict(replicationFactor=3,replicaOverheadRatio=.15,
            readbackReserveRatio=1.0,logReserveGiB=1,freeReserveGiB=3), scenarios=scenarios)


def protocol(tmp_path, value=None):
    path = tmp_path/'case-protocol.yaml'
    path.write_text(yaml.safe_dump(value or definition()),encoding='utf-8')
    return path


@pytest.mark.parametrize('case', CASES)
def test_control_and_fastest_fixed_have_identical_declared_case_inputs(helper,tmp_path,case):
    path=protocol(tmp_path)
    control=helper.plan(case+'-no-recovery',path,tmp_path/'new')
    candidate=helper.plan(case+'-r4-c6',path,tmp_path/'new')
    for key in ('load','slo','resources','fault','seed'):
        assert control['scenario'][key]==candidate['scenario'][key]
    assert control['scope']=='INDEPENDENT_CASE_ADMISSION_PILOT_NOT_FINAL'
    assert candidate['baseline']==dict(scenario=case,kind='candidate',rateMiBps=4,concurrency=6)
    assert control['baseline']['kind']=='no-recovery'
    for value in (control,candidate):
        spec=value['scenario']
        assert value['payloadMiB']==1536
        assert value['minimumCopySeconds']==180
        assert value['pilotProfile'] is None
        assert spec['measurement']['horizon']=='600s'
        assert spec['measurement']['phaseAnchor']=='RECOVERY_STARTED'
        assert spec['load']['targetPartitions']==list(range(12))
        assert spec['recovery']['control']['mode']=='FIXED'
        assert spec['recovery']['control']['throttle']['initialBytesPerSecond']==4*1048576
        assert spec['recovery']['control']['concurrency']==dict(initial=6,min=6,max=6)
        assert spec['recovery']['execution']['maxClusterMovements']==6
        assert spec['recovery']['riskOrderingEnabled'] is False
    assert control['scenario']['measurement']['noRecoveryControl'] is True
    assert candidate['scenario']['measurement']['noRecoveryControl'] is False
    assert control['observerAvailable'] is False
    assert candidate['observerAvailable'] is True


def test_load_step_keeps_growth_and_decline_after_phase_activation(helper,tmp_path):
    value=helper.plan('load-step-r4-c6',protocol(tmp_path),tmp_path/'new')
    assert value['scenario']['load']['mode']=='STEP'
    assert value['scenario']['load']['schedule']==[
        dict(duration='60s',requestsPerSecond=20),dict(duration='180s',requestsPerSecond=1000),
        dict(duration='540s',requestsPerSecond=20)]


@pytest.mark.parametrize('case,profile',[('network','v2-network-only'),('disk','v2-disk-only')])
def test_resource_cases_are_separate_and_require_their_own_profile(helper,tmp_path,case,profile):
    value=helper.plan(case+'-r4-c6',protocol(tmp_path),tmp_path/'new')
    assert value['resourceProfile']==profile
    assert value['scenario']['resources']==dict(profile=profile)
    assert value['scenario']['load']['mode']=='CONSTANT'


def test_case_capture_is_new_only_and_does_not_create_actuator_stimulus(helper,tmp_path):
    out=tmp_path/'new';path=protocol(tmp_path)
    value=helper.plan('network-r4-c6',path,out)
    helper.prepare(value,out)
    assert (out/'protocol.yaml').read_bytes()==path.read_bytes()
    assert json.loads((out/'plan.json').read_text())['baseline']['scenario']=='network'
    assert not (out/'pilot-actuator.json').exists()
    with pytest.raises(ValueError):helper.prepare(value,out)


@pytest.mark.parametrize('case',['stable-r4-c6','load-step-r2-c4','network-r4-c2','disk-r1-c6','../disk-r4-c6'])
def test_case_protocol_cannot_expand_stable_grid_or_fastest_fixed_pair(helper,tmp_path,case):
    with pytest.raises(ValueError):helper.plan(case,protocol(tmp_path),tmp_path/'new')


@pytest.mark.parametrize('change',[
    lambda p:p.update(schemaVersion=True),
    lambda p:p.update(fixedRateMiBps=True),
    lambda p:p.update(fixedConcurrency=4),
    lambda p:p['scenarios']['network'].update(resourceProfile='v2-disk-only'),
    lambda p:p['scenarios']['disk'].update(targetPartitions=[0,0]),
    lambda p:p['scenarios']['load-step']['schedule'][1].update(durationSeconds=True),
    lambda p:p['scenarios']['load-step']['schedule'][1].update(requestsPerSecond=0),
    lambda p:p['scenarios']['network'].update(schedule=[dict(durationSeconds=30,requestsPerSecond=20)]),
    lambda p:p['scenarios']['network'].update(loadMode='STEP'),
])
def test_case_protocol_rejects_bad_types_mixed_profiles_and_incomplete_phases(helper,tmp_path,change):
    value=definition();change(value)
    with pytest.raises(ValueError):helper.plan('network-r4-c6',protocol(tmp_path,value),tmp_path/'new')


def test_case_cli_plan_does_not_call_docker_or_create_output(tmp_path):
    path=protocol(tmp_path);out=tmp_path/'new'
    done=subprocess.run([sys.executable,str(ROOT/'infrastructure/tests/coordinated-baseline-pilot.py'),
        'plan','--case','disk-r4-c6','--protocol',str(path),'--output',str(out)],
        capture_output=True,text=True)
    assert done.returncode==0,done.stdout+done.stderr
    assert not out.exists()
    assert json.loads(done.stdout)['scope']=='INDEPENDENT_CASE_ADMISSION_PILOT_NOT_FINAL'


def test_driver_captures_fresh_network_measurements_and_admission():
    text=(ROOT/'infrastructure/tests/run-coordinated-pilot.sh').read_text(encoding='utf-8')
    assert 'calibrate-network.sh' in text
    assert '"$output/network-calibration"' in text
    assert '"$output/network-calibration/admission-snapshot.json"' in text
    assert 'NETWORK_CALIBRATION_FAILED' in text


def test_fresh_default_protocol_uses_current_stable_hypothesis(helper,tmp_path):
    assert helper.DEFAULT_PROTOCOL.name=='baseline-pilot-protocol-r3.yaml'
    value=helper.plan('stable-r4-c6',helper.DEFAULT_PROTOCOL,tmp_path/'new')
    assert value['scenario']['measurement']['horizon']=='600s'


def test_explicit_historical_stable_protocol_remains_replayable(helper,tmp_path):
    value=helper.plan('stable-r4-c6',helper.DEFAULT_PROTOCOL.with_name('baseline-pilot-protocol-r2.yaml'),tmp_path/'new')
    assert value['scenario']['measurement']['horizon']=='360s'


def test_second_physical_driver_cannot_reach_prepare_when_workspace_lease_is_held(tmp_path):
    def linux(path):
        value=Path(path).as_posix()
        return '/mnt/'+value[0].lower()+value[2:] if os.name=='nt' else value
    marker=tmp_path/'prepare-called'
    lock=ROOT/'results/.coordinated-pilot-lab.lock'
    output=ROOT/'results'/('task17-unit-lease-'+uuid.uuid4().hex)
    command='\n'.join([
        'exec 8>'+shlex.quote(linux(lock)),
        'flock -n 8 || exit 77',
        'pilot_python() { case "$2" in plan) printf "%s\\n" "{}" ;; prepare) printf prepare > "$PREPARE_MARKER"; return 71 ;; *) return 72 ;; esac; }',
        'docker() { return 99; }',
        'export -f pilot_python docker',
        'export PYTHON=pilot_python PREPARE_MARKER='+shlex.quote(linux(marker)),
        'bash '+shlex.quote(linux(ROOT/'infrastructure/tests/run-coordinated-pilot.sh'))
            +' --case r-step --output '+shlex.quote(linux(output))])
    args=['wsl','-d','Ubuntu','--exec','bash','-lc',command] if os.name=='nt' else ['bash','-lc',command]
    done=subprocess.run(args,capture_output=True,text=True,timeout=20)
    assert done.returncode==75,done.stdout+done.stderr
    assert not marker.exists()
    assert not output.exists()
