"""Independent fixed-grid pilots must not inherit scripted actuator stimuli."""
import importlib.util
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def helper():
    path = ROOT / 'infrastructure/tests/coordinated-baseline-pilot.py'
    spec = importlib.util.spec_from_file_location('baseline_pilot', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_candidate_grid_is_predeclared_and_global_cap_stays_six(helper, tmp_path):
    for rate in (1, 2, 4):
        for concurrency in (1, 2, 4, 6):
            value = helper.plan(f'stable-r{rate}-c{concurrency}', helper.DEFAULT_PROTOCOL, tmp_path/'new')
            spec = value['scenario']
            assert value['scope'] == 'INDEPENDENT_BASELINE_PILOT_NOT_FINAL'
            assert spec['seed'] == 20261128
            assert value['pilotProfile'] is None
            assert value['observerAvailable'] is True
            assert spec['recovery']['control']['mode'] == 'FIXED'
            assert spec['recovery']['control']['throttle']['initialBytesPerSecond'] == rate * 1048576
            assert spec['recovery']['control']['concurrency'] == {'initial':concurrency, 'min':concurrency, 'max':concurrency}
            assert spec['recovery']['execution']['maxClusterMovements'] == 6
            assert spec['recovery']['execution']['concurrentMovements'] == 6
            assert spec['recovery']['execution']['goal'] == 'RackAwareGoal,ReplicaDistributionGoal'
            assert spec['recovery']['riskOrderingEnabled'] is False


def test_control_repeats_fault_load_payload_and_horizon(helper, tmp_path):
    candidate = helper.plan('stable-r4-c6', helper.DEFAULT_PROTOCOL, tmp_path/'new')
    control = helper.plan('stable-no-recovery', helper.DEFAULT_PROTOCOL, tmp_path/'new')
    for key in ('load', 'fault', 'resources'):
        assert candidate['scenario'][key] == control['scenario'][key]
    assert candidate['payloadMiB'] == control['payloadMiB']
    assert candidate['scenario']['measurement']['horizon'] == control['scenario']['measurement']['horizon']
    assert control['scenario']['measurement']['noRecoveryControl'] is True
    assert control['observerAvailable'] is False


@pytest.mark.parametrize('case', ['stable-r3-c2','stable-r4-c3','../stable-r1-c1','disk-r1-c1','r-step'])
def test_unknown_or_nonpredeclared_candidate_is_rejected(helper, tmp_path, case):
    with pytest.raises(ValueError):
        helper.plan(case, helper.DEFAULT_PROTOCOL, tmp_path/'new')


def test_input_capture_is_immutable_and_retains_pilot_scope(helper, tmp_path):
    out = tmp_path/'new'
    value = helper.plan('stable-r4-c6', helper.DEFAULT_PROTOCOL, out)
    helper.prepare(value,out)
    assert json.loads((out/'plan.json').read_text())['scope'] == 'INDEPENDENT_BASELINE_PILOT_NOT_FINAL'
    assert not (out/'pilot-actuator.json').exists()
    with pytest.raises(ValueError):
        helper.prepare(value,out)


def test_changed_template_between_plan_and_capture_is_rejected(helper, tmp_path):
    value = helper.plan('stable-r4-c6', helper.DEFAULT_PROTOCOL, tmp_path/'new')
    template = tmp_path/'template.yaml'
    template.write_text('changed')
    value['scenarioPath'] = str(template)
    with pytest.raises(ValueError):
        helper.prepare(value,tmp_path/'new')


def test_plan_cli_has_no_docker_or_output_side_effects(tmp_path):
    out = tmp_path/'new'
    done = subprocess.run([sys.executable,str(ROOT/'infrastructure/tests/coordinated-baseline-pilot.py'),
        'plan','--case','stable-r4-c6','--output',str(out)],capture_output=True,text=True)
    assert done.returncode == 0, done.stdout + done.stderr
    assert not out.exists()
    assert json.loads(done.stdout)['scenario']['recovery']['control']['mode'] == 'FIXED'


def test_missing_candidate_from_declared_order_is_rejected(helper, tmp_path):
    protocol = yaml.safe_load(helper.DEFAULT_PROTOCOL.read_text(encoding='utf-8'))
    protocol['candidateOrder'].pop()
    path = tmp_path/'invalid.yaml'
    path.write_text(yaml.safe_dump(protocol))
    with pytest.raises(ValueError,match='candidate order'):
        helper.plan('stable-r4-c6',path,tmp_path/'new')


@pytest.mark.parametrize('change', [
    lambda p:p.update(schemaVersion=True),
    lambda p:p.update(rateCandidatesMiBps=[True,2,4]),
    lambda p:p.update(concurrencyCandidates=[True,2,4,6]),
    lambda p:p['resourceBudget'].update(logReserveGiB=True),
    lambda p:p.update(minimumFastCopySecondsHypothesis=False),
    lambda p:p.update(minimumFastCopySecondsHypothesis=-1),
    lambda p:p.update(minimumFastCopySecondsHypothesis='180'),
])
def test_malformed_numeric_protocol_cannot_be_captured(helper, tmp_path, change):
    protocol = yaml.safe_load(helper.DEFAULT_PROTOCOL.read_text(encoding='utf-8'))
    change(protocol)
    path = tmp_path/'invalid.yaml'
    path.write_text(yaml.safe_dump(protocol))
    with pytest.raises(ValueError):
        helper.plan('stable-r4-c6',path,tmp_path/'new')


def test_protocol_symlink_is_rejected_before_resolve(helper, tmp_path):
    path = tmp_path/'protocol-link.yaml'
    try:
        path.symlink_to(helper.DEFAULT_PROTOCOL)
    except OSError:
        pytest.skip('Creating a symlink is unavailable in this Windows session')
    with pytest.raises(ValueError,match='symlink|junction'):
        helper.plan('stable-r4-c6',path,tmp_path/'new')


def test_output_symlink_to_absent_directory_is_rejected(helper, tmp_path):
    path = tmp_path/'output-link'
    try:
        path.symlink_to(tmp_path/'missing',target_is_directory=True)
    except OSError:
        pytest.skip('Creating a symlink is unavailable in this Windows session')
    with pytest.raises(ValueError,match='symlink|junction'):
        helper.plan('stable-r4-c6',helper.DEFAULT_PROTOCOL,path)


@pytest.mark.parametrize('change', [
    lambda p:p.update(minimumFastCopySecondsHypothesis=p['scenarios']['stable']['horizonSeconds']+1),
    lambda p:p['scenarios']['stable'].update(faultAtSeconds=1000),
    lambda p:p['scenarios']['stable'].update(loadRps=2**31),
    lambda p:p['scenarios']['stable'].update(messageSizeBytes=2**31),
])
def test_invalid_timing_and_java_bounds_fail_before_setup(helper, tmp_path, change):
    protocol = yaml.safe_load(helper.DEFAULT_PROTOCOL.read_text(encoding='utf-8'))
    change(protocol)
    path = tmp_path/'invalid.yaml'
    path.write_text(yaml.safe_dump(protocol))
    with pytest.raises(ValueError):
        helper.plan('stable-r4-c6',path,tmp_path/'new')


@pytest.mark.parametrize('change', [
    lambda s:s.update(schemaVersion=1),
    lambda s:s.update(schemaVersion=True),
    lambda s:s['load'].update(clientId='unrelated-client'),
    lambda s:s['measurement'].update(phaseAnchor='LOAD_STARTED'),
    lambda s:s['fault'].update(target='broker-5'),
    lambda s:s['fault'].update(action='RESTART_BROKER'),
])
def test_owned_template_must_match_fixture_contract(helper, tmp_path, monkeypatch, change):
    protocol = yaml.safe_load(helper.DEFAULT_PROTOCOL.read_text(encoding='utf-8'))
    template = yaml.safe_load((ROOT/protocol['template']).read_text(encoding='utf-8'))
    change(template)
    path = tmp_path/'infrastructure/scenarios/coordinated-v2/template.yaml'
    path.parent.mkdir(parents=True)
    path.write_text(yaml.safe_dump(template))
    protocol['template'] = path.relative_to(tmp_path).as_posix()
    declared = tmp_path/'protocol.yaml'
    declared.write_text(yaml.safe_dump(protocol))
    monkeypatch.setattr(helper,'ROOT',tmp_path)
    with pytest.raises(ValueError):
        helper.plan('stable-r4-c6',declared,tmp_path/'new')


def test_prepare_cli_rejects_output_outside_results(tmp_path):
    out = tmp_path/'new'
    done = subprocess.run([sys.executable,str(ROOT/'infrastructure/tests/coordinated-baseline-pilot.py'),
        'prepare','--case','stable-r4-c6','--output',str(out)],capture_output=True,text=True)
    assert done.returncode == 2
    assert not out.exists()


@pytest.mark.parametrize('profile,goal', [
    ('historical','RackAwareDistributionGoal'),
    ('baseline-rack-aware','RackAwareGoal'),
])
def test_runtime_goal_readiness_matches_requested_baseline(profile, goal):
    path = ROOT/'infrastructure/tests/acceptance-runtime.sh'
    source = '/mnt/'+path.drive[0].lower()+path.as_posix()[2:] if os.name=='nt' else str(path)
    command = 'source '+shlex.quote(source)+'; acceptance_goal_config '+shlex.quote(profile)
    args = ['wsl','-d','Ubuntu','--exec','bash','-lc',command] if os.name=='nt' else ['bash','-lc',command]
    done = subprocess.run(args,capture_output=True,text=True,timeout=20)
    assert done.returncode == 0, done.stderr
    lines = dict(line.split('=',1) for line in done.stdout.splitlines())
    assert lines['default.goals'] == 'com.linkedin.kafka.cruisecontrol.analyzer.goals.'+goal+',' \
        +'com.linkedin.kafka.cruisecontrol.analyzer.goals.ReplicaDistributionGoal'
    assert lines['hard.goals'] == 'com.linkedin.kafka.cruisecontrol.analyzer.goals.'+goal
