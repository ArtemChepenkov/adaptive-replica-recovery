"""Isolate C actuation without changing its safety or admission requirements."""
import importlib.util
import json
from pathlib import Path

import pytest

spec = importlib.util.spec_from_file_location('concurrency_steps_collector', Path(__file__).with_name('coordinated-collect.py'))
collector = importlib.util.module_from_spec(spec)
spec.loader.exec_module(collector)


def render(tmp_path, capsys, case, revision=None):
    args = ['render', '--case', case, '--output', str(collector.ROOT/'results'/('offline-c-'+tmp_path.name))]
    if revision:
        args += ['--concurrency-revision', revision]
    assert collector.main(args) == 0
    return json.loads(capsys.readouterr().out)


@pytest.mark.parametrize('case', ['concurrency-up-down', 'draining'])
def test_c_input_isolates_actuation_and_preserves_safety(tmp_path, capsys, case):
    original = render(tmp_path, capsys, case)
    isolated = render(tmp_path, capsys, case, 'r1')
    assert isolated['name'] == 'coordinated-acceptance-'+case+'-steps-r1'
    for key in ('slo', 'measurement', 'resources', 'fault', 'seed'):
        assert isolated[key] == original[key]
    before, after = original['recovery'], isolated['recovery']
    assert after['control']['mode'] == 'COORDINATED'
    for key in ('concurrency', 'observation', 'reaction', 'progress'):
        assert after['control'][key] == before['control'][key]
    assert after['execution'] == before['execution']
    for key in ('initialBytesPerSecond', 'minBytesPerSecond', 'maxBytesPerSecond', 'fallbackBytesPerSecond'):
        assert after['control']['throttle'][key] == before['control']['throttle']['maxBytesPerSecond']
    assert isolated['load']['schedule'] == [
        {'duration': '60s', 'requestsPerSecond': 100},
        {'duration': '60s', 'requestsPerSecond': 1000},
        {'duration': '60s', 'requestsPerSecond': 100}]
    assert isolated['load']['messageSizeBytes'] == original['load']['messageSizeBytes']


def test_original_c_input_remains_explicitly_reproducible(tmp_path, capsys):
    assert render(tmp_path, capsys, 'draining', 'original') == render(tmp_path, capsys, 'draining')


@pytest.mark.parametrize('case', ['concurrency-up-down', 'draining'])
def test_r2_keeps_probe_load_comparable_and_preserves_acceptance_safety(tmp_path, capsys, case):
    before = render(tmp_path, capsys, case, 'r1')
    after = render(tmp_path, capsys, case, 'r2')
    assert after['name'] == 'coordinated-acceptance-'+case+'-steps-r2'
    for key in ('slo', 'measurement', 'resources', 'fault', 'seed'):
        assert after[key] == before[key]
    assert after['recovery']['execution'] == before['recovery']['execution']
    for key in ('mode', 'observation', 'reaction', 'progress'):
        assert after['recovery']['control'][key] == before['recovery']['control'][key]
    c_before, c_after = before['recovery']['control']['concurrency'], after['recovery']['control']['concurrency']
    assert c_after == dict(c_before, min=c_before['initial'])
    rate = after['recovery']['control']['throttle']
    for key in ('initialBytesPerSecond', 'minBytesPerSecond', 'maxBytesPerSecond', 'fallbackBytesPerSecond'):
        assert rate[key] == 2*1024**2
    assert after['load']['mode'] == 'CONSTANT'
    assert after['load']['schedule'] == [{'duration': '180s', 'requestsPerSecond': 20}]
    assert after['load']['messageSizeBytes'] == before['load']['messageSizeBytes']


@pytest.mark.parametrize('case', ['rate-up-down', 'stale', 'source-restart', 'conflict', 'legacy', 'ui'])
@pytest.mark.parametrize('revision', ['r1', 'r2'])
def test_c_revision_does_not_change_other_cases(tmp_path, capsys, case, revision):
    assert render(tmp_path, capsys, case, revision) == render(tmp_path, capsys, case)


def test_unknown_c_revision_is_rejected(tmp_path, capsys):
    with pytest.raises(SystemExit) as error:
        render(tmp_path, capsys, 'draining', 'r3')
    assert error.value.code == 2
