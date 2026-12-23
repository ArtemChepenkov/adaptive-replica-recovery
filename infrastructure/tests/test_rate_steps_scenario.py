"""Explicit technical inputs excite the rate loop without changing its policy or SLO."""
import importlib.util
import hashlib
import json
from pathlib import Path

import pytest

spec = importlib.util.spec_from_file_location('rate_steps_collector', Path(__file__).with_name('coordinated-collect.py'))
collector = importlib.util.module_from_spec(spec)
spec.loader.exec_module(collector)


def render(tmp_path, capsys, case='rate-up-down', revision=None):
    args = ['render', '--case', case, '--output', str(collector.ROOT/'results'/('offline-rate-'+tmp_path.name))]
    if revision:
        args += ['--rate-revision', revision]
    assert collector.main(args) == 0
    return json.loads(capsys.readouterr().out)


def test_r3_exercises_a_later_measured_resource_change_without_altering_controller(tmp_path, capsys):
    before = render(tmp_path, capsys)
    after = render(tmp_path, capsys, revision='r3')
    assert after['name'] == 'coordinated-acceptance-rate-steps-r3'
    assert after['slo'] == before['slo']
    assert after['recovery'] == before['recovery']
    assert after['measurement'] == before['measurement']
    assert after['load']['schedule'] == [
        {'duration': '60s', 'requestsPerSecond': 100},
        {'duration': '60s', 'requestsPerSecond': 1000},
        {'duration': '60s', 'requestsPerSecond': 100}]
    assert after['resources'] == {'profile': 'normal', 'schedule': [
        {'at': '70s', 'profile': 'v2-network-only'}, {'at': '120s', 'profile': 'normal'}]}


def test_explicit_r2_reproduces_the_original_input(tmp_path, capsys):
    assert render(tmp_path, capsys, revision='r2') == render(tmp_path, capsys)


def test_rate_revision_does_not_change_other_cases(tmp_path, capsys):
    assert render(tmp_path, capsys, case='stale', revision='r3') == render(tmp_path, capsys, case='stale')


def test_unsupported_revision_is_rejected(tmp_path, capsys):
    with pytest.raises(SystemExit) as error:
        render(tmp_path, capsys, revision='r4')
    assert error.value.code == 2


def test_calibration_raw_files_are_hashed_without_becoming_a_real_experiment(tmp_path):
    raw = tmp_path/'network-calibration'
    raw.mkdir()
    for name in ('receiver.json', 'admission-snapshot.json'):
        (raw/name).write_text('{"sample": 20}', encoding='utf-8')
    evidence = collector.collect('rate-up-down', tmp_path)
    found = {row['path']: row['sha256'] for row in evidence['rawSources']}
    for path in raw.iterdir():
        assert found['network-calibration/'+path.name] == hashlib.sha256(path.read_bytes()).hexdigest()
    assert evidence['environment'] == 'UNAVAILABLE'
