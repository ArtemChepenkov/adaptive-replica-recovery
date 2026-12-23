"""Versioned functional input for source integrity; no policy/checker changes."""
import importlib.util
import json
from pathlib import Path
import pytest

@pytest.fixture
def collector():
    path = Path(__file__).with_name('coordinated-collect.py')
    spec = importlib.util.spec_from_file_location('source_integrity_collector', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module

def render(collector, tmp_path, capsys, case, revision):
    output = collector.ROOT/'results'/('offline-source-'+tmp_path.name)
    assert collector.main(['render', '--case', case, '--output', str(output), '--source-revision', revision]) == 0
    return json.loads(capsys.readouterr().out)

@pytest.mark.parametrize('case', ['stale', 'source-lost'])
def test_source_input_changes_only_name_and_offered_schedule(collector, tmp_path, capsys, case):
    before = render(collector, tmp_path, capsys, case, 'original')
    after = render(collector, tmp_path, capsys, case, 'r1')
    assert after['name'] == before['name']+'-source-r1'
    assert after['load']['mode'] == 'CONSTANT'
    assert after['load']['schedule'] == [{'duration': '180s', 'requestsPerSecond': 20}]
    after['name'] = before['name']
    after['load']['mode'] = before['load']['mode']
    after['load']['schedule'] = before['load']['schedule']
    assert after == before

@pytest.mark.parametrize('case', ['rate-up-down','concurrency-up-down','draining','source-restart','conflict','partial-apply','stop-restart','legacy','ui'])
def test_source_revision_cannot_change_other_cases(collector, tmp_path, capsys, case):
    assert render(collector, tmp_path, capsys, case, 'r1') == render(collector, tmp_path, capsys, case, 'original')

def test_offline_plan_records_source_revision(collector, tmp_path, capsys):
    output = collector.ROOT/'results'/('offline-source-'+tmp_path.name)
    assert collector.main(['plan','--case','source-lost','--output',str(output),'--source-revision','r1']) == 0
    assert json.loads(capsys.readouterr().out)['sourceRevision'] == 'r1'
