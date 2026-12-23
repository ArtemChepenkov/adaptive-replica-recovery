"""Functional conflict input keeps its original SLO and all safety checks."""
import importlib.util
import json
from pathlib import Path
import pytest

@pytest.fixture
def collector():
    path = Path(__file__).with_name('coordinated-collect.py')
    spec = importlib.util.spec_from_file_location('conflict_collector', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module

def render(collector, tmp_path, capsys, case, revision):
    output = collector.ROOT/'results'/('offline-conflict-'+tmp_path.name)
    assert collector.main(['render','--case',case,'--output',str(output),'--conflict-revision',revision]) == 0
    return json.loads(capsys.readouterr().out)

def test_conflict_input_changes_only_load_and_name(collector, tmp_path, capsys):
    before = render(collector, tmp_path, capsys, 'conflict', 'original')
    after = render(collector, tmp_path, capsys, 'conflict', 'r1')
    assert before['slo']['produceP99Ms'] == after['slo']['produceP99Ms'] == 1
    assert after['name'] == before['name']+'-minimum-r1'
    assert after['load']['mode'] == 'CONSTANT'
    assert after['load']['schedule'] == [{'duration':'180s','requestsPerSecond':20}]
    after['name'] = before['name']
    after['load']['mode'] = before['load']['mode']
    after['load']['schedule'] = before['load']['schedule']
    assert after == before

@pytest.mark.parametrize('case',['rate-up-down','concurrency-up-down','draining','stale','source-lost','source-restart','partial-apply','stop-restart','legacy','ui'])
def test_conflict_revision_cannot_change_other_cases(collector, tmp_path, capsys, case):
    assert render(collector, tmp_path, capsys, case, 'r1') == render(collector, tmp_path, capsys, case, 'original')

def test_offline_plan_records_conflict_revision(collector, tmp_path, capsys):
    output = collector.ROOT/'results'/('offline-conflict-'+tmp_path.name)
    assert collector.main(['plan','--case','conflict','--output',str(output),'--conflict-revision','r1']) == 0
    assert json.loads(capsys.readouterr().out)['conflictRevision'] == 'r1'
