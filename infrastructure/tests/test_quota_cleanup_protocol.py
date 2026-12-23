"""Cleanup keeps the structured lab protocol when it also restores client quotas."""
import importlib.util
import json
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("quota_cleanup_protocol", ROOT / "infrastructure/scripts/client-quota-policy.py")
policy = importlib.util.module_from_spec(spec)
spec.loader.exec_module(policy)


@pytest.fixture
def invoke(monkeypatch, tmp_path, capsys):
    state = tmp_path / "quotas.json"
    state.write_text("{}")
    monkeypatch.setenv("COMPOSE_PROJECT_NAME", "task14-protocol")
    monkeypatch.setattr(policy, "state_path", lambda project: state)
    monkeypatch.setattr(policy, "QuotaLab", lambda: object())

    def run(operation="cleanup", phase="reassignments", complete=True, raw=None):
        resource = {"success": True, "unsupported": False, "errors": [], "details": {"reassignments": "none"}}
        monkeypatch.setattr(policy.subprocess, "run", lambda *a, **k: SimpleNamespace(
            returncode=0, stdout=json.dumps(resource) if raw is None else raw, stderr=""))
        monkeypatch.setattr(policy, "QuotaPolicy", lambda *a: SimpleNamespace(
            restore=lambda: {"complete": complete, "status": "RESTORED" if complete else "OWNERSHIP_LOST"}))
        monkeypatch.setattr(sys, "argv", ["client-quota-policy.py", operation, "--phase", phase])
        status = 0
        try:
            policy.main()
        except SystemExit as error:
            status = error.code
        return status, json.loads(capsys.readouterr().out)

    return run


def test_cleanup_preserves_lab_result_and_reports_quota_restore(invoke):
    status, result = invoke()
    assert status == 0
    assert result["success"] is True
    assert result["errors"] == []
    assert result["details"]["reassignments"] == "none"
    assert result["details"]["clientQuotas"]["complete"] is True


def test_incomplete_restore_returns_failed_lab_result(invoke):
    status, result = invoke(complete=False)
    assert status == 1
    assert result["success"] is False
    assert result["errors"]
    assert result["details"]["clientQuotas"]["status"] == "OWNERSHIP_LOST"


def test_unrelated_cleanup_phase_keeps_original_protocol(invoke):
    status, result = invoke(phase="health")
    assert status == 0
    assert result == {"success": True, "unsupported": False, "errors": [], "details": {"reassignments": "none"}}


def test_direct_restore_keeps_quota_protocol(invoke):
    status, result = invoke(operation="restore")
    assert status == 0
    assert result == {"complete": True, "status": "RESTORED"}


def test_cleanup_rejects_malformed_resource_result(invoke):
    with pytest.raises((ValueError, RuntimeError)):
        invoke(raw='{"complete": true}')
