"""The checker must distinguish requested settings, confirmed writes and observed effect."""
from importlib.machinery import SourceFileLoader
from pathlib import Path
import hashlib
import json
import subprocess
import sys
import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def checker():
    return SourceFileLoader("coordinated_check", str(ROOT / "infrastructure/tests/coordinated-check.py")).load_module()


def action(generation, before, target, coordinate="RATE"):
    return {"executionId": "execution", "actionGeneration": generation, "coordinate": coordinate,
            "before": {"rateBytesPerSecond": before, "concurrency": 2},
            "target": {"rateBytesPerSecond": target, "concurrency": 2}, "status": "CONFIRMED",
            "confirmedElapsedNanos": generation * 10_000_000_000}


def test_requested_does_not_prove_applied(checker):
    result = checker.check_case("rate-up-down", {"decisions": [{"targetR": 2097152}], "confirmed": [], "starts": []})
    assert result["passed"] is False


def rate_evidence():
    return {"schemaVersion": 2, "case": "rate-up-down", "environment": "REAL_KAFKA",
            "executionId": "execution", "actions": [action(1, 1, 2), action(2, 2, 1)],
            "readbacks": [{"actionGeneration": generation, "executionId": "execution", "verified": True,
                           "rateBytesPerSecond": rate, "concurrency": 2, "brokerIds": [1, 2]}
                          for generation, rate in [(1, 2), (2, 1)]],
            "effects": [{"actionGeneration": generation, "executionId": "execution", "measured": True,
                         "kind": "NET_PROGRESS_CHANGE", "beforeValue": 10, "afterValue": 20,
                         "beforeTaskGroupId": "tasks", "afterTaskGroupId": "tasks",
                         "beforeObservedElapsedNanos": generation * 10_000_000_000 - 1,
                         "observedElapsedNanos": generation * 10_000_000_000 + 1,
                         "clockDomain": "CC"} for generation in [1, 2]],
            "cleanup": {"attempts": [{"verified": True}, {"verified": True}], "foreignChangesPreserved": True},
            "controllerCleanup": {"verified": True, "executionId": "execution", "phase": "STOPPED",
                "resetsCompletedElapsedNanos": 10, "observedElapsedNanos": 11, "cleanupCompletedElapsedNanos": 12}}


@pytest.mark.parametrize("bad", ["missing", "foreign-execution", "error", "stopping", "before-resets", "after-cleanup-end", "unverified"])
def test_real_v2_cleanup_requires_its_own_stopped_controller_after_both_resets(checker, bad):
    evidence = rate_evidence()
    evidence["controllerCleanup"] = {"verified": True, "executionId": "execution", "phase": "STOPPED",
        "resetsCompletedElapsedNanos": 10, "observedElapsedNanos": 11, "cleanupCompletedElapsedNanos": 12}
    assert checker.check_case("rate-up-down", evidence)["passed"]
    current = evidence["controllerCleanup"]
    if bad == "missing": evidence.pop("controllerCleanup")
    if bad == "foreign-execution": current["executionId"] = "old-execution"
    if bad == "error": current["phase"] = "CONTROL_ERROR"
    if bad == "stopping": current["phase"] = "STOPPING"
    if bad == "before-resets": current["observedElapsedNanos"] = 9
    if bad == "after-cleanup-end": current["observedElapsedNanos"] = 13
    if bad == "unverified": current["verified"] = False
    assert "CONTROLLER_CLEANUP_UNVERIFIED" in checker.check_case("rate-up-down", evidence)["reasons"]


def concurrency_evidence(case="concurrency-up-down"):
    evidence = rate_evidence()
    evidence.update(case=case, admissionLedgerComplete=True, activeTasksAborted=False, naturalDrainObserved=True)
    evidence["actions"] = []
    evidence["readbacks"] = []
    evidence["concurrencyProgress"] = []
    for generation, before, target in [(1, 1, 2), (2, 2, 1)]:
        row = action(generation, 1, 1, "CONCURRENCY")
        row["before"]["concurrency"], row["target"]["concurrency"] = before, target
        evidence["actions"].append(row)
        evidence["readbacks"].append({"executionId": "execution", "actionGeneration": generation,
            "verified": True, "rateBytesPerSecond": 1, "concurrency": target, "brokerIds": [1, 2]})
        evidence["concurrencyProgress"].append({"executionId": "execution", "actionGeneration": generation,
            "measured": True, "clockDomain": "CC", "taskGroupId": "tasks", "applied": row["target"],
            "intervalStartElapsedNanos": row["confirmedElapsedNanos"],
            "observedElapsedNanos": row["confirmedElapsedNanos"] + 1, "netBytesPerSecond": 10})
    evidence["starts"] = [{"taskId": "b", "activeBefore": 1, "appliedConcurrency": 2,
                            "afterConfirmedIncrease": True}]
    evidence["admissionSamples"] = [
        {"activeMovements": 2, "appliedConcurrency": 1, "activeTaskIds": ["a", "b"]},
        {"activeMovements": 1, "appliedConcurrency": 1, "activeTaskIds": ["a"]},
        {"activeMovements": 0, "appliedConcurrency": 1, "activeTaskIds": []}]
    return evidence


@pytest.mark.parametrize("case", ["concurrency-up-down", "draining"])
@pytest.mark.parametrize("bad", ["unsafe-start", "aborted", "unknown-abort", "missing-identities", "new-task-during-drain"])
def test_all_concurrency_cases_enforce_admission_and_natural_completion(checker, case, bad):
    evidence = concurrency_evidence(case)
    assert checker.check_case(case, evidence)["passed"]
    if bad == "unsafe-start": evidence["starts"][0].update(activeBefore=9, appliedConcurrency=1)
    if bad == "aborted": evidence["activeTasksAborted"] = True
    if bad == "unknown-abort": evidence.pop("activeTasksAborted")
    if bad == "missing-identities": evidence["admissionSamples"][0].pop("activeTaskIds")
    if bad == "new-task-during-drain":
        evidence["admissionSamples"].insert(1, {"activeMovements": 2, "appliedConcurrency": 1, "activeTaskIds": ["a", "new"]})
    assert not checker.check_case(case, evidence)["passed"]


@pytest.mark.parametrize("case", ["concurrency-up-down", "draining"])
@pytest.mark.parametrize("bad", ["missing", "foreign-execution", "foreign-generation", "source-clock", "straddles", "nonfinite", "unmeasured", "wrong-limits"])
def test_concurrency_requires_actual_progress_after_its_own_confirmation(checker, case, bad):
    evidence = concurrency_evidence(case)
    row = evidence["concurrencyProgress"][-1]
    if bad == "missing": evidence["concurrencyProgress"] = []
    if bad == "foreign-execution": row["executionId"] = "other"
    if bad == "foreign-generation": row["actionGeneration"] = 999
    if bad == "source-clock": row["clockDomain"] = "SOURCE"
    if bad == "straddles": row["intervalStartElapsedNanos"] -= 1
    if bad == "nonfinite": row["netBytesPerSecond"] = float("nan")
    if bad == "unmeasured": row["measured"] = False
    if bad == "wrong-limits": row["applied"] = {"rateBytesPerSecond": 1, "concurrency": 9}
    assert not checker.check_case(case, evidence)["passed"]


def test_draining_requires_confirmed_decrease_and_readback(checker):
    evidence = concurrency_evidence("draining")
    evidence["actions"] = []
    assert not checker.check_case("draining", evidence)["passed"]
    evidence = concurrency_evidence("draining")
    evidence["readbacks"] = []
    assert not checker.check_case("draining", evidence)["passed"]


def test_separate_natural_draining_episodes_may_have_different_tasks(checker):
    evidence = concurrency_evidence()
    evidence["admissionSamples"] += [
        {"activeMovements": 2, "appliedConcurrency": 1, "activeTaskIds": ["c", "d"]},
        {"activeMovements": 0, "appliedConcurrency": 1, "activeTaskIds": []}]
    assert checker.check_case("concurrency-up-down", evidence)["passed"]


def test_requires_readback_and_independently_observed_effect(checker):
    evidence = rate_evidence()
    assert checker.check_case("rate-up-down", evidence)["passed"] is True
    evidence["effects"] = []
    assert checker.check_case("rate-up-down", evidence)["passed"] is False
    evidence = rate_evidence()
    evidence["readbacks"][0]["rateBytesPerSecond"] = 1
    assert checker.check_case("rate-up-down", evidence)["passed"] is False


def test_effect_with_incompatible_task_group_or_clock_is_not_evidence(checker):
    for field, value in [("afterTaskGroupId", "different"), ("clockDomain", "SOURCE"), ("measured", False)]:
        evidence = rate_evidence()
        evidence["effects"][0][field] = value
        assert checker.check_case("rate-up-down", evidence)["passed"] is False


def test_start_while_draining_is_a_failure_even_if_recovery_finishes(checker):
    evidence = concurrency_evidence("draining")
    evidence["admissionSamples"] = [{"runnerElapsedNanos": 10, "activeMovements": 3, "appliedConcurrency": 1,
                                     "activeTaskIds": ["a", "b", "c"]},
                                    {"runnerElapsedNanos": 20, "activeMovements": 3, "appliedConcurrency": 1,
                                     "activeTaskIds": ["a", "b", "d"]}]
    evidence["starts"] = [{"runnerElapsedNanos": 15, "taskId": "d", "activeBefore": 2, "appliedConcurrency": 1}]
    assert checker.check_case("draining", evidence)["passed"] is False
    evidence["starts"] = []
    evidence["admissionSamples"][1].update(activeMovements=1, activeTaskIds=["a"])
    assert checker.check_case("draining", evidence)["passed"] is True
    evidence["admissionLedgerComplete"] = False
    assert checker.check_case("draining", evidence)["passed"] is False


def test_missing_cleanup_is_not_a_pass(checker):
    evidence = rate_evidence()
    evidence["cleanup"]["attempts"].pop()
    assert checker.check_case("rate-up-down", evidence)["passed"] is False


def test_fake_partial_apply_is_never_labelled_a_real_kafka_test(checker):
    evidence = rate_evidence()
    evidence.update(case="partial-apply", environment="FAKE_BACKEND", partialApplyObserved=True,
                    confirmedUnifiedLimits=False, secondWriteWhilePending=False, blockedUntilCleanup=True)
    result = checker.check_case("partial-apply", evidence)
    assert result["passed"] is True
    assert result["coverage"] == "FAKE_BACKEND"
    evidence["environment"] = "REAL_KAFKA"
    assert checker.check_case("partial-apply", evidence)["passed"] is False


def test_invalid_case_is_rejected(checker):
    with pytest.raises(ValueError):
        checker.check_case("made-up", rate_evidence())


def test_cli_separates_failed_assertion_from_incomplete_or_modified_files(tmp_path):
    script = ROOT / "infrastructure/tests/coordinated-check.py"
    command = [sys.executable, str(script), "--case", "rate-up-down", "--evidence", str(tmp_path)]
    assert subprocess.run(command, capture_output=True).returncode == 2
    raw = tmp_path / "raw.json"
    raw.write_text("{}", encoding="utf-8")
    evidence = rate_evidence()
    evidence["rawSources"] = [{"path": raw.name, "sha256": hashlib.sha256(raw.read_bytes()).hexdigest()}]
    path = tmp_path / "evidence.json"
    path.write_text(json.dumps(evidence), encoding="utf-8")
    assert subprocess.run(command, capture_output=True).returncode == 0
    evidence["effects"] = []
    path.write_text(json.dumps(evidence), encoding="utf-8")
    assert subprocess.run(command, capture_output=True).returncode == 1
    raw.write_text("changed", encoding="utf-8")
    assert subprocess.run(command, capture_output=True).returncode == 2


def test_stop_restart_requires_both_physical_sequence_and_qualified_component_proof(checker):
    evidence = rate_evidence()
    evidence.update(case="stop-restart", physicalStopObserved=True, nextExecutionStartedAfterCleanup=True,
                    nextExecutionCleanupVerified=True)
    assert not checker.check_case("stop-restart", evidence)["passed"]
    evidence["deterministicLifecycleProof"] = {
        "schemaVersion": 1, "provenance": "DETERMINISTIC_COMPONENT_TESTS", "verified": True,
        "verification": {"sourceHashesMatch": True, "reportsPassed": True},
        "claims": {"stoppedDuringPendingIo": True, "lateWritesAfterStop": 0, "oldCallbackFenced": True, "workersStopped": True}}
    result = checker.check_case("stop-restart", evidence)
    assert result["passed"]
    assert result["coverage"] == "REAL_KAFKA+DETERMINISTIC_COMPONENT_TESTS"
    evidence["nextExecutionStartedAfterCleanup"] = False
    assert not checker.check_case("stop-restart", evidence)["passed"]


def test_source_loss_is_mandatory_and_distinct_from_cached_http200(checker):
    evidence = rate_evidence()
    evidence.update(case="source-lost", lostSourceHttpFailureObserved=True, growthWhileSourceLost=False,
        fallbackReadbackVerified=True, sourceLossDurationNanos=10, maxSnapshotAgeNanos=6,
        freshEpochsBeforeGrowth=2, measurementSourceContinuous=True, sourceLossExperimentCompleted=True)
    assert checker.check_case("source-lost", evidence)["passed"]
    for key in ("lostSourceHttpFailureObserved", "fallbackReadbackVerified", "measurementSourceContinuous", "sourceLossExperimentCompleted"):
        broken = evidence.copy(); broken.pop(key)
        assert not checker.check_case("source-lost", broken)["passed"]
    for key, value in [("growthWhileSourceLost", True), ("freshEpochsBeforeGrowth", 1), ("sourceLossDurationNanos", 6)]:
        broken = dict(evidence, **{key: value})
        assert not checker.check_case("source-lost", broken)["passed"]
    evidence.pop("lostSourceHttpFailureObserved")
    evidence["cachedHttp200Observed"] = True
    assert not checker.check_case("source-lost", evidence)["passed"]


def test_source_restart_requires_actual_process_change_and_early_failed_horizon(checker):
    evidence = rate_evidence()
    evidence.update(case="source-restart", sourceRestartProcessChanged=True, sourceBeforeRestartKnown=True,
        sourceUnavailableAfterRestart=True, restartFailedClosed=True, restartHorizonPreserved=True,
        restartSourcesNotMixed=True, restartFailureReasonObserved=True, watchdogTimedOut=False)
    assert checker.check_case("source-restart", evidence)["passed"]
    for key in ("sourceRestartProcessChanged", "sourceBeforeRestartKnown", "sourceUnavailableAfterRestart",
                "restartFailedClosed", "restartHorizonPreserved", "restartSourcesNotMixed", "restartFailureReasonObserved"):
        broken = evidence.copy(); broken.pop(key)
        assert not checker.check_case("source-restart", broken)["passed"]
    evidence["watchdogTimedOut"] = True
    assert not checker.check_case("source-restart", evidence)["passed"]
