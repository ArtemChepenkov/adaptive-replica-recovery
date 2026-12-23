#!/usr/bin/env python3
"""Conservative technical acceptance. Decisions, read-back and physical observations are distinct."""
import argparse
import importlib.util
import hashlib
import json
import math
import re
from pathlib import Path

_observer_spec = importlib.util.spec_from_file_location('fast_recovery_observer', Path(__file__).with_name('fast_recovery_observer.py'))
_observer = importlib.util.module_from_spec(_observer_spec)
_observer_spec.loader.exec_module(_observer)

CASES = ("rate-up-down", "concurrency-up-down", "draining", "stale", "source-lost", "source-restart", "conflict",
         "partial-apply", "stop-restart", "legacy", "ui")


def _integer(value):
    return type(value) is int and value >= 0


def _limits(value):
    return isinstance(value, dict) and _integer(value.get("rateBytesPerSecond")) \
        and value["rateBytesPerSecond"] > 0 and _integer(value.get("concurrency")) and value["concurrency"] > 0


def _confirmed(evidence, coordinate):
    return [action for action in evidence.get("actions", [])
            if action.get("executionId") == evidence.get("executionId")
            and action.get("coordinate") == coordinate and action.get("status") == "CONFIRMED"
            and _integer(action.get("actionGeneration")) and _integer(action.get("confirmedElapsedNanos"))
            and _limits(action.get("before")) and _limits(action.get("target"))]


def _read_back(evidence, action):
    expected = set(evidence.get("participatingBrokerIds", []))
    return any(row.get("executionId") == action["executionId"]
               and row.get("actionGeneration") == action["actionGeneration"] and row.get("verified") is True
               and bool(row.get("brokerIds")) and expected.issubset(set(row["brokerIds"]))
               and row.get("rateBytesPerSecond") == action["target"]["rateBytesPerSecond"]
               and row.get("concurrency") == action["target"]["concurrency"]
               for row in evidence.get("readbacks", []))


def _rate_effect(evidence, action):
    for row in evidence.get("effects", []):
        if row.get('kind') == 'ACTIVE_REPLICA_BACKLOG_CHANGE':
            if _observer.valid_effect(row, action):
                return True
            continue
        before, after = row.get("beforeValue"), row.get("afterValue")
        if (row.get("executionId") == action["executionId"]
                and row.get("actionGeneration") == action["actionGeneration"] and row.get("measured") is True
                and row.get("kind") == "NET_PROGRESS_CHANGE" and row.get("clockDomain") == "CC"
                and row.get("beforeTaskGroupId") and row.get("beforeTaskGroupId") == row.get("afterTaskGroupId")
                and _integer(row.get("beforeObservedElapsedNanos"))
                and row["beforeObservedElapsedNanos"] < action["confirmedElapsedNanos"]
                and _integer(row.get("observedElapsedNanos")) and row["observedElapsedNanos"] >= action["confirmedElapsedNanos"]
                and type(before) in (int, float) and type(after) in (int, float) and before != after):
            import math
            if math.isfinite(before) and math.isfinite(after):
                return True
    return False


def _concurrency_progress(evidence, action):
    for row in evidence.get("concurrencyProgress", []):
        value = row.get("netBytesPerSecond")
        start, end = row.get("intervalStartElapsedNanos"), row.get("observedElapsedNanos")
        if (row.get("executionId") == action["executionId"]
                and row.get("actionGeneration") == action["actionGeneration"]
                and row.get("measured") is True and row.get("clockDomain") == "CC"
                and row.get("taskGroupId") and row.get("applied") == action["target"]
                and _integer(start) and _integer(end) and action["confirmedElapsedNanos"] <= start < end
                and type(value) in (int, float) and math.isfinite(value) and value >= 0):
            return True
    return False


def _admission_safety(evidence, need):
    need(evidence.get("admissionLedgerComplete") is True, "COMPLETE_ADMISSION_LEDGER_REQUIRED")
    samples, starts = evidence.get("admissionSamples") or [], evidence.get("starts") or []
    valid = bool(samples) and all(_integer(row.get("activeMovements"))
        and _integer(row.get("appliedConcurrency")) and row["appliedConcurrency"] > 0
        and isinstance(row.get("activeTaskIds"), list)
        and len(set(row["activeTaskIds"])) == row["activeMovements"] for row in samples)
    need(valid, "ACTIVE_TASK_IDENTITIES_REQUIRED")
    need(all(_integer(row.get("activeBefore")) and _integer(row.get("appliedConcurrency"))
             and row["activeBefore"] < row["appliedConcurrency"] for row in starts), "TASK_STARTED_WITHOUT_ADMISSION")
    need(evidence.get("activeTasksAborted") is False, "ACTIVE_TASK_ABORT_STATUS_UNVERIFIED")
    need(evidence.get("naturalDrainObserved") is True, "NATURAL_DRAIN_UNOBSERVED")
    if valid:
        original, observed = None, False
        safe = True
        for row in samples:
            if row["activeMovements"] > row["appliedConcurrency"]:
                tasks = set(row["activeTaskIds"])
                if original is None:
                    original = tasks
                safe &= tasks.issubset(original)
                observed = True
            else:
                original = None
        need(observed, "DRAINING_STATE_UNOBSERVED")
        need(safe, "NEW_TASK_WHILE_DRAINING")
        need(samples[-1]["activeMovements"] <= samples[-1]["appliedConcurrency"], "NATURAL_DRAIN_UNOBSERVED")


def _legacy_identities(evidence):
    methods = {"FIXED", "LEGACY_AIMD"}
    results = evidence.get("legacyResults") or []
    mappings = [evidence.get(key) for key in ("executionIds", "experimentIds")]
    return len(results) == 2 and {row.get("method") for row in results} == methods \
        and all(isinstance(mapping, dict) and set(mapping) == methods
                and all(isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9_-]+", value) for value in mapping.values())
                and len(set(mapping.values())) == 2 for mapping in mappings) \
        and all(row.get("identityVerified") is True
                and row.get("executionId") == mappings[0][row["method"]]
                and row.get("experimentId") == mappings[1][row["method"]] for row in results)


def _verify_legacy_sources(evidence, directory):
    """Bind each method to its own archived Runner response and task event."""
    if not _legacy_identities(evidence):
        raise ValueError("distinct legacy experiment/execution identities required")
    hashed = {row["path"] for row in evidence.get("rawSources", [])}
    for row in evidence["legacyResults"]:
        method = row["method"]
        documents = {}
        for name in ("accepted.json", "experiment.json", "legacy-result.json", "events.log"):
            relative = method + "/" + name
            file = directory / relative
            if relative not in hashed or file.is_symlink() or not file.resolve().is_relative_to(directory.resolve()):
                raise ValueError("owned hashed legacy identity artifacts required")
            documents[name] = file.read_text(encoding="utf-8")
        accepted = json.loads(documents["accepted.json"])
        experiment = json.loads(documents["experiment.json"])
        report = json.loads(documents["legacy-result.json"])
        tasks = [event.get("message", "") for event in
                 (json.loads(line) for line in documents["events.log"].splitlines() if line.strip())]
        tasks = [message for message in tasks if message.startswith("RECOVERY_TASK ")]
        if (accepted.get("id") != row["experimentId"] or experiment.get("id") != row["experimentId"]
                or report.get("experimentId") != row["experimentId"]
                or tasks != ["RECOVERY_TASK " + row["executionId"]]):
            raise ValueError("legacy identity does not match that method's own run artifacts")


def _verify_independent_sources(evidence, directory):
    effects = [e for e in evidence.get('effects', []) if e.get('kind') == 'ACTIVE_REPLICA_BACKLOG_CHANGE']
    readbacks = [r for r in evidence.get('readbacks', []) if r.get('provenance') == _observer.PROVENANCE]
    if not effects and not readbacks and 'independentObserver' not in evidence:
        return
    hashed = {row['path'] for row in evidence.get('rawSources', [])}
    if not {_observer.RAW_FILE, 'observer-summary.json'}.issubset(hashed):
        raise ValueError('hashed independent observer sources required')
    raw = [json.loads(line) for line in (directory/_observer.RAW_FILE).read_text().splitlines() if line.strip()]
    clock = (evidence.get('executionContext') or {}).get('observerClockId')
    execution = evidence.get('executionId')
    slow = directory/'control-samples.jsonl'
    controls = []
    if slow.exists():
        if 'control-samples.jsonl' not in hashed:
            raise ValueError('hashed control history required')
        controls = [json.loads(line) for line in slow.read_text().splitlines() if line.strip()]
    controls.extend(_observer.control_rows(raw, execution, clock))
    source_actions, generations = {}, set()
    for frame in controls:
        control = (frame.get('body') or {}).get('coordinatedControl') or {}
        action = control.get('lastAction') or {}
        if control.get('executionId') == execution and action:
            generation = action.get('actionGeneration')
            if not _integer(generation) or generation < 1:
                raise ValueError('invalid action generation in raw control history')
            generations.add(generation)
            if action.get('status') == 'CONFIRMED':
                source_actions[(action.get('executionId'), generation)] = action
    if generations and generations != set(range(1, max(generations)+1)):
        raise ValueError('unobserved action generation in raw control history')
    confirmed = [a for a in evidence.get('actions', []) if a.get('status') == 'CONFIRMED']
    declared = {(a.get('executionId'), a.get('actionGeneration')): a for a in confirmed}
    if len(declared) != len(confirmed) or declared != source_actions:
        raise ValueError('confirmed action set does not match the complete raw control history')
    result = _observer.observations(raw, evidence.get('actions', []), evidence.get('executionId'), clock)
    receipt = json.loads((directory/'observer-summary.json').read_text())
    if effects != result['effects'] or readbacks != result['readbacks'] \
            or evidence.get('independentObserver') != _observer.observer_status(raw, result, receipt, clock):
        raise ValueError('independent observer proof does not match its raw measurements')


def check_case(case: str, evidence: dict) -> dict:
    if case not in CASES:
        raise ValueError(f"unsupported acceptance case: {case}")
    if not isinstance(evidence, dict):
        raise ValueError("evidence must be an object")
    reasons, facts = [], {}

    def need(condition, reason):
        if not condition:
            reasons.append(reason)

    coverage = evidence.get("environment", "UNAVAILABLE")
    need(evidence.get("schemaVersion") == 2, "SCHEMA2_EVIDENCE_REQUIRED")
    need(evidence.get("case") == case, "CASE_IDENTITY_MISMATCH")
    need(coverage in ("REAL_KAFKA", "FAKE_BACKEND"), "ENVIRONMENT_UNAVAILABLE")
    need(coverage == ("FAKE_BACKEND" if case == "partial-apply" else "REAL_KAFKA"), "WRONG_EVIDENCE_KIND")
    cleanup = evidence.get("cleanup") or {}
    attempts = cleanup.get("attempts") or []
    need(len(attempts) >= 2 and all(attempt.get("verified") is True for attempt in attempts[-2:]), "CLEANUP_NOT_VERIFIED_TWICE")
    need(cleanup.get("foreignChangesPreserved") is True, "CONFIG_RESTORATION_UNVERIFIED")
    if coverage == 'REAL_KAFKA' and case != 'legacy':
        stopped = evidence.get('controllerCleanup') or {}
        resets, observed, completed = (stopped.get(key) for key in (
            'resetsCompletedElapsedNanos', 'observedElapsedNanos', 'cleanupCompletedElapsedNanos'))
        need(stopped.get('verified') is True and bool(evidence.get('executionId'))
             and stopped.get('executionId') == evidence['executionId'] and stopped.get('phase') == 'STOPPED'
             and all(_integer(value) for value in (resets, observed, completed))
             and resets < observed <= completed, 'CONTROLLER_CLEANUP_UNVERIFIED')
    if case in ("concurrency-up-down", "draining"):
        _admission_safety(evidence, need)

    if case in ("rate-up-down", "concurrency-up-down"):
        if 'independentObserver' in evidence:
            need(evidence['independentObserver'].get('healthy') is True, 'INDEPENDENT_OBSERVER_INCOMPLETE')
        coordinate = "RATE" if case == "rate-up-down" else "CONCURRENCY"
        field = "rateBytesPerSecond" if coordinate == "RATE" else "concurrency"
        actions = _confirmed(evidence, coordinate)
        signs = {1 if row["target"][field] > row["before"][field] else -1
                 for row in actions if row["target"][field] != row["before"][field]}
        facts["confirmedChanges"] = len(actions)
        need(signs == {-1, 1}, "BOTH_CONFIRMED_DIRECTIONS_REQUIRED")
        need(bool(actions) and all(_read_back(evidence, action) for action in actions), "KAFKA_READBACK_MISSING_OR_MISMATCHED")
        if coordinate == "RATE":
            need(bool(actions) and all(_rate_effect(evidence, action) for action in actions), "PHYSICAL_RATE_EFFECT_UNOBSERVED")
        else:
            starts = evidence.get("starts") or []
            need(any(row.get("afterConfirmedIncrease") is True and row.get("taskId") for row in starts), "NEW_TASK_AFTER_INCREASE_UNOBSERVED")
            need(bool(actions) and all(_concurrency_progress(evidence, action) for action in actions), "MEASURED_CONCURRENCY_PROGRESS_UNOBSERVED")
    elif case == "draining":
        decreases = [action for action in _confirmed(evidence, "CONCURRENCY")
                     if action["target"]["concurrency"] < action["before"]["concurrency"]]
        need(bool(decreases), "CONFIRMED_CONCURRENCY_DECREASE_REQUIRED")
        need(bool(decreases) and all(_read_back(evidence, action) for action in decreases), "KAFKA_READBACK_MISSING_OR_MISMATCHED")
        need(bool(decreases) and all(_concurrency_progress(evidence, action) for action in decreases), "MEASURED_CONCURRENCY_PROGRESS_UNOBSERVED")
    elif case == "stale":
        need(evidence.get("cachedHttp200Observed") is True, "CACHED_HTTP200_NOT_TESTED")
        need(evidence.get("growthOnDuplicate") is False, "DUPLICATE_SNAPSHOT_MUST_NOT_AUTHORIZE_GROWTH")
        need(evidence.get("fallbackReadbackVerified") is True, "STALE_FALLBACK_NOT_APPLIED")
        age, threshold = evidence.get("staleAgeNanos"), evidence.get("maxSnapshotAgeNanos")
        need(_integer(age) and _integer(threshold) and age > threshold, "STALE_THRESHOLD_UNPROVEN")
        need(evidence.get("freshEpochsBeforeGrowth", 0) >= 2, "RECOVERY_WITHOUT_TWO_FRESH_EPOCHS")
        need(evidence.get("measurementSourceContinuous") is True, "MEASUREMENT_PATH_WAS_INTERRUPTED")
    elif case == "source-lost":
        need(evidence.get("lostSourceHttpFailureObserved") is True, "SOURCE_LINK_FAILURE_NOT_TESTED")
        age, threshold = evidence.get("sourceLossDurationNanos"), evidence.get("maxSnapshotAgeNanos")
        need(_integer(age) and _integer(threshold) and age > threshold, "SOURCE_LOSS_THRESHOLD_UNPROVEN")
        need(evidence.get("growthWhileSourceLost") is False, "SOURCE_LOSS_AUTHORIZED_GROWTH")
        need(evidence.get("fallbackReadbackVerified") is True, "STALE_FALLBACK_NOT_APPLIED")
        need(evidence.get("measurementSourceContinuous") is True, "MEASUREMENT_PATH_WAS_INTERRUPTED")
        need(evidence.get("freshEpochsBeforeGrowth", 0) >= 2, "RECOVERY_WITHOUT_TWO_FRESH_EPOCHS")
        need(evidence.get("sourceLossExperimentCompleted") is True, "SOURCE_LOSS_RECOVERY_EXPERIMENT_INCOMPLETE")
    elif case == "source-restart":
        for key, reason in (("sourceRestartProcessChanged", "ACTUAL_GENERATOR_RESTART_UNPROVEN"),
                ("sourceBeforeRestartKnown", "ORIGINAL_SOURCE_IDENTITY_UNPROVEN"),
                ("sourceUnavailableAfterRestart", "RESTARTED_SOURCE_UNAVAILABLE_STATE_UNPROVEN"),
                ("restartFailedClosed", "RESTART_DID_NOT_FAIL_CLOSED_BEFORE_HORIZON"),
                ("restartHorizonPreserved", "RESTART_REWROTE_MEASUREMENT_HORIZON"),
                ("restartSourcesNotMixed", "RESTART_MIXED_SOURCE_OBSERVATIONS"),
                ("restartFailureReasonObserved", "RESTART_SOURCE_FAILURE_REASON_UNOBSERVED")):
            need(evidence.get(key) is True, reason)
        need(evidence.get("watchdogTimedOut") is False, "RESTART_WATCHDOG_NOT_A_SUCCESS")
    elif case == "conflict":
        sample = evidence.get("conflictSample") or {}
        need(sample.get("phase") == "CONSTRAINT_CONFLICT", "CONFLICT_PHASE_UNOBSERVED")
        need(_integer(sample.get("minRate")) and sample.get("appliedRate") == sample["minRate"] and sample["minRate"] > 0,
             "RATE_NOT_AT_CONFIRMED_POSITIVE_MINIMUM")
        need(_integer(sample.get("minConcurrency")) and sample.get("appliedConcurrency") == sample["minConcurrency"]
             and sample["minConcurrency"] >= 1 and _integer(sample.get("activeMovements"))
             and sample["activeMovements"] <= sample["minConcurrency"], "CONCURRENCY_NOT_AT_ACTUAL_MINIMUM")
        need(sample.get("sloViolated") is True, "SLO_VIOLATION_UNOBSERVED")
        need(evidence.get("zeroThrottleApplied") is False, "RECOVERY_WAS_NOT_KEPT_POSITIVE")
    elif case == "partial-apply":
        need(evidence.get("partialApplyObserved") is True, "PARTIAL_APPLY_NOT_TESTED")
        need(evidence.get("confirmedUnifiedLimits") is False, "PARTIAL_WRITE_REPORTED_CONFIRMED")
        need(evidence.get("secondWriteWhilePending") is False, "CONCURRENT_CONFIG_WRITES")
        need(evidence.get("blockedUntilCleanup") is True, "UNVERIFIED_CLEANUP_DID_NOT_BLOCK_RESTART")
    elif case == "stop-restart":
        proof = evidence.get("deterministicLifecycleProof") or {}
        verification = proof.get("verification") or {}
        verified = proof.get("schemaVersion") == 1 and proof.get("verified") is True \
            and proof.get("provenance") == "DETERMINISTIC_COMPONENT_TESTS" \
            and verification.get("sourceHashesMatch") is True and verification.get("reportsPassed") is True
        claims = proof.get("claims") if verified else {}
        claims = claims or {}
        need(verified, "VERIFIED_DETERMINISTIC_LIFECYCLE_PROOF_REQUIRED")
        need(claims.get("stoppedDuringPendingIo") is True, "STOP_DURING_IO_UNTESTED")
        need(claims.get("lateWritesAfterStop") == 0, "LATE_WRITES_AFTER_STOP_UNVERIFIED")
        need(claims.get("oldCallbackFenced") is True, "OLD_EXECUTION_CALLBACK_UNFENCED")
        need(claims.get("workersStopped") is True, "OWNED_COMPONENT_WORKERS_NOT_VERIFIED_STOPPED")
        need(evidence.get("physicalStopObserved") is True, "PHYSICAL_STOP_UNOBSERVED")
        need(evidence.get("nextExecutionStartedAfterCleanup") is True, "RESTART_WITHOUT_CONFIRMED_CLEANUP")
        need(evidence.get('nextExecutionCleanupVerified') is True, 'NEXT_EXECUTION_CLEANUP_UNVERIFIED')
        if verified:
            coverage = "REAL_KAFKA+DETERMINISTIC_COMPONENT_TESTS"
            facts["lifecycleAssuranceScope"] = "OWNED_COMPONENT_THREADS_AND_INJECTED_IO_NOT_PHYSICAL_LAB_THREADS"
    elif case == "legacy":
        results = evidence.get("legacyResults") or []
        need({row.get("method") for row in results if row.get("schemaVersion") == 1 and row.get("passed") is True}
             >= {"FIXED", "LEGACY_AIMD"}, "BOTH_SCHEMA1_SMOKES_REQUIRED")
        need(evidence.get("v2OwnerAcquired") is False, "LEGACY_SILENTLY_USED_V2")
        need(_legacy_identities(evidence), "LEGACY_RUN_IDENTITIES_UNVERIFIED")
        need(all(len((row.get("cleanup") or {}).get("attempts", [])) >= 2
                 and all(attempt.get("verified") is True for attempt in row["cleanup"]["attempts"][-2:])
                 and row["cleanup"].get("foreignChangesPreserved") is True for row in results),
             "LEGACY_RUN_CLEANUP_UNVERIFIED")
    elif case == "ui":
        need(evidence.get("browserFlowPassed") is True, "BROWSER_FLOW_UNVERIFIED")
        need(bool(evidence.get("uiControlHash")) and evidence.get("uiControlHash") == evidence.get("cliControlHash"), "UI_CLI_INPUT_MISMATCH")
        need(evidence.get("sameExperimentId") is True, "BROWSER_DID_NOT_OBSERVE_SAME_EXPERIMENT")
        need(evidence.get("unknownShownAsZero") is False, "UNKNOWN_WAS_RENDERED_AS_ZERO")
    return {"schemaVersion": 2, "case": case, "passed": not reasons, "reasons": reasons,
            "coverage": coverage, "facts": facts,
            "interpretation": "TECHNICAL_BEHAVIOUR_ONLY_NOT_A_COMPARATIVE_PERFORMANCE_CLAIM"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=CASES, required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    args = parser.parse_args()
    try:
        path = args.evidence / "evidence.json" if args.evidence.is_dir() else args.evidence
        evidence = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(evidence, dict) or evidence.get("schemaVersion") != 2 or evidence.get("case") != args.case:
            raise ValueError("compatible schemaVersion/case evidence required")
        if evidence.get("environment") not in ("REAL_KAFKA", "FAKE_BACKEND") \
                or not isinstance(evidence.get("cleanup"), dict) \
                or (args.case != "legacy" and "executionId" not in evidence):
            raise ValueError("environment, execution identity and cleanup evidence required")
        for source in evidence.get("rawSources", []):
            relative = Path(source["path"])
            candidate = path.parent / relative
            if relative.is_absolute() or candidate.is_symlink() or not candidate.resolve().is_relative_to(path.parent.resolve()):
                raise ValueError("raw source must remain inside evidence directory")
            digest = hashlib.sha256()
            with candidate.open("rb") as stream:
                for block in iter(lambda: stream.read(1024 * 1024), b""):
                    digest.update(block)
            if digest.hexdigest() != source["sha256"]:
                raise ValueError("raw source SHA256 mismatch")
        if args.case == "legacy":
            _verify_legacy_sources(evidence, path.parent)
        _verify_independent_sources(evidence, path.parent)
        result = check_case(args.case, evidence)
    except (OSError, ValueError, TypeError, KeyError) as invalid:
        print(json.dumps({"passed": False, "reasons": ["INCOMPATIBLE_OR_INCOMPLETE_INPUT"], "detail": str(invalid)}))
        return 2
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
