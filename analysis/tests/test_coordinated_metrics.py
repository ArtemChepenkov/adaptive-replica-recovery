"""Hand-checkable V2 metrics, kept separate from legacy campaign aggregates."""
import json
import csv
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

from analysis.coordinated_metrics import integrate_slo, integrate_risk, request_outcomes, reaction_delays, analyze_run, trace_rows, collect_runs, metrics_table

ROOT = Path(__file__).resolve().parents[2]
EXAMPLE = ROOT / "docs/experiments/coordinated-v2/example-result"


def marker(kind, elapsed, planned, submitted):
    return {"schemaVersion": 2, "loadSessionId": "load", "sourceInstanceId": "source", "markerId": kind,
            "kind": kind, "sourceElapsedNanos": elapsed, "capturedAt": "2026-11-30T00:00:00Z",
            "plannedBefore": planned, "actuallySubmitted": submitted}


def request(seq, planned, completed, outcome="SUCCESS", error=None):
    return {"schemaVersion": 2, "loadSessionId": "load", "sourceInstanceId": "source", "sequence": seq,
            "plannedElapsedNanos": planned, "submittedElapsedNanos": planned, "completedElapsedNanos": completed,
            "outcome": outcome, "success": outcome == "SUCCESS", "errorClass": error,
            "latencyMicros": (completed - planned) // 1000, "bytes": 100}


def test_area_and_missing_tail():
    rows = [{"elapsed_s": 0, "p99_ms": 3000, "error_rate": 0}, {"elapsed_s": 10, "p99_ms": 2000, "error_rate": 0}]
    result = integrate_slo(rows, 0, 30, 2500, max_error_rate=.03, max_sample_age_s=10)
    assert result["violation_seconds"] == 10
    assert result["latency_area_ms_s"] == 5000
    assert result["observed_seconds"] == 20
    assert result["missing_seconds"] == 10


def test_all_errors_are_known_violations_but_unknown_latency_is_not_zero():
    result = integrate_slo([{"elapsed_s": 0, "p99_ms": None, "error_rate": 1, "completed_count": 10}],
                           0, 10, 2500, .03, 10)
    assert result["violation_seconds"] == 10
    assert result["missing_seconds"] == 0
    assert result["missing_latency_seconds"] == 10
    assert result["latency_area_ms_s"] is None


def test_empty_and_stale_windows_never_certify_healthy_slo():
    for row in [{"elapsed_s": 0, "p99_ms": None, "error_rate": 0},
                {"elapsed_s": 0, "p99_ms": None, "error_rate": 0, "completed_count": 0}]:
        result = integrate_slo([row], 0, 10, 2500, .03, 5)
        assert result["observed_seconds"] == 0
        assert result["missing_seconds"] == 10
    result = integrate_slo([{"elapsed_s": -20, "p99_ms": 100, "error_rate": 0}], 0, 10, 2500, .03, 5)
    assert result["missing_seconds"] == 10


def test_trace_bounds_cutoff_and_conflicting_duplicate_samples():
    rows = [{"elapsed_s": -1, "p99_ms": 3000, "error_rate": 0}, {"elapsed_s": 2, "p99_ms": 1000, "error_rate": 0}]
    result = integrate_slo(rows, 0, 4, 2500, .03, 10)
    assert result["latency_area_ms_s"] == 1000
    assert result["violation_seconds"] == 2
    with pytest.raises(ValueError, match="duplicate"):
        integrate_slo([rows[1], dict(rows[1], p99_ms=2000)], 0, 4, 2500, .03, 10)


def test_raw_denominators_late_completions_and_unsent_sequence_gap():
    start, end = marker("H_START", 10_000_000_000, 2, 2), marker("H_END", 20_000_000_000, 7, 6)
    rows = [request(0, 0, 11_000_000_000), request(1, 1, 2), request(2, 10_000_000_000, 12_000_000_000),
            request(3, 12_000_000_000, 21_000_000_000, "ERROR", "TimeoutException"),
            request(4, 13_000_000_000, 22_000_000_000), request(5, 14_000_000_000, 23_000_000_000, "UNKNOWN", "TimeoutException")]
    result = request_outcomes(rows, start, end, {"drainComplete": True})
    assert result["completedInH"]["completed"] == 2
    assert result["completedInH"]["errors"] == 0
    assert result["completedInH"]["errorRate"] == 0
    assert result["plannedInH"]["planned"] == 5
    assert result["plannedInH"]["successful"] == 2
    assert result["plannedInH"]["errors"] == 1
    assert result["plannedInH"]["unknownAfterDrain"] == 2
    assert result["plannedInH"]["notSubmitted"] == 1
    assert result["plannedInH"]["problemOutcomeRate"] == .6
    assert result["plannedInH"]["unsubmittedSequenceRanges"] == [{"startInclusive": 6, "endExclusive": 7}]


def test_raw_duplicate_sequences_are_errors_even_when_payload_is_identical():
    start, end = marker("H_START", 0, 0, 0), marker("H_END", 10_000, 2, 2)
    row = request(0, 0, 1000)
    with pytest.raises(ValueError, match="duplicate"):
        request_outcomes([row, row], start, end, {"drainComplete": True})
    with pytest.raises(ValueError, match="duplicate"):
        request_outcomes([row, dict(row, bytes=50)], start, end, {"drainComplete": True})


def test_planned_ranges_do_not_expand_billions_of_missing_sequences():
    result = request_outcomes([], marker("H_START", 0, 0, 0), marker("H_END", 100, 10**12, 0), {"drainComplete": True})
    assert result["plannedInH"]["unknownAfterDrain"] == 10**12
    assert result["plannedInH"]["notSubmitted"] == 10**12
    assert result["completedInH"]["errorRate"] is None
    assert result["completedInH"]["p99Ms"] is None


def test_incomplete_drain_and_source_reset_do_not_produce_final_cohort_ratio():
    start, end = marker("H_START", 0, 0, 0), marker("H_END", 1000, 2, 2)
    result = request_outcomes([], start, end, {"drainComplete": False})
    assert result["plannedInH"]["unknownAfterDrain"] is None
    assert result["plannedInH"]["problemOutcomeRate"] is None
    with pytest.raises(ValueError, match="source"):
        request_outcomes([], start, dict(end, sourceInstanceId="reset"), {"drainComplete": True})


def test_missing_raw_records_preserve_observed_counts_but_not_exact_completion_ratios():
    result = request_outcomes([request(0, 0, 1000)], marker("H_START", 0, 0, 0), marker("H_END", 10_000, 2, 2),
                              {"drainComplete": True})
    assert not result["rawRecordsComplete"]
    assert result["completedInH"]["completed"] == 1
    for field in ("errorRate", "successfulRps", "p99Ms"):
        assert result["completedInH"][field] is None
    assert result["plannedInH"]["unknownAfterDrain"] == 1
    assert result["plannedInH"]["problemOutcomeRate"] == .5


def test_source_request_analysis_limit_is_checked_before_allocating_a_bitset():
    with pytest.raises(ValueError, match="REQUEST_ANALYSIS_LIMIT"):
        request_outcomes([], marker("H_START", 0, 0, 0), marker("H_END", 100, 100_000_001, 100_000_001), {})


@pytest.mark.parametrize("count", [1, 99, 100, 101, 1000])
def test_exact_raw_nearest_rank_p99_retains_only_the_required_upper_tail(count):
    rows = [request(i, i * 1_000_000, i * 1_000_000 + (i + 1) * 1000) for i in range(count)]
    result = request_outcomes(rows, marker("H_START", 0, 0, 0), marker("H_END", 2_000_000_000, count, count), {"drainComplete": True})
    assert result["completedInH"]["p99Ms"] == ((99 * count + 99) // 100) / 1000


def test_all_error_raw_window_has_null_p99_and_actual_zero_successful_throughput():
    rows = [request(i, i * 1000, i * 1000 + 500, "ERROR", "TimeoutException") for i in range(3)]
    result = request_outcomes(rows, marker("H_START", 0, 0, 0), marker("H_END", 10_000, 3, 3), {"drainComplete": True})
    assert result["completedInH"]["errorRate"] == 1
    assert result["completedInH"]["successfulRps"] == 0
    assert result["completedInH"]["p99Ms"] is None
    assert result["completedInH"]["timeouts"] == 3


def test_raw_primary_latency_and_real_completion_cannot_contradict_timing_columns():
    start, end = marker("H_START", 0, 0, 0), marker("H_END", 10_000, 2, 1)
    for row, message in [(dict(request(0, 0, 1000), latencyMicros=999), "latency"),
                         (dict(request(0, 0, 1000, "ERROR", "TimeoutException"), submittedElapsedNanos=None), "submission"),
                         (request(1, 2000, 3000), "submitted prefix")]:
        with pytest.raises(ValueError, match=message):
            request_outcomes([row], start, end, {"drainComplete": True})


def test_risk_starts_at_fault_and_does_not_fill_prefix_or_stale_tail():
    rows = [{"elapsed_s": -1, "critical_partitions": 0, "safe_state": True},
            {"elapsed_s": 5, "critical_partitions": 2, "safe_state": False},
            {"elapsed_s": 10, "critical_partitions": 0, "safe_state": True}]
    result = integrate_risk(rows, 0, 20, 5)
    assert result["critical_partition_seconds"] == 10
    assert result["observed_risk_seconds"] == 10
    assert result["missing_risk_seconds"] == 10
    assert result["time_to_final_observed_safe_suffix_seconds"] is None


def test_repeated_source_snapshot_and_receipt_age_do_not_refresh_freshness():
    observation = {"schemaVersion": 2, "loadSessionId": "load", "sourceInstanceId": "source", "snapshotSequence": 1,
                   "slo": {"completed": 10}, "qualityFlags": []}
    points = [{"schemaVersion": 2, "runnerElapsedNanos": i * 1_000_000_000,
               "row": {"produceP99Ms": 3000, "errorRate": 0}, "observation": observation, "sourceAgeNanos": 0} for i in [0, 4, 8]]
    result = integrate_slo(trace_rows(points, 20, 6), 0, 20, 2500, .03, 6)
    assert result["observed_seconds"] == 6
    assert result["missing_seconds"] == 14
    points[0]["sourceAgeNanos"] = 5_000_000_000
    assert trace_rows(points[:1], 20, 6)[0]["valid_until_s"] == 1


def test_source_empty_windows_and_buffer_loss_remain_unknown():
    for count, flags in [(0, []), (10, ["OBSERVATION_BUFFER_OVERFLOW"]), (10, ["LATE_OBSERVATIONS"])]:
        point = {"schemaVersion": 2, "runnerElapsedNanos": 0, "row": {"produceP99Ms": None, "errorRate": 0},
                 "observation": {"loadSessionId": "load", "sourceInstanceId": "source", "snapshotSequence": 1,
                                 "slo": {"completed": count}, "qualityFlags": flags}, "sourceAgeNanos": 0}
        result = integrate_slo(trace_rows([point], 10, 6), 0, 10, 2500, .03, 6)
        assert result["observed_seconds"] == 0
        assert result["missing_seconds"] == 10


def test_an_explicit_unsent_sequence_range_is_not_a_successful_request():
    result = request_outcomes([request(0, 0, 1000), request(1, 2000, 3000, "UNKNOWN", "TimeoutException")], 0, 10_000,
        {"firstSequenceInclusive": 0, "lastSequenceExclusive": 3, "drainComplete": True,
         "unsubmittedSequenceRanges": [{"startInclusive": 2, "endExclusive": 3}]})
    assert result["plannedInH"]["planned"] == 3
    assert result["plannedInH"]["submitted"] == 2
    assert result["plannedInH"]["notSubmitted"] == 1
    assert result["plannedInH"]["unknownAfterDrain"] == 2
    assert result["plannedInH"]["problemOutcomeRate"] == 2 / 3


def test_reaction_stages_do_not_subtract_different_clock_domains():
    stages = [{"executionId": "exec", "actionGeneration": 1, "stage": stage, "clockDomain": domain, "elapsedNanos": elapsed}
              for stage, domain, elapsed in [("decision", "cc:exec", 10), ("apply_started", "cc:exec", 20),
                                            ("confirmed", "cc:exec", 40), ("barrier", "source:load/source", 500)]]
    result = reaction_delays(stages)[0]
    assert result["decisionToApplyStart"]["seconds"] == 10e-9
    assert result["decisionToConfirmed"]["seconds"] == 30e-9
    assert result["confirmedToBarrier"]["seconds"] is None
    assert result["confirmedToBarrier"]["status"] == "CLOCK_DOMAINS_DIFFER"
    assert result["physicalEffect"]["status"] == "UNKNOWN"


def test_policy_useful_effect_and_confirmation_are_not_independent_physical_evidence():
    action = {"action": {"executionId": "exec", "actionGeneration": 1, "decidedElapsedNanos": 10,
                          "applyStartedElapsedNanos": 20, "confirmedElapsedNanos": 40}}
    effect = {"executionId": "exec", "eventType": "EFFECT", "effect": {"eventSequence": 1,
              "actionGeneration": 1, "outcome": "USEFUL", "observedElapsedNanos": 60, "baselineMedian": 10}}
    assert reaction_delays([action, effect])[0]["physicalEffect"]["status"] == "UNKNOWN"


def test_independent_task_start_is_observed_but_cross_clock_delay_is_unknown():
    events = [{"executionId": "exec", "actionGeneration": 1, "stage": "decision", "clockDomain": "cc:exec", "elapsedNanos": 10},
              {"executionId": "exec", "actionGeneration": 1, "stage": "physical_effect", "clockDomain": "runner:run", "elapsedNanos": 90,
               "measured": True, "evidenceKind": "NEW_TASK_START"}]
    result = reaction_delays(events)[0]
    assert result["physicalEffect"]["status"] == "OBSERVED"
    assert result["physicalEffect"]["evidenceKind"] == "NEW_TASK_START"
    assert result["physicalEffect"]["attribution"] == "OBSERVED_CHANGE_NOT_CAUSAL_PROOF"
    assert result["decisionToPhysicalEffect"]["seconds"] is None
    assert result["decisionToPhysicalEffect"]["status"] == "CLOCK_DOMAINS_DIFFER"


def test_documented_example_keeps_timeout_failure_and_partial_coverage():
    root = Path(__file__).resolve().parents[2] / "docs/experiments/coordinated-v2/example-result"
    report = analyze_run(root)
    assert report["finalState"] == "FAILED"
    assert report["reason"] == "TIMEOUT"
    assert report["trace"]["latency_area_ms_s"] == 5000
    assert report["trace"]["missing_seconds"] == 10
    assert report["requests"]["completedInH"]["completed"] == 2
    assert report["requests"]["plannedInH"]["problemOutcomeRate"] == .6
    expected = json.loads((root / "expected-metrics.json").read_text())
    for field, value in expected["trace"].items():
        assert report["trace"][field] == value
    for group in ("completedInH", "plannedInH"):
        for field, value in expected["requests"][group].items():
            assert report["requests"][group][field] == value
    assert report["requests"]["rawRecordsComplete"]
    assert report["requests"]["boundaryUncertain"]


def test_closed_source_archive_is_used_for_drain_confirmation(tmp_path):
    run = tmp_path / "run"
    shutil.copytree(EXAMPLE, run)
    (run / "planned-totals.json").unlink()
    (run / "source-completion.json").write_text(json.dumps({"schemaVersion": 2, "loadSessionId": "load",
        "sourceInstanceId": "source", "drainComplete": True, "state": "STOPPED"}))
    assert analyze_run(run)["requests"]["plannedInH"]["problemOutcomeRate"] == .6


def test_duplicate_raw_sequence_becomes_explicit_unavailable_without_fake_counts(tmp_path):
    run = tmp_path / "run"
    shutil.copytree(EXAMPLE, run)
    lines = (run / "requests.csv").read_text().splitlines()
    (run / "requests.csv").write_text("\n".join(lines + [lines[1]]) + "\n")
    report = analyze_run(run)
    assert not report["requests"]["available"]
    assert report["requests"]["completedInH"] is None
    assert "REQUEST_DUPLICATE_SEQUENCE" in report["requests"]["qualityFlags"][0]
    assert report["trace"]["latency_area_ms_s"] == 5000


def test_missing_sidecar_preserves_failed_run_with_explicit_unknown_analysis(tmp_path):
    run = tmp_path / "run"
    shutil.copytree(EXAMPLE, run)
    (run / "measurement-summary.json").unlink()
    document = collect_runs(tmp_path)
    assert len(document["runs"]) == 1
    report = document["runs"][0]
    assert report["finalState"] == "FAILED"
    assert not report["analysisAvailable"]
    row = metrics_table(document)[0]
    assert row["completionCountErrorRate"] is None
    assert row["knownLatencyAreaMsSeconds"] is None


def test_production_opt_in_dataset_table_and_plot_clis_preserve_v2_outcome(tmp_path):
    dataset, table, plots = tmp_path / "dataset.json", tmp_path / "metrics.csv", tmp_path / "plots"
    env = dict(os.environ, MPLCONFIGDIR=str(tmp_path / "mpl"))
    commands = [
        ["analysis/build_dataset.py", str(EXAMPLE), str(dataset), "--coordinated-v2"],
        ["analysis/calculate_metrics.py", str(dataset), str(table), "--coordinated-v2"],
        ["analysis/plot_results.py", str(dataset), str(plots), "--coordinated-v2"],
    ]
    for command in commands:
        result = subprocess.run([sys.executable, *command], cwd=ROOT, env=env, capture_output=True, text=True, timeout=60)
        assert result.returncode == 0, result.stderr
    with table.open(newline="") as stream:
        rows = list(csv.DictReader(stream))
    assert len(rows) == 1
    assert rows[0]["finalState"] == "FAILED"
    assert rows[0]["knownLatencyAreaMsSeconds"] == "5000.0"
    assert rows[0]["cohortProblemOutcomeRate"] == "0.6"
    assert rows[0]["apiWriteCount"] == ""
    assert (plots / "hand-checkable-partial-timeout.png").stat().st_size > 1000
