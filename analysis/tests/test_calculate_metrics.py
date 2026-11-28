from analysis.calculate_metrics import (
    critical_partition_seconds,
    slo_violation_area,
    summarize,
)


def test_critical_partition_seconds():
    rows = [
        {"duration_s": 10, "critical_partitions": 3},
        {"duration_s": 5, "critical_partitions": 1},
    ]
    assert critical_partition_seconds(rows) == 35


def test_slo_violation_area():
    rows = [
        {"duration_s": 2, "p99_ms": 120, "slo_ms": 100},
        {"duration_s": 3, "p99_ms": 90, "slo_ms": 100},
    ]
    assert slo_violation_area(rows) == 40


def test_integrals_distinguish_missing_from_zero():
    assert critical_partition_seconds([{"duration_s": 5, "critical_partitions": 0}]) == 0
    assert critical_partition_seconds([{"duration_s": 5, "critical_partitions": None}]) is None
    assert slo_violation_area([{"duration_s": 5, "p99_ms": None, "slo_ms": 100}]) is None


def run(method, seconds, **overrides):
    return {
        "scope": "final",
        "scenario": "broker-failure-constant",
        "method": method,
        "timeToSafe": str(seconds),
        "criticalPartitionSeconds": "0",
        "riskDataComplete": "true",
        "violationArea": "0",
        "missingLatencySeconds": "0",
        "observedDurationSeconds": "10",
        "p99": "50",
        **overrides,
    }


def test_partial_measurements_do_not_turn_into_zero_samples():
    rows = [
        run("fixed-tuned", 5),
        run("fixed-tuned", 9, riskDataComplete="false", missingLatencySeconds="1"),
        run("fixed-tuned", "", observedDurationSeconds="0", riskDataComplete="false"),
    ]
    results = {row["metric"]: row for row in summarize(rows, samples=100)}
    assert results["timeToSafe"]["n"] == 2
    assert results["timeToSafe"]["mean"] == 7
    assert results["criticalPartitionSeconds"]["n"] == 1
    assert results["criticalPartitionSeconds"]["missing"] == 2
    assert results["criticalPartitionSeconds"]["mean"] == 0
    assert results["criticalPartitionSeconds"]["ciLower"] is None
    assert results["violationArea"]["n"] == 1
    assert results["violationArea"]["mean"] == 0


def test_bootstrap_and_fixed_tuned_comparisons_are_reproducible_and_scoped():
    rows = [
        run("fixed-tuned", 10),
        run("fixed-tuned", 20),
        run("full-method", 5),
        run("full-method", 10),
        run("full-method", 50, scenario="domain-positive-step"),
        run("fixed-tuned", 300, scope="pilot"),
        run("full-method", 200, scope="pilot"),
    ]
    result = summarize(rows, samples=1000, seed=5)
    assert result == summarize(reversed(rows), samples=1000, seed=5)
    results = {(row["scope"], row["scenario"], row["method"], row["metric"]): row for row in result}
    full = results[("final", "broker-failure-constant", "full-method", "timeToSafe")]
    assert full["n"] == 2
    assert full["baselineN"] == 2
    assert full["median"] == 7.5
    assert full["stddev"] > 0
    assert full["deltaAbsolute"] == -7.5
    assert full["deltaRelativePercent"] == -50
    assert full["ciLower"] <= full["mean"] <= full["ciUpper"]
    assert full["deltaRelativeCiLower"] <= -50 <= full["deltaRelativeCiUpper"]
    no_baseline = results[("final", "domain-positive-step", "full-method", "timeToSafe")]
    assert no_baseline["baselineN"] == 0
    assert no_baseline["deltaAbsolute"] is None
    assert no_baseline["deltaRelativePercent"] is None
    zero_baseline = results[("final", "broker-failure-constant", "full-method", "violationArea")]
    assert zero_baseline["deltaAbsolute"] == 0
    assert zero_baseline["deltaRelativePercent"] is None
    assert zero_baseline["deltaRelativeCiLower"] is None
