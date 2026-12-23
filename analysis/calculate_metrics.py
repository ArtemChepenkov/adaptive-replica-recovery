"""Aggregate experiment metrics by scope, scenario and method.

The percentile bootstrap estimates uncertainty in means and in differences of
means. Methods are resampled independently and compared with fixed-tuned in
the same scope and scenario. An interval requires at least two usable runs in
each group. Relative intervals require strictly positive baseline samples so
that every resampled baseline mean has a defined ratio.
"""

import argparse
import csv
import json
import math
from collections import defaultdict
from pathlib import Path
import random
import statistics


METRICS = ("timeToSafe", "criticalPartitionSeconds", "violationArea")
BASELINE = "fixed-tuned"
GROUP_COLUMNS = ("scope", "scenario", "method")
OUTPUT_COLUMNS = (
    *GROUP_COLUMNS, "metric", "totalRuns", "n", "missing", "mean", "median", "stddev",
    "ciLower", "ciUpper", "baselineN", "deltaAbsolute", "deltaRelativePercent",
    "deltaCiLower", "deltaCiUpper", "deltaRelativeCiLower", "deltaRelativeCiUpper",
)
INPUT_COLUMNS = {
    *GROUP_COLUMNS, *METRICS, "riskDataComplete", "missingLatencySeconds",
    "observedDurationSeconds", "p99",
}


def _integral(rows, measure):
    total = 0
    observed = False
    for row in rows:
        duration = row["duration_s"]
        if not math.isfinite(duration) or duration < 0:
            raise ValueError("Duration must be finite and nonnegative")
        if duration == 0:
            continue
        value = measure(row)
        if value is None:
            return None
        observed = True
        total += value * duration
    return total if observed else None


def critical_partition_seconds(rows):
    return _integral(rows, lambda row: row["critical_partitions"])


def slo_violation_area(rows):
    def violation(row):
        p99, slo = row["p99_ms"], row["slo_ms"]
        return None if p99 is None or slo is None else max(0, p99 - slo)

    return _integral(rows, violation)


def _number(row, field):
    raw = row.get(field)
    if raw is None or raw == "":
        return None
    value = float(raw)
    if not math.isfinite(value) or value < 0:
        raise ValueError(f"{field} must be finite and nonnegative")
    return value


def metric_value(row, metric):
    """Read a usable metric while retaining observed zeroes."""
    if metric == "criticalPartitionSeconds" and str(row.get("riskDataComplete")).lower() != "true":
        return None
    if metric == "violationArea" and (
        _number(row, "missingLatencySeconds") != 0
        or not _number(row, "observedDurationSeconds")
        or _number(row, "p99") is None
    ):
        return None
    return _number(row, metric)


def _bootstrap_means(values, samples, seed):
    if len(values) < 2:
        return []
    rng = random.Random(seed)
    return [statistics.fmean(rng.choices(values, k=len(values))) for _ in range(samples)]


def _bounds(samples):
    if not samples:
        return None, None
    ordered = sorted(samples)

    def quantile(probability):
        position = probability * (len(ordered) - 1)
        index = int(position)
        fraction = position - index
        if fraction == 0:
            return ordered[index]
        return ordered[index] + fraction * (ordered[index + 1] - ordered[index])

    return quantile(0.025), quantile(0.975)


def summarize(rows, samples=10_000, seed=20260910):
    if samples < 2:
        raise ValueError("At least two bootstrap samples are required")

    groups = defaultdict(list)
    for row in rows:
        group = tuple(row[column] for column in GROUP_COLUMNS)
        if not all(group):
            raise ValueError("Each run needs a scope, scenario and method")
        groups[group].append(row)

    measurements = {}
    draws = {}
    for group, runs in groups.items():
        for metric in METRICS:
            key = (*group, metric)
            values = sorted(value for run in runs if (value := metric_value(run, metric)) is not None)
            measurements[key] = values
            draws[key] = _bootstrap_means(values, samples, repr((seed, key)))

    summary = []
    for key, values in sorted(measurements.items()):
        scope, scenario, method, metric = key
        reference_key = (scope, scenario, BASELINE, metric)
        reference = measurements.get(reference_key, [])
        mean = statistics.fmean(values) if values else None
        reference_mean = statistics.fmean(reference) if reference else None
        delta = mean - reference_mean if mean is not None and reference_mean is not None else None
        delta_percent = delta / reference_mean * 100 if delta is not None and reference_mean else None
        draws_pair = zip(draws[key], draws.get(reference_key, []))
        absolute_draws = []
        relative_draws = []
        relative_defined = bool(reference) and reference[0] > 0
        for draw, reference_draw in draws_pair:
            difference = draw - reference_draw
            absolute_draws.append(difference)
            if relative_defined:
                relative_draws.append(difference / reference_draw * 100)
        lower, upper = _bounds(draws[key])
        delta_lower, delta_upper = _bounds(absolute_draws)
        relative_lower, relative_upper = _bounds(relative_draws)
        count = len(groups[(scope, scenario, method)])
        summary.append({
            "scope": scope,
            "scenario": scenario,
            "method": method,
            "metric": metric,
            "totalRuns": count,
            "n": len(values),
            "missing": count - len(values),
            "mean": mean,
            "median": statistics.median(values) if values else None,
            "stddev": statistics.stdev(values) if len(values) > 1 else None,
            "ciLower": lower,
            "ciUpper": upper,
            "baselineN": len(reference),
            "deltaAbsolute": delta,
            "deltaRelativePercent": delta_percent,
            "deltaCiLower": delta_lower,
            "deltaCiUpper": delta_upper,
            "deltaRelativeCiLower": relative_lower,
            "deltaRelativeCiUpper": relative_upper,
        })
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--bootstrap-samples", type=int, default=10_000)
    parser.add_argument("--bootstrap-seed", type=int, default=20260910)
    parser.add_argument("--coordinated-v2", action="store_true", help="Flatten the separate V2 JSON dataset without V1 bootstrap comparisons")
    args = parser.parse_args()
    if args.coordinated_v2:
        try:
            from .coordinated_metrics import metrics_table, V2_TABLE_FIELDS
        except ImportError:
            from coordinated_metrics import metrics_table, V2_TABLE_FIELDS
        rows = metrics_table(json.loads(args.dataset.read_text(encoding="utf-8-sig")))
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with args.output.open("w", encoding="utf-8", newline="") as output:
            writer = csv.DictWriter(output, fieldnames=V2_TABLE_FIELDS)
            writer.writeheader()
            writer.writerows(rows)
        return

    try:
        with args.dataset.open(encoding="utf-8-sig", newline="") as dataset:
            rows = csv.DictReader(dataset)
            missing = INPUT_COLUMNS.difference(rows.fieldnames or [])
            if missing:
                raise ValueError(f"Missing dataset columns: {', '.join(sorted(missing))}")
            summary = summarize(rows, args.bootstrap_samples, args.bootstrap_seed)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with args.output.open("w", encoding="utf-8", newline="") as output:
            writer = csv.DictWriter(output, fieldnames=OUTPUT_COLUMNS)
            writer.writeheader()
            writer.writerows(summary)
    except (OSError, ValueError) as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    main()
