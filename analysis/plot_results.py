"""Render the recovery experiments without combining scopes or scenarios."""

import argparse
import csv
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import re

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

try:
    from .calculate_metrics import metric_value
except ImportError:
    from calculate_metrics import metric_value


METHODS = {
    "fixed-conservative": ("Fixed conservative", "#626F83"),
    "fixed-tuned": ("Fixed tuned", "#315780"),
    "stock-concurrency-adjuster": ("Stock concurrency", "#387A7B"),
    "adaptive-throttle-only": ("Adaptive throttle", "#7551A6"),
    "risk-ordering-only": ("Risk ordering", "#AA572B"),
    "full-method": ("Full method", "#A32F59"),
}
METRICS = {
    "timeToSafe": "Observed safe-state time (s)",
    "criticalPartitionSeconds": "Critical partition-seconds",
    "violationArea": "Latency exceedance (ms · s)",
}
RISKS = {"CRITICAL": "#A32F59", "DEGRADED": "#AA572B", "NORMAL": "#387A7B", "UNKNOWN": "#626F83"}
LOG_TIME = re.compile(r"\[(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d+)\]")
MIB = 1024 ** 2


def read_csv(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def number(value):
    try:
        value = float(value)
    except (ValueError, TypeError):
        return None
    return value if math.isfinite(value) else None


def time(value):
    value = re.sub(r"\.(\d+)", lambda match: "." + match[1][:6].ljust(6, "0"), value)
    instant = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return instant if instant.tzinfo else instant.replace(tzinfo=timezone.utc)


def panel(axis, title):
    axis.set_title(title, loc="left", fontsize=11, fontweight="bold", pad=10)
    axis.set_axisbelow(True)
    axis.grid(color="#E3E8EF", linewidth=0.65)
    axis.spines[["right", "top"]].set_visible(False)


def unavailable(title, detail):
    figure, axis = plt.subplots(figsize=(7, 2.4), layout="constrained")
    axis.set_axis_off()
    axis.set_title(title, loc="left", fontweight="bold")
    axis.text(0.02, 0.48, detail, color="#526079", va="center", transform=axis.transAxes, wrap=True)
    return figure


def scenario_panels(scenarios, title, width=11):
    columns = min(2, len(scenarios))
    count = math.ceil(len(scenarios) / columns)
    figure, axes = plt.subplots(count, columns, squeeze=False, layout="constrained",
                               figsize=(width if columns == 2 else width * 0.62, count * 3.25))
    figure.suptitle(title, x=0.01, ha="left", fontsize=14, fontweight="bold")
    panels = list(axes.flat)
    for axis in panels[len(scenarios):]:
        axis.set_visible(False)
    for scenario, axis in zip(scenarios, panels):
        panel(axis, scenario)
    return figure, dict(zip(scenarios, panels))


def method_groups(rows):
    groups = {}
    for row in rows:
        groups.setdefault(row["scenario"], {}).setdefault(row["method"], []).append(row)
    return groups


def methods(groups):
    return sorted(groups, key=lambda name: (list(METHODS).index(name) if name in METHODS else len(METHODS), name))


def method_style(name):
    return METHODS.get(name, (name, "#626F83"))


def time_series(rows, root, scope):
    title = f"Recovery time series · {scope}"
    preferred = sorted(rows, key=lambda row: (
        row["method"] not in {"full-method", "adaptive-throttle-only"},
        "step" not in row["scenario"], row["scenario"], row["experimentId"],
    ))
    for row in preferred:
        if not row.get("directory"):
            continue
        directory = root / row["directory"]
        path = directory / "metrics.csv"
        if path.is_file() and (samples := read_csv(path)):
            break
    else:
        return unavailable(title, "No completed experiment with a raw time series in this scope.")

    experiment = read_json(directory / "experiment.json")
    origin = time(experiment.get("faultAt") or samples[0]["timestamp"])
    elapsed = [(time(sample["timestamp"]) - origin).total_seconds() for sample in samples]
    figure, axes = plt.subplots(3, sharex=True, figsize=(9, 6.8), layout="constrained")
    figure.suptitle(f"{title}\n{row['scenario']} · {method_style(row['method'])[0]} · seed {row['seed']}",
                    x=0.01, ha="left", fontsize=14, fontweight="bold")
    series = (
        ("produceP99Ms", "Write p99 (ms)", "#315780", 1),
        ("throttleBytesPerSecond", "Throttle (MiB/s)", "#7551A6", MIB),
        ("remainingBytes", "Remaining data (MiB)", "#387A7B", MIB),
    )
    for axis, (key, label, color, divisor) in zip(axes, series):
        panel(axis, label)
        observed = [number(sample.get(key)) for sample in samples]
        values = [value / divisor if value is not None else math.nan for value in observed]
        axis.plot(elapsed, values, color=color, lw=1.3, drawstyle="steps-post" if key.startswith("throttle") else "default",
                  marker="." if sum(value is not None for value in observed) <= 5 else None, markersize=5)
        if all(value is None for value in observed):
            axis.text(0.5, 0.5, "No observations", transform=axis.transAxes, ha="center", color="#526079")
    threshold = number(row.get("sloP99Ms"))
    if threshold is not None:
        axes[0].axhline(threshold, linestyle="--", linewidth=1.1, color="#A32F59", label=f"SLO · {threshold:g} ms")
        axes[0].legend(loc="upper right", frameon=False)
    axes[-1].set_xlabel("Seconds since fault" if experiment.get("faultAt") else "Seconds since first sample")
    return figure


def boxplot(groups, metric, scope):
    title = f"{METRICS[metric]} by method · {scope}"
    if not groups:
        return unavailable(title, "No completed experiments in this scope.")
    figure, panels = scenario_panels(groups, title)
    for scenario, method_rows in groups.items():
        axis = panels[scenario]
        labels = []
        for position, method in enumerate(methods(method_rows)):
            name, color = method_style(method)
            values = [value for row in method_rows[method] if (value := metric_value(row, metric)) is not None]
            labels.append(f"{name}  (n={len(values)}/{len(method_rows[method])})")
            if len(values) > 1:
                axis.boxplot(values, positions=[position], orientation="horizontal", widths=0.52,
                             patch_artist=True, showfliers=False, manage_ticks=False,
                             boxprops={"facecolor": color, "alpha": 0.18, "edgecolor": color},
                             medianprops={"color": color, "linewidth": 1.5})
            if values:
                axis.scatter(values, [position] * len(values), s=20, color=color, alpha=0.75, zorder=3)
        axis.set_yticks(range(len(labels)), labels)
        axis.set_ylim(len(labels) - 0.5, -0.5)
        axis.set_xlabel(METRICS[metric])
        if not axis.collections:
            axis.text(0.5, 0.5, "No usable observations", transform=axis.transAxes, ha="center", color="#526079")
    return figure


def tradeoff(groups, scope):
    title = f"Latency exceedance and time to safe · {scope}"
    if not groups:
        return unavailable(title, "No completed experiments in this scope.")
    figure, panels = scenario_panels(groups, title)
    for scenario, method_rows in groups.items():
        axis = panels[scenario]
        for method in methods(method_rows):
            points = [(metric_value(row, "timeToSafe"), metric_value(row, "violationArea")) for row in method_rows[method]]
            points = [(x, y) for x, y in points if x is not None and y is not None]
            if points:
                name, color = method_style(method)
                x, y = zip(*points)
                axis.scatter(x, y, color=color, s=25, label=name, alpha=0.8)
        axis.set_xlabel(METRICS["timeToSafe"])
        axis.set_ylabel(METRICS["violationArea"])
        if axis.collections:
            axis.legend(loc="best", frameon=False, fontsize=8)
        else:
            axis.text(0.5, 0.5, "No paired observations", transform=axis.transAxes, ha="center", color="#526079")
    return figure


def relative_ci(summary, scope):
    title = f"Full method relative to fixed tuned · {scope}"
    comparisons = [row for row in summary if row["scope"] == scope and row["method"] == "full-method"
                   and number(row.get("deltaRelativePercent")) is not None]
    if not comparisons:
        return unavailable(title, "No within-scenario relative estimates. Both methods and a nonzero baseline are required.")
    figure, panels = scenario_panels(sorted({row["scenario"] for row in comparisons}), title)
    for scenario, axis in panels.items():
        rows = sorted((row for row in comparisons if row["scenario"] == scenario),
                      key=lambda row: list(METRICS).index(row["metric"]))
        labels = []
        for index, row in enumerate(rows):
            estimate = number(row["deltaRelativePercent"])
            lower = number(row.get("deltaRelativeCiLower"))
            upper = number(row.get("deltaRelativeCiUpper"))
            axis.barh(index, estimate, color="#A32F59", alpha=0.75, height=0.5)
            if lower is not None and upper is not None:
                axis.hlines(index, lower, upper, color="#252C38", linewidth=1.6)
                axis.vlines([lower, upper], index - 0.12, index + 0.12, color="#252C38", linewidth=1.4)
            suffix = " · CI unavailable" if lower is None or upper is None else ""
            labels.append(f"{METRICS[row['metric']]}\nn={row['n']}/{row['baselineN']}{suffix}")
        axis.axvline(0, color="#526079", linewidth=1)
        axis.set_yticks(range(len(labels)), labels)
        axis.set_ylim(len(labels) - 0.2, -0.8)
        axis.set_xlabel("Change from fixed tuned (%) · lines show bootstrap 95% CI")
    return figure


def fixture_risk(row, root, directory):
    if not row.get("fixturePath"):
        return {}
    path = root / row["fixturePath"]
    placement = path.with_name("verified-placement.json")
    if not placement.is_file():
        return {}
    fixture = read_json(path)
    recovery = read_json(directory / "experiment.json")["spec"]["recovery"]
    failed = {str(broker) for broker in fixture.get("faultBrokers", [fixture.get("faultBroker")]) if broker is not None}
    if not failed:
        return {}
    risks = {}
    for partition in read_json(placement):
        copies = {str(broker) for broker in partition["isr"]} - failed
        domains = {fixture.get("brokerRacks", {}).get(broker) for broker in copies}
        if len(copies) <= 1 or (None not in domains and len(domains) == 1):
            risk = "CRITICAL"
        elif None in domains:
            risk = "UNKNOWN"
        elif len(copies) < recovery["requiredCopies"] or len(domains) < recovery["requiredDomains"]:
            risk = "DEGRADED"
        else:
            risk = "NORMAL"
        risks[(partition["topic"], partition["partition"])] = risk
    return risks


def timeline(rows, root, scope):
    title = f"Positive domain scenario · task starts · {scope}"
    candidates = sorted((row for row in rows if row["scenario"].startswith("domain-positive") and row.get("orderingPath")),
                        key=lambda row: (row["method"] not in {"risk-ordering-only", "full-method"}, row["experimentId"]))
    for row in candidates:
        order_path = root / row["orderingPath"]
        if order_path.is_file() and (events := read_json(order_path).get("starts")):
            break
    else:
        return unavailable(title, "No recorded Executor task starts for a positive domain scenario in this scope.")

    directory = root / row["directory"]
    inferred = fixture_risk(row, root, directory)
    points = []
    used_fixture = False
    for event in events:
        timestamp = event.get("timestamp")
        if not timestamp and (match := LOG_TIME.search(event.get("line", ""))):
            timestamp = match.group(1).replace(",", ".")
        if not timestamp:
            continue
        key = (event["topic"], event["partition"])
        risk = event.get("riskLevel")
        if risk not in RISKS:
            risk = inferred.get(key, "UNKNOWN")
            used_fixture |= risk != "UNKNOWN"
        points.append((time(timestamp), f"{key[0]}:{key[1]}", risk))
    if not points:
        return unavailable(title, "Task starts have no recorded timestamps.")
    points.sort(key=lambda point: point[0])
    origin = points[0][0]
    figure, axis = plt.subplots(figsize=(8.5, max(2.8, len(points) * 0.45 + 1.55)), layout="constrained")
    figure.suptitle(title, x=0.01, ha="left", fontsize=14, fontweight="bold")
    panel(axis, f"{row['scenario']} · {method_style(row['method'])[0]} · seed {row['seed']}")
    labels = []
    for rank, (instant, partition, risk) in enumerate(points, 1):
        elapsed = (instant - origin).total_seconds()
        color = RISKS[risk]
        axis.hlines(rank, 0, elapsed, color=color, alpha=0.45)
        axis.scatter(elapsed, rank, color=color, s=38, zorder=3)
        labels.append(f"{rank}. {partition}  ·  {risk}")
    axis.set_yticks(range(1, len(points) + 1), labels)
    axis.set_ylim(len(points) + 0.5, 0.5)
    risk_source = "\nRisk estimated from the verified baseline and injected fault" if used_fixture else ""
    axis.set_xlabel("Seconds since first recorded task start" + risk_source)
    return figure


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--summary", type=Path, help="Statistics CSV. Defaults to summary.csv beside the dataset.")
    parser.add_argument("--scope", choices=("acceptance", "pilot", "final"), help="Defaults to the most recent available study stage.")
    parser.add_argument("--coordinated-v2", action="store_true", help="Plot a separate V2 JSON dataset on Runner elapsed time")
    args = parser.parse_args()
    if args.coordinated_v2:
        plot_coordinated(read_json(args.dataset), args.output)
        return

    dataset = args.dataset.resolve()
    rows = read_csv(dataset)
    available_scopes = {row["scope"] for row in rows}
    scope = args.scope or next((name for name in ("final", "pilot", "acceptance") if name in available_scopes), "final")
    rows = [row for row in rows if row["scope"] == scope]
    groups = method_groups(sorted(rows, key=lambda row: row["scenario"]))
    summary_path = args.summary or dataset.with_name("summary.csv")
    summary = read_csv(summary_path) if args.summary or summary_path.is_file() else []
    args.output.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update({"font.size": 9, "text.color": "#252C38", "axes.labelcolor": "#252C38",
                         "svg.fonttype": "none", "svg.hashsalt": "replica-recovery"})
    plots = (
        ("recovery-time-series", time_series(rows, dataset.parent, scope)),
        ("time-to-safe-by-method", boxplot(groups, "timeToSafe", scope)),
        ("critical-partition-seconds-by-method", boxplot(groups, "criticalPartitionSeconds", scope)),
        ("slo-area-vs-time-to-safe", tradeoff(groups, scope)),
        ("full-method-relative-to-fixed-tuned", relative_ci(summary, scope)),
        ("domain-positive-task-timeline", timeline(rows, dataset.parent, scope)),
    )
    for name, figure in plots:
        figure.savefig(args.output / f"{name}.png", dpi=160)
        figure.savefig(args.output / f"{name}.svg", metadata={"Date": None})
        plt.close(figure)
    print(f"Wrote {len(plots)} figures (PNG and SVG) for scope {scope!r} to {args.output}")


def plot_coordinated(document, output):
    if document.get("schemaVersion") != 2:
        raise ValueError("coordinated plots require a schema2 JSON dataset")
    output.mkdir(parents=True, exist_ok=True)
    for run in document["runs"]:
        name = re.sub(r"[^A-Za-z0-9_-]", "_", run["experimentId"])
        if not run.get("analysisAvailable", True):
            figure = unavailable(f"{run['experimentId']} · {run['finalState']}", "; ".join(run["qualityFlags"]))
            figure.savefig(output / (name + ".png"), dpi=160)
            figure.savefig(output / (name + ".svg"), metadata={"Date": None})
            plt.close(figure)
            continue
        figure, axes = plt.subplots(3, 1, sharex=True, figsize=(9, 7), layout="constrained")
        prefix = "Synthetic example · " if run.get("synthetic") else ""
        figure.suptitle(f"{prefix}{run['experimentId']}\n{run['finalState']} · {run['reason']}", fontsize=12)
        timeline = run["measurement"].get("timeline") or {}
        fault = (timeline.get("faultConfirmed") or {}).get("elapsedNanos", 0) / 1e9
        horizon, covered = run["measurement"]["horizonSeconds"], run["measurement"]["coveredDurationSeconds"]
        controls = run.get("controlTrace", [])
        x = [row["elapsed_s"] - fault for row in controls]
        for field, label, style in [("requestedRateBytesPerSecond", "Requested R", "--"), ("appliedRateBytesPerSecond", "Confirmed R", "-")]:
            axes[0].step(x, [None if row[field] is None else row[field] / MIB for row in controls], where="post", label=label,
                         linestyle=style, marker="s" if field.startswith("applied") else "o", markersize=5)
        axes[0].set_ylabel("MiB/s per broker")
        for field, label, style in [("requestedConcurrency", "Requested C", "--"), ("appliedConcurrency", "Confirmed C", "-"),
                                     ("activeMovements", "Observed active A", ":")]:
            axes[1].step(x, [row[field] for row in controls], where="post", label=label, linestyle=style,
                         marker="x" if field == "activeMovements" else "s" if field.startswith("applied") else "o", markersize=6)
        from matplotlib.ticker import MaxNLocator
        axes[1].yaxis.set_major_locator(MaxNLocator(integer=True, min_n_ticks=1))
        axes[1].set_ylabel("Movement tasks")
        raw = run.get("requests") or {}
        completed, planned = raw.get("completedInH") or {}, raw.get("plannedInH") or {}
        axes[2].axis("off")
        axes[2].text(.02, .75, f"Runner H {horizon:g}s · lifecycle coverage {covered:g}s · missing SLO trace {run['trace']['missing_seconds']:g}s",
                     transform=axes[2].transAxes)
        display = lambda value: "unknown" if value is None else str(value)
        axes[2].text(.02, .45, f"Completed in source H: {display(completed.get('completed'))} · count error rate: {display(completed.get('errorRate'))}",
                     transform=axes[2].transAxes)
        axes[2].text(.02, .15, f"Planned in source H: {display(planned.get('planned'))} · problematic cohort fraction: {display(planned.get('problemOutcomeRate'))}",
                     transform=axes[2].transAxes)
        for axis in axes[:2]:
            axis.axvspan(covered, horizon, color="#dddddd", alpha=.5, label="Unobserved lifecycle tail")
            axis.set_xlim(0, horizon)
            axis.grid(alpha=.2)
            axis.legend(loc="best", fontsize=8)
        axes[1].set_xlabel("Runner elapsed seconds since confirmed fault; CC/source clocks are separate")
        axes[1].tick_params(axis="x", labelbottom=True)
        figure.savefig(output / (name + ".png"), dpi=160)
        figure.savefig(output / (name + ".svg"), metadata={"Date": None})
        plt.close(figure)


if __name__ == "__main__":
    main()
