"""Build a versioned run dataset and a separate report of excluded runs."""

import argparse
from collections import Counter
import csv
from datetime import datetime, timedelta
import json
import math
import os
from pathlib import Path
import re


FILES = ("experiment.json", "metrics.csv", "decisions.jsonl", "events.log", "summary.json")
SCOPES = ("acceptance", "pilot", "final")
METHODS = (
    "fixed-conservative", "fixed-tuned", "stock-concurrency-adjuster",
    "adaptive-throttle-only", "risk-ordering-only", "full-method",
)
SUMMARY_FIELDS = {
    "p99": "produceP99Ms",
    "errorRate": "errorRate",
    "violationTime": "sloViolationTimeSeconds",
    "violationArea": "sloViolationAreaMsSeconds",
    "recoveryTime": "recoveryTimeSeconds",
    "timeToSafe": "timeToSafeSeconds",
    "criticalPartitionSeconds": "criticalPartitionSeconds",
    "meanThrottle": "meanThrottleBytesPerSecond",
    "missingRiskSeconds": "missingRiskSeconds",
    "missingLatencySeconds": "missingLatencySeconds",
    "observedDurationSeconds": "observedDurationSeconds",
}
FIELDS = (
    "scenario", "method", "seed", "repetition", *SUMMARY_FIELDS, "hostLoad",
    "experimentId", "directory", "schemaVersion", "riskDataComplete", "diagnosticDataComplete",
    "maxViolationTimeSeconds", "maxViolationAreaMsSeconds", "constraintsUnsatisfiable",
    "scope", "order", "sloP99Ms", "proofDir", "orderingPath", "fixturePath",
)
QUALITY_FIELDS = ("experimentId", "directory", "finalState", "scope", "disposition", "reason")


def read_object(path):
    data = json.loads(path.read_text(encoding="utf-8-sig"))
    if not isinstance(data, dict):
        raise ValueError(f"{path.name} must contain an object")
    return data


def read_json_lines(path):
    with path.open(encoding="utf-8-sig") as source:
        rows = [json.loads(line) for line in source if line.strip()]
    if any(not isinstance(row, dict) for row in rows):
        raise ValueError(f"{path.name} contains a non-object row")
    return rows


def instant(value):
    if not isinstance(value, str):
        raise ValueError("Timestamp must be an ISO 8601 string")
    # Python 3.10 needs an explicit UTC offset and microsecond precision.
    value = re.sub(r"\.(\d+)", lambda match: "." + match[1][:6].ljust(6, "0"), value)
    time = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if time.tzinfo is None:
        raise ValueError("Timestamp has no time zone")
    return time


def read_metrics(path):
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source, strict=True)
        fields = reader.fieldnames or []
        if "timestamp" not in fields or len(set(fields)) != len(fields):
            raise ValueError("metrics.csv has an invalid header")
        rows = list(reader)
    if any(None in row or None in row.values() for row in rows):
        raise ValueError("metrics.csv contains a row with the wrong number of columns")
    times = [instant(row["timestamp"]) for row in rows]
    if any(current <= previous for previous, current in zip(times, times[1:])):
        raise ValueError("Metric timestamps are not strictly increasing")
    return fields, rows


def finite_number(value, name):
    if value is None:
        return None
    if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
        raise ValueError(f"{name} must be a finite, non-negative number or null")
    return value


def duration_seconds(value):
    if value is None:
        return None
    match = re.fullmatch(r"PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+(?:\.\d+)?)S)?", value)
    if match is None or not any(match.groups()):
        raise ValueError(f"Invalid SLO budget duration {value!r}")
    hours, minutes, seconds = (float(part or 0) for part in match.groups())
    return finite_number(hours * 3600 + minutes * 60 + seconds, "maxViolationTime")


def relative_path(path, output):
    try:
        return Path(os.path.relpath(path.resolve(), output.parent.resolve())).as_posix()
    except ValueError:  # Windows paths on distinct drives have no relative form.
        return path.as_posix()


def legacy_method(recovery):
    if recovery.get("adaptiveThrottleEnabled"):
        return "full-method" if recovery.get("riskOrderingEnabled") else "adaptive-throttle-only"
    if recovery.get("riskOrderingEnabled"):
        return "risk-ordering-only"
    if (recovery.get("execution") or {}).get("stockConcurrencyAdjusterEnabled"):
        return "stock-concurrency-adjuster"
    return {1: "fixed-conservative", 4: "fixed-tuned"}.get(recovery.get("initialThrottleMiBps"), "fixed")


def validate_campaign(campaign, spec):
    for key in ("repetition", "order"):
        if type(campaign.get(key)) is not int or campaign[key] < 1:
            raise ValueError(f"Invalid campaign {key}")
    if campaign.get("scenario") != spec["name"] or campaign.get("seed") != spec["seed"]:
        raise ValueError("Campaign scenario or seed does not match experiment.json")
    if campaign.get("scope") not in ("pilot", "final") or campaign.get("method") not in METHODS:
        raise ValueError("Unknown campaign scope or method")
    if campaign["method"] != legacy_method(spec["recovery"]):
        raise ValueError("Campaign method does not match experiment.json")
    if type(campaign.get("verified")) is not bool:
        raise ValueError("Campaign verification status is missing")


def find_proofs(root):
    proofs = {}
    for path in sorted(root.rglob("result.json")):
        try:
            experiment_id = read_object(path).get("experimentId")
        except (OSError, ValueError):
            continue
        if isinstance(experiment_id, str):
            proofs.setdefault(experiment_id, path.parent)
    return proofs


def collect(root, output, scope=None):
    proofs = find_proofs(root)
    directories = {path.parent for name in ("experiment.json", "summary.json") for path in root.rglob(name)}
    candidates = []
    quality = []
    for directory in sorted(directories):
        report = {"directory": relative_path(directory, output), "scope": "acceptance"}
        try:
            campaign_path = directory / "campaign.json"
            campaign = read_object(campaign_path) if campaign_path.is_file() else None
            if campaign is not None:
                report["scope"] = campaign.get("scope")
            if scope is not None and scope != report["scope"]:
                continue
            missing = [name for name in FILES if not (directory / name).is_file()]
            if missing:
                raise ValueError("Missing artifacts: " + ", ".join(missing))

            experiment = read_object(directory / "experiment.json")
            summary = read_object(directory / "summary.json")
            spec = experiment["spec"]
            experiment_id = experiment["id"]
            state = experiment["state"]
            report.update(experimentId=experiment_id, finalState=state)
            if not isinstance(experiment_id, str) or not experiment_id:
                raise ValueError("Missing experiment ID")
            if any(type(record.get("schemaVersion")) is not int or record["schemaVersion"] != 1
                   for record in (experiment, spec, summary)):
                raise ValueError("Unsupported schema version")
            if summary.get("experimentId") != experiment_id or summary.get("finalState") != state:
                raise ValueError("Experiment and summary disagree")
            if summary.get("filesComplete") is not True:
                raise ValueError("Runner did not finalize all result files")
            if state != "COMPLETED":
                disposition = "excluded" if state in ("FAILED", "CANCELLED") else "incomplete"
                quality.append(dict(report, disposition=disposition, reason=summary.get("reason") or state))
                continue
            if campaign is not None:
                validate_campaign(campaign, spec)
                if not campaign["verified"]:
                    quality.append(dict(report, disposition="unverified", reason="Campaign verification did not pass"))
                    continue
            if (summary.get("cleanup") or {}).get("success") is not True:
                raise ValueError("Completed run lacks successful cleanup")
            if not isinstance(spec["name"], str) or not spec["name"] or type(spec["seed"]) is not int:
                raise ValueError("Invalid scenario or seed")
            if not read_metrics(directory / "metrics.csv")[1]:
                raise ValueError("Completed run has no measured rows")
            decisions = read_json_lines(directory / "decisions.jsonl")
            read_json_lines(directory / "events.log")
            slo = spec["slo"]
            proof = proofs.get(experiment_id)
            if campaign and campaign.get("proofDir"):
                proof = (directory / campaign["proofDir"]).resolve()
            if proof is None and any((directory / name).is_file() for name in ("ordering.json", "fixture.json")):
                proof = directory
            row = {
                "scenario": spec["name"], "method": legacy_method(spec["recovery"]),
                "seed": spec["seed"], "schemaVersion": 1, "scope": report["scope"],
                "experimentId": experiment_id, "directory": report["directory"],
                "hostLoad": finite_number(campaign.get("hostLoad") if campaign else None, "hostLoad"),
                "riskDataComplete": summary.get("riskDataComplete"),
                "diagnosticDataComplete": summary.get("diagnosticDataComplete"),
                "sloP99Ms": finite_number(slo.get("produceP99Ms"), "produceP99Ms"),
                "maxViolationTimeSeconds": finite_number(
                    campaign["maxViolationTimeSeconds"]
                    if campaign and "maxViolationTimeSeconds" in campaign else duration_seconds(slo.get("maxViolationTime")),
                    "maxViolationTimeSeconds",
                ),
                "maxViolationAreaMsSeconds": finite_number(
                    campaign.get("maxViolationAreaMsSeconds", slo.get("maxViolationAreaMsSeconds"))
                    if campaign else slo.get("maxViolationAreaMsSeconds"), "maxViolationAreaMsSeconds",
                ),
                "constraintsUnsatisfiable": any(
                    item.get("constraintState") == "CONSTRAINTS_UNSATISFIABLE" for item in decisions
                ),
            }
            row.update({column: finite_number(summary.get(field), field) for column, field in SUMMARY_FIELDS.items()})
            if campaign is not None:
                row.update(method=campaign["method"], repetition=campaign["repetition"], order=campaign["order"])
            if proof is not None and proof.is_dir():
                row["proofDir"] = relative_path(proof, output)
                for filename, column in (("ordering.json", "orderingPath"), ("fixture.json", "fixturePath")):
                    if (proof / filename).is_file():
                        row[column] = relative_path(proof / filename, output)
            candidates.append((campaign is None, directory.name != experiment_id,
                               instant(experiment["createdAt"]), directory, row, report))
        except (OSError, ValueError, TypeError, KeyError, AttributeError, csv.Error) as error:
            quality.append(dict(report, disposition="invalid", reason=str(error)))

    rows = []
    seen = set()
    repetitions = Counter()
    campaign_slots = {}
    for _, _, _, _, row, _ in candidates:
        if "order" in row:
            key = (row["scope"], row["scenario"], row["method"], row["repetition"])
            campaign_slots.setdefault(key, set()).add(row["experimentId"])
    for _, _, _, _, row, report in sorted(candidates, key=lambda item: item[:4]):
        if "order" in row:
            key = (row["scope"], row["scenario"], row["method"], row["repetition"])
            if len(campaign_slots[key]) > 1:
                quality.append(dict(report, disposition="conflict", reason="Multiple completed IDs in the same campaign slot"))
                continue
        if row["experimentId"] in seen:
            quality.append(dict(report, disposition="duplicate", reason="Experiment ID already included"))
            continue
        seen.add(row["experimentId"])
        if "repetition" not in row:
            key = (row["scope"], row["scenario"], row["method"], row["seed"])
            repetitions[key] += 1
            row["repetition"] = repetitions[key]
        gaps = []
        if row["riskDataComplete"] is not True:
            gaps.append("risk coverage incomplete")
        if row["missingLatencySeconds"] != 0 or row["p99"] is None:
            gaps.append("latency coverage incomplete")
        if row["timeToSafe"] is None:
            gaps.append("safe state unobserved")
        if gaps:
            quality.append(dict(report, disposition="included-with-gaps", reason="; ".join(gaps)))
        rows.append(row)
    return rows, quality


def write_csv(path, fields, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as target:
        writer = csv.DictWriter(target, fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


ABSOLUTE_PATH = re.compile(r"""(?<![\w:/\\])(?:[A-Za-z]:[/\\]|\\\\|/)[^\s"'<>;,]+""")


def redact_paths(value):
    if isinstance(value, str):
        return ABSOLUTE_PATH.sub("<local-path>", value)
    if isinstance(value, list):
        return [redact_paths(item) for item in value]
    if isinstance(value, dict):
        return {key: redact_paths(item) for key, item in value.items()}
    return value


def export_example(source, target):
    """Copy original metadata and summary with a 60-second excerpt of the trace."""
    fields, metrics = read_metrics(source / "metrics.csv")
    if not metrics:
        raise ValueError("Example source has no measured rows")
    cutoff = instant(metrics[0]["timestamp"]) + timedelta(seconds=60)
    write_csv(target / "metrics.csv", fields, (
        redact_paths(row) for row in metrics if instant(row["timestamp"]) <= cutoff
    ))
    for name in ("decisions.jsonl", "events.log"):
        rows = read_json_lines(source / name)
        text = "".join(
            json.dumps(redact_paths(row), ensure_ascii=False) + "\n"
            for row in rows if instant(row["timestamp"]) <= cutoff
        )
        (target / name).write_text(text, encoding="utf-8", newline="\n")
    for name in ("experiment.json", "summary.json"):
        data = redact_paths(read_object(source / name))
        (target / name).write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path, help="Results root, or source run for --example")
    parser.add_argument("output", type=Path, help="Destination CSV, or example directory for --example")
    parser.add_argument("--scope", choices=SCOPES, help="Restrict the dataset to a campaign phase")
    parser.add_argument("--example", action="store_true", help="Export a 60-second excerpt from one run")
    parser.add_argument("--coordinated-v2", action="store_true", help="Write a separate V2 JSON dataset including failed/partial runs")
    parser.add_argument("--load-root", type=Path, help="V2 source archive root containing SESSION/requests.csv")
    args = parser.parse_args()
    root, output = args.root.resolve(), args.output.resolve()
    if not root.is_dir():
        parser.error(f"Results directory does not exist: {root}")
    if args.coordinated_v2:
        if args.example:
            parser.error("--coordinated-v2 does not use the legacy --example exporter")
        try:
            from .coordinated_metrics import collect_runs
        except ImportError:
            from coordinated_metrics import collect_runs
        document = collect_runs(root, load_root=args.load_root, scope=args.scope)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(document, indent=2, allow_nan=False) + "\n", encoding="utf-8")
        print(f"Included {len(document['runs'])} V2 runs with all outcomes")
        return
    if args.example:
        if root == output:
            parser.error("Example destination must differ from the source")
        export_example(root, output)
    else:
        rows, quality = collect(root, output, args.scope)
        write_csv(output, FIELDS, rows)
        write_csv(output.with_name(f"{output.stem}-quality.csv"), QUALITY_FIELDS, quality)
        print(f"Included {len(rows)} unique completed runs; {len(quality)} quality records")


if __name__ == "__main__":
    main()
