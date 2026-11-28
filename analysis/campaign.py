"""Freeze the final experiment order and render one verified configuration at a time."""

import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import random
import re

import yaml


ROOT = Path(__file__).resolve().parents[1]
SCENARIOS = ROOT / "infrastructure/scenarios"
METHODS = SCENARIOS / "variants/methods.yaml"
PROFILES = ROOT / "infrastructure/profiles"
FIXTURES = {
    "broker-failure-constant": "final-broker-failure",
    "broker-failure-step-network": "final-broker-failure",
    "broker-failure-burst-disk": "final-broker-failure",
    "domain-positive-step": "final-domain-positive",
    "domain-negative-step": "final-domain-negative",
    "combined-degradation-scheduled": "final-broker-failure",
}
ORDER_SEED = 20260910
FIELDS = ("order", "scope", "scenarioFile", "scenario", "method", "seed", "repetition", "inputSha256")


def load(path):
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def configured_profiles(spec):
    resources = spec["resources"]
    return list(dict.fromkeys([resources["profile"], *(entry["profile"] for entry in resources.get("schedule", []))]))


def input_digest(slug, spec):
    paths = [SCENARIOS / "final" / f"{slug}.yaml", METHODS,
             ROOT / "infrastructure/tests/prepare-acceptance-data.py",
             *(PROFILES / f"{profile}.yaml" for profile in configured_profiles(spec))]
    content = b"".join(hashlib.sha256(path.read_bytes()).digest() for path in paths)
    return hashlib.sha256(content).hexdigest()


def plan(scope):
    methods = list(load(METHODS)) if scope == "final" else ["fixed-tuned"]
    repeats = range(1, 6) if scope == "final" else [1]
    rows = []
    for slug in FIXTURES:
        spec = load(SCENARIOS / "final" / f"{slug}.yaml")
        digest = input_digest(slug, spec)
        for method in methods:
            for repetition in repeats:
                rows.append(dict(scope=scope, scenarioFile=slug, scenario=spec["name"], method=method,
                                 seed=ORDER_SEED + repetition, repetition=repetition, inputSha256=digest))
    random.Random(ORDER_SEED).shuffle(rows)
    return [dict(order=order, **row) for order, row in enumerate(rows, 1)]


def read_order(path):
    with path.open(encoding="utf-8", newline="") as file:
        rows = list(csv.DictReader(file))
    if not rows or rows[0].get("scope") not in {"pilot", "final"}:
        raise ValueError("Order file must be generated with campaign.py plan")
    expected = [{key: str(value) for key, value in row.items()} for row in plan(rows[0]["scope"])]
    if rows != expected:
        raise ValueError("Order file or frozen experiment inputs differ from the plan")
    return rows


def admitted_scenarios(evidence):
    rows = read_order(evidence / "order.csv")
    if rows[0]["scope"] != "pilot":
        raise ValueError("Pilot evidence must contain the six-case pilot order")
    remaining = evidence / "runtime/remaining-docker-resources.txt"
    if not remaining.is_file() or remaining.stat().st_size:
        raise ValueError("Pilot Docker cleanup is unverified")
    expected = {int(row["order"]): row for row in rows}
    admitted = set()
    rejected = set()
    with (evidence / "run-index.jsonl").open(encoding="utf-8") as file:
        for line in file:
            run = json.loads(line)
            planned = expected[run["order"]]
            if (run.get("verified") is not True or run.get("finalState") != "COMPLETED"
                    or any(run.get(key) != planned[key] for key in ("scope", "scenario", "method", "inputSha256"))
                    or run["order"] in admitted):
                raise ValueError("Pilot index does not match its verified order")
            admitted.add(run["order"])
    blocked_path = evidence / "blocked.tsv"
    if blocked_path.is_file():
        with blocked_path.open(encoding="utf-8") as file:
            for row in csv.reader(file, delimiter="\t"):
                order, scenario, profile = row
                number = int(order)
                planned = expected[number]
                spec = load(SCENARIOS / "final" / f'{planned["scenarioFile"]}.yaml')
                if scenario != planned["scenario"] or profile not in configured_profiles(spec):
                    raise ValueError("Pilot admission record does not match its scenario")
                rejected.add(number)
    if admitted & rejected or admitted | rejected != set(expected):
        raise ValueError("Every pilot case needs a verified outcome or a blocked profile")
    return {expected[number]["scenario"] for number in admitted}


def render(row):
    spec = load(SCENARIOS / "final" / f'{row["scenarioFile"]}.yaml')
    spec["seed"] = int(row["seed"])
    recovery = load(METHODS)[row["method"]]["recovery"]
    execution = recovery.pop("execution")
    spec["recovery"].update(recovery)
    spec["recovery"]["execution"].update(execution)
    metadata = {key: row[key] for key in ("scenario", "method", "scope", "inputSha256")}
    metadata.update({key: int(row[key]) for key in ("order", "seed", "repetition")})
    metadata["verified"] = False
    return spec, metadata


def task_order(executor_log, task_id, proof):
    pattern = re.compile(r"(\d{4}-\d\d-\d\dT\S+).*EXE_ID: (\d+),.*\{([\w.-]+)-(\d+), oldLeader:")
    fixture = json.loads((proof / "fixture.json").read_text(encoding="utf-8"))
    placement = json.loads((proof / "verified-placement.json").read_text(encoding="utf-8"))
    risk = {}
    for partition in placement:
        copies = [broker for broker in partition["isr"] if broker != fixture["faultBroker"]]
        domains = {fixture["brokerRacks"][str(broker)] for broker in copies}
        level = "CRITICAL" if len(copies) <= 1 or len(domains) <= 1 else "DEGRADED" if len(domains) < 3 else "NORMAL"
        risk[partition["topic"], partition["partition"]] = level
    starts = []
    with executor_log.open(encoding="utf-8") as log:
        for line in log:
            if f"User task {task_id}: Starting inter-broker task " not in line:
                continue
            timestamp, number, topic, partition = pattern.search(line).groups()
            key = topic, int(partition)
            starts.append(dict(timestamp=timestamp, executionId=int(number), topic=topic, partition=key[1],
                               riskLevel=risk.get(key), line=line.strip()))
    if not starts:
        raise ValueError("Executor has no task starts for the submitted recovery")
    return dict(userTaskId=task_id, riskSource="verified fixture after broker fencing", starts=starts)


def write_json(path, data):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    temporary.replace(path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "batch", "render", "ordering", "record"))
    parser.add_argument("path", type=Path)
    parser.add_argument("extra", nargs="*")
    parser.add_argument("--pilot", action="store_true")
    parser.add_argument("--pilot-evidence", type=Path)
    parser.add_argument("--excluded", type=Path)
    parser.add_argument("--repetition", type=int, choices=range(1, 6),
                        help="Select one paired repetition from the frozen final order (batch only)")
    args = parser.parse_args()
    if args.repetition is not None and args.action != "batch":
        parser.error("--repetition is supported only for batch")
    if args.action == "plan":
        args.path.parent.mkdir(parents=True, exist_ok=True)
        with args.path.open("x", encoding="utf-8", newline="") as file:
            writer = csv.DictWriter(file, fieldnames=FIELDS, lineterminator="\n")
            writer.writeheader()
            writer.writerows(plan("pilot" if args.pilot else "final"))
    elif args.action == "batch":
        rows = read_order(args.path)
        start, end = map(int, args.extra) if args.extra else (1, len(rows))
        if not 1 <= start <= end <= len(rows):
            parser.error("invalid order range")
        batch = rows[start - 1:end]
        if args.repetition is not None:
            if rows[0]["scope"] != "final":
                parser.error("--repetition requires a final order")
            batch = [row for row in batch if int(row["repetition"]) == args.repetition]
        if args.pilot_evidence:
            if rows[0]["scope"] != "final" or args.excluded is None:
                parser.error("--pilot-evidence requires a final order and --excluded")
            admitted = admitted_scenarios(args.pilot_evidence)
            excluded = [row for row in batch if row["scenario"] not in admitted]
            with args.excluded.open("x", encoding="utf-8", newline="") as file:
                writer = csv.DictWriter(file, fieldnames=FIELDS, lineterminator="\n")
                writer.writeheader()
                writer.writerows(excluded)
            batch = [row for row in batch if row["scenario"] in admitted]
        if not batch:
            parser.error("no admitted cases in this range")
        for row in batch:
            slug = row["scenarioFile"]
            spec = load(SCENARIOS / "final" / f"{slug}.yaml")
            print("\t".join((row["order"], row["scope"], row["scenario"], FIXTURES[slug],
                             ",".join(configured_profiles(spec)))))
    elif args.action == "render":
        number, directory = args.extra
        spec, metadata = render(read_order(args.path)[int(number) - 1])
        proof = Path(directory)
        write_json(proof / "input.json", spec)
        write_json(proof / "campaign.json", metadata)
    elif args.action == "ordering":
        task, proof = args.extra
        directory = Path(proof)
        write_json(directory / "ordering.json", task_order(args.path, task, directory))
    else:
        directory, verified = args.extra
        proof = args.path.resolve()
        target = Path(directory).resolve()
        metadata = json.loads((proof / "campaign.json").read_text(encoding="utf-8"))
        metadata.update(verified=verified == "true", proofDir=os.path.relpath(proof, target))
        metadata["hostLoad"] = float((proof / "host-load.txt").read_text(encoding="utf-8"))
        write_json(target / "campaign.json", metadata)


if __name__ == "__main__":
    main()
