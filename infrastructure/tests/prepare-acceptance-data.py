"""Stage and verify replica placements for a dedicated acceptance lab.

Legacy calls retain the historical 6 MiB/s default-client fixture. V2 calls require
--schema-version 2 --client-quota preserve|none|explicit; explicit additionally needs
--quota-bytes-per-second. Use --payload-mib for a parameterized seed volume, a NEW
evidence directory, and the named task14 lab's owned workspace/results Compose
override/project.txt. Run cleanup-lab.sh before tearing down that lab to restore
owned quotas. --verify uses the original arguments and never rewrites fixture.json.
Live-write targets are a declared plan, not verified generator partition routing.
V2 --client-quota none seed deadlines scale with payload; this is a preparation allowance,
not an applied quota or a change to the experiment's measurement horizon.
"""

import argparse
from dataclasses import dataclass, replace
import importlib.util
import json
import math
import os
from pathlib import Path
import re
import subprocess
import time


ROOT = Path(__file__).resolve().parents[2]
RECORD_BYTES = 32 * 1024
MIB = 1024 * 1024
RACKS = {1: "zone-a", 2: "zone-b", 3: "zone-c", 4: "zone-a", 5: "zone-b", 6: "zone-c"}
PARTITION = re.compile(
    r"\bTopic:\s+(\S+)\s+Partition:\s+(\d+)\s+Leader:\s+(-?\d+)"
    r"\s+Replicas:\s*([\d,]+)\s+Isr:\s*([\d,]*)"
)
OFFSET = re.compile(r"^([^:\r\n]+):(\d+):(\d+)\r?$", re.MULTILINE)


@dataclass(frozen=True)
class Topic:
    name: str
    size_mib: int
    initial: tuple
    expected: tuple
    record_count: int | None = None

    @property
    def records(self):
        return self.record_count if self.record_count is not None else self.size_mib * MIB // RECORD_BYTES


def balanced(partitions):
    leaders = ((1, 2, 3), (2, 3, 1), (3, 1, 2))
    return tuple(leaders[partition % len(leaders)] for partition in range(partitions))


def skewed(name, size_mib, partitions):
    placement = balanced(partitions)
    return Topic(name, size_mib, tuple(replicas[:2] + (4,) for replicas in placement), placement)


FIXED = skewed("acceptance-fixed", 48, 6)
ADAPTIVE = skewed("acceptance-recovery", 256, 12)
SIGNALS = skewed("acceptance-signals", 128, 12)
POSITIVE = (
    Topic("acceptance-critical-small", 32, ((1, 2),), ((1, 6),)),
    Topic("acceptance-domain-repair", 64, ((1, 4, 2, 3),), ((1, 4, 2, 6),)),
    Topic("acceptance-normal-large", 128, ((1, 2, 3, 4),), ((1, 2, 3, 6),)),
)
NEGATIVE = Topic("acceptance-negative-safe", 32, ((1, 2, 3),) * 2, ((4, 2, 3),) * 2)
FINAL_FAILURE = Topic("final-recovery", 192, balanced(12),
                      ((1, 2, 6), (2, 1, 6), (4, 5, 6), (5, 4, 6)) * 3)
FINAL_POSITIVE = (
    Topic("final-critical", 32, ((1, 2, 3),), ((1, 4, 6),)),
    Topic("final-degraded", 96, ((1, 2, 3),), ((1, 2, 6),)),
    Topic("final-healthy", 32, ((4, 5, 3),), ((4, 5, 3),)),
)
FINAL_NEGATIVE = Topic("final-negative", 96, ((4, 2, 3),) * 6, ((4, 2, 3),) * 6)
SCENARIOS = {
    "smoke-fixed": (FIXED,),
    "smoke-adaptive-step": (ADAPTIVE,),
    "domain-positive": POSITIVE,
    "domain-negative": (NEGATIVE,),
    "metrics-stale": (SIGNALS,),
    "unsatisfiable": (SIGNALS,),
    "final-broker-failure": (FINAL_FAILURE,),
    "final-domain-positive": FINAL_POSITIVE,
    "final-domain-negative": (FINAL_NEGATIVE,),
}
BACKGROUND = {
    "acceptance-load": balanced(12),
    "__CruiseControlMetrics": ((1, 2, 3),),
    "__KafkaCruiseControlPartitionMetricSamples": ((1, 2, 3),),
    "__KafkaCruiseControlModelTrainingSamples": ((1, 2, 3),),
}


class Lab:
    def __init__(self):
        project = os.environ.get("COMPOSE_PROJECT_NAME", "")
        override = Path(os.environ.get("ACCEPTANCE_COMPOSE_OVERRIDE", ""))
        if not re.fullmatch(r"task14-[a-z0-9][a-z0-9-]*", project) or not override.is_absolute() or not override.is_file():
            raise RuntimeError("Expected a task14- Compose project and absolute ACCEPTANCE_COMPOSE_OVERRIDE")
        self.exec = [
            "docker", "compose", "--profile", "final", "-p", project,
            "-f", str(ROOT / "infrastructure/docker-compose.yml"), "-f", str(override),
            "exec", "-T", "-e", "KAFKA_HEAP_OPTS=-Xmx256m", "broker-1",
        ]

    def read_payload(self, topic, evidence):
        target = evidence / ("read-" + topic.name + ".payload")
        command = self.exec + ["/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server", "broker-1:9092",
                              "--topic", topic.name, "--from-beginning", "--max-messages", str(topic.records),
                              "--timeout-ms", "60000", "--property", "print.value=true", "--property", "line.separator="]
        # Stream to a temporary evidence file rather than holding a pilot dataset in memory.
        with target.open("wb") as output:
            reply = subprocess.run(command, stdout=output, stderr=subprocess.PIPE, timeout=max(180, topic.records // 100), check=False)
        stderr = reply.stderr.decode("utf-8", errors="replace")
        (evidence / ("read-" + topic.name + ".log")).write_text(stderr, encoding="utf-8")
        actual_bytes = target.stat().st_size
        target.unlink()
        count = re.search(r"Processed a total of (\d+) messages", stderr)
        if reply.returncode or count is None or int(count.group(1)) != topic.records:
            raise RuntimeError("Payload read did not confirm all fixture records: " + stderr[-1200:])
        return {"records": int(count.group(1)), "payloadBytes": actual_bytes}

    def passport(self, containers):
        brokers = {}
        for info in containers:
            name = (info.get("Config", {}).get("Labels") or {}).get("com.docker.compose.service", "")
            if not re.fullmatch(r"broker-[1-6]", name):
                continue
            reply = subprocess.run(self.exec[:-1] + [name, "df", "-P", "-B1", "/var/lib/kafka/data"],
                                   capture_output=True, text=True, timeout=30)
            free = None
            lines = reply.stdout.splitlines()
            if reply.returncode == 0 and len(lines) >= 2 and len(lines[-1].split()) >= 4:
                value = lines[-1].split()[3]
                free = int(value) if value.isdigit() else None
            resources = info.get("HostConfig", {})
            brokers[name] = {"containerId": info["Id"], "cpu": {key: resources.get(key)
                for key in ("NanoCpus", "CpuPeriod", "CpuQuota")}, "availableDataFilesystemBytes": free,
                "diskSource": "CONTAINER_DF_BYTES" if free is not None else "UNKNOWN"}
        return {"schemaVersion": 2, "brokers": brokers, "kafkaToolVersion": self.run(["/opt/kafka/bin/kafka-topics.sh", "--version"]).strip(),
                "serverVersion": None, "serverVersionSource": "NOT_QUERIED"}

    def run(self, args, data=None, timeout=90):
        result = subprocess.run(self.exec + args, input=data, capture_output=True, text=True, timeout=timeout)
        if result.returncode:
            raise RuntimeError(f"{args[0]} exited {result.returncode}: {(result.stdout + result.stderr).strip()[-1600:]}")
        return result.stdout

    def kafka(self, tool, *args):
        return self.run([f"/opt/kafka/bin/kafka-{tool}.sh", "--bootstrap-server", "broker-1:9092", *args])

    def with_json(self, tool, payload, *args):
        command = 'file=$(mktemp); trap \'rm -f -- "$file"\' EXIT; cat > "$file"; "$@" "$file"'
        return self.run(
            ["bash", "-eu", "-c", command, "acceptance-json", f"/opt/kafka/bin/kafka-{tool}.sh",
             "--bootstrap-server", "broker-1:9092", *args],
            data=json.dumps(payload),
        )

    def create(self, name, placement, *configs):
        assignment = ",".join(":".join(map(str, replicas)) for replicas in placement)
        self.kafka("topics", "--create", "--topic", name, "--replica-assignment", assignment, *configs)

    def describe(self, names):
        output = self.kafka("topics", "--describe", "--topic", topic_pattern(names))
        return [
            {"topic": topic, "partition": int(partition), "leader": int(leader),
             "replicas": list(map(int, replicas.split(","))), "isr": list(map(int, isr.split(","))) if isr else []}
            for topic, partition, leader, replicas, isr in PARTITION.findall(output)
        ]

    def idle(self):
        output = self.kafka("reassign-partitions", "--list")
        if "No partition reassignments found" not in output:
            raise RuntimeError(f"Expected no active reassignments, got {output.strip()}")
        return output


def topic_pattern(names):
    return "^(?:" + "|".join(re.escape(name) for name in names) + ")$"


def save(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")


def expected_rows(placements):
    return {(topic, partition): list(replicas)
            for topic, partitions in placements.items() for partition, replicas in enumerate(partitions)}


def matches(rows, expected, preferred):
    return len(rows) == len(expected) and {(row["topic"], row["partition"]) for row in rows} == set(expected) and all(
        expected.get((row["topic"], row["partition"])) == row["replicas"]
        and sorted(row["isr"]) == sorted(row["replicas"])
        and (not preferred or row["leader"] == row["replicas"][0])
        for row in rows
    )


def wait_for_placement(lab, placements, preferred):
    expected = expected_rows(placements)
    deadline = time.monotonic() + 300
    while True:
        rows = lab.describe(placements)
        if matches(rows, expected, preferred):
            return rows
        if time.monotonic() >= deadline:
            raise RuntimeError(f"Expected stable replica placement {expected}, got {rows}")
        time.sleep(3)


def verify_brokers(lab, evidence):
    output = lab.kafka("broker-api-versions")
    (evidence / "broker-racks.txt").write_text(output, encoding="utf-8")
    racks = {int(broker): rack for broker, rack in re.findall(r"\bid:\s+(\d+)\s+rack:\s+([^\s)]+)", output)}
    if racks != RACKS:
        raise RuntimeError(f"Expected six live brokers with racks {RACKS}, got {racks}")


def verify_data(lab, topics, evidence):
    output = lab.kafka("get-offsets", "--topic", topic_pattern(topic.name for topic in topics), "--time", "-1")
    offsets = {(name, int(partition)): int(offset) for name, partition, offset in OFFSET.findall(output)}
    measurements = {}
    for topic in topics:
        counts = [offsets.get((topic.name, i), 0) for i in range(len(topic.expected))]
        if any(count <= 0 for count in counts) or sum(counts) != topic.records:
            raise RuntimeError(f"Expected {topic.records} seeded records on {topic.name}, got {counts}")
        measurements[topic.name] = counts
    save(evidence / "seed-offsets.json", measurements)


def seed_properties(client_id):
    return {"client.id": client_id, "acks": "all", "enable.idempotence": True, "retries": 2147483647,
            "max.in.flight.requests.per.connection": 5, "delivery.timeout.ms": 30000, "request.timeout.ms": 10000,
            "buffer.memory": 33554432, "batch.size": 16384, "linger.ms": 0, "compression.type": "none",
            "partitioner.class": "org.apache.kafka.clients.producer.RoundRobinPartitioner"}


def prepare(lab, topics, evidence, quota_mode=None, client_id="replica-recovery-v2", quota_rate=None):
    lab.idle()
    verify_brokers(lab, evidence)
    existing = set(lab.kafka("topics", "--list").splitlines())
    required = {topic.name for topic in topics}
    obsolete = {topic.name for fixtures in SCENARIOS.values() for topic in fixtures} - required
    for name in sorted(existing & obsolete):
        lab.kafka("topics", "--delete", "--topic", name)
    for name, placement in BACKGROUND.items():
        if name not in existing:
            configs = ("--config", "retention.bytes=8388608", "--config", "segment.bytes=2097152") if name == "acceptance-load" else ()
            lab.create(name, placement, *configs)

    if quota_mode is not None and any(topic.name in existing for topic in topics):
        output = lab.kafka("get-offsets", "--topic", topic_pattern(topic.name for topic in topics), "--time", "-1")
        offsets = {(name, int(partition)): int(offset) for name, partition, offset in OFFSET.findall(output)}
        for topic in topics:
            if topic.name in existing and sum(offsets.get((topic.name, i), 0) for i in range(len(topic.expected))) != topic.records:
                lab.kafka("topics", "--delete", "--topic", topic.name)
                deadline = time.monotonic() + 60
                while topic.name in lab.kafka("topics", "--list").splitlines():
                    if time.monotonic() >= deadline:
                        raise RuntimeError("Timed out deleting an obsolete payload fixture")
                    time.sleep(1)
                existing.remove(topic.name)
    new_topics = [topic for topic in topics if topic.name not in existing]
    quota = ("--entity-type", "clients", "--entity-default")
    if quota_mode is None and new_topics and "producer_byte_rate=" in lab.kafka("configs", "--describe", *quota):
        lab.kafka("configs", "--alter", *quota, "--delete-config", "producer_byte_rate")
    seed_deadlines = {}
    try:
        for topic in new_topics:
            lab.create(topic.name, topic.initial, "--config", "min.insync.replicas=1")
            sizing_rate = quota_rate if quota_rate is not None and quota_rate > 0 else \
                6 * MIB if quota_mode == "none" else None
            seed_timeout = max(240, math.ceil(topic.records * RECORD_BYTES / sizing_rate) * 3 + 60) \
                if sizing_rate is not None else 240
            seed_deadlines[topic.name] = dict(scope="PREPARATION_ONLY_NOT_MEASUREMENT_HORIZON",
                payloadBytes=topic.records * RECORD_BYTES, timeoutSeconds=seed_timeout,
                deadlineSizingRateBytesPerSecond=sizing_rate, clientQuotaMode=quota_mode,
                interpretation="Deadline sizing does not configure a client rate limit")
            save(evidence / "seed-deadlines.json", seed_deadlines)
            output = lab.run([
                "/opt/kafka/bin/kafka-producer-perf-test.sh", "--topic", topic.name,
                "--num-records", str(topic.records), "--record-size", str(RECORD_BYTES), "--throughput", "-1",
                "--producer-props", "bootstrap.servers=broker-1:9092", "acks=all",
                "partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner",
                *([f"{key}={str(value).lower() if isinstance(value, bool) else value}"
                   for key, value in seed_properties(client_id).items() if key not in {"acks", "partitioner.class"}]
                  if quota_mode is not None else []),
            ], timeout=seed_timeout)
            (evidence / f"seed-{topic.name}.log").write_text(output, encoding="utf-8")
    finally:
        if quota_mode is None:
            (evidence / "producer-quota.txt").write_text(
                lab.kafka("configs", "--alter", *quota, "--add-config", "producer_byte_rate=6291456"), encoding="utf-8")

    placements = {topic.name: topic.expected for topic in topics}
    expected = expected_rows(placements)
    current = {(row["topic"], row["partition"]): row["replicas"] for row in lab.describe(placements)}
    plan = {"version": 1, "partitions": [
        {"topic": topic, "partition": partition, "replicas": replicas, "log_dirs": ["any"] * len(replicas)}
        for (topic, partition), replicas in expected.items() if current.get((topic, partition)) != replicas
    ]}
    save(evidence / "reassignment.json", plan)
    if plan["partitions"]:
        output = lab.with_json("reassign-partitions", plan, "--execute", "--reassignment-json-file")
        (evidence / "reassignment-execute.txt").write_text(output, encoding="utf-8")
    rows = wait_for_placement(lab, placements, preferred=False)
    election = {"partitions": [
        {"topic": row["topic"], "partition": row["partition"]} for row in rows if row["leader"] != row["replicas"][0]
    ]}
    if election["partitions"]:
        output = lab.with_json("leader-election", election, "--election-type", "preferred", "--path-to-json-file")
        (evidence / "preferred-leaders.txt").write_text(output, encoding="utf-8")
    return wait_for_placement(lab, placements, preferred=True)


def manifest(scenario, topics):
    starts = [{"topic": topic.name, "partition": partition}
              for topic in topics for partition in range(len(topic.expected))]
    return {
        "scenario": scenario, "brokerRacks": RACKS, "faultBroker": 6,
        "topics": [{"topic": topic.name, "payloadBytes": topic.records * RECORD_BYTES, "records": topic.records,
                    "partitions": [{"partition": partition, "replicas": replicas}
                                   for partition, replicas in enumerate(topic.expected)]} for topic in topics],
        "expectedStarts": starts if scenario.startswith("domain-") else [],
    }


def topics_for(scenario, payload_mib=None):
    topics = SCENARIOS[scenario]
    if payload_mib is None:
        return topics
    if type(payload_mib) is not int or payload_mib <= 0:
        raise ValueError("payload MiB must be a positive integer")
    total = payload_mib * MIB // RECORD_BYTES
    weights = [topic.records for topic in topics]
    denominator = sum(weights)
    counts = [total * weight // denominator for weight in weights]
    order = sorted(range(len(topics)), key=lambda i: (total * weights[i] % denominator, -i), reverse=True)
    for i in order[:total - sum(counts)]:
        counts[i] += 1
    if any(count < len(topic.expected) for topic, count in zip(topics, counts)):
        raise ValueError("payload must seed at least one record in every partition")
    return tuple(replace(topic, size_mib=count * RECORD_BYTES / MIB, record_count=count)
                 for topic, count in zip(topics, counts))


def parse_log_sizes(output, rows):
    document = None
    for line in output.splitlines():
        if line.strip().startswith("{"):
            try:
                document = json.loads(line)
            except json.JSONDecodeError:
                continue
    if not isinstance(document, dict) or not isinstance(document.get("brokers"), list):
        raise RuntimeError("Kafka log-dir output is not a complete JSON document")
    expected = {(broker, row["topic"], row["partition"]) for row in rows for broker in row["replicas"]}
    measured = {}
    for broker in document["brokers"]:
        for directory in broker.get("logDirs", []):
            if directory.get("error") is not None:
                raise RuntimeError("Kafka log-dir measurement reports an error")
            for partition in directory.get("partitions", []):
                name, separator, number = partition["partition"].rpartition("-")
                key = (broker["broker"], name, int(number)) if separator and number.isdigit() else None
                if key not in expected:
                    continue
                size = partition.get("size")
                if key in measured or type(size) is not int or size < 0 or partition.get("isFuture", False):
                    raise RuntimeError("duplicate, future or invalid replica log measurement")
                measured[key] = size
    if set(measured) != expected:
        raise RuntimeError("Kafka log-dir measurement is missing a fixture replica")
    return {"measuredReplicaLogBytes": sum(measured.values()),
            "measuredLeaderLogBytes": sum(measured[(row["leader"], row["topic"], row["partition"])] for row in rows),
            "replicas": [{"broker": broker, "topic": topic, "partition": partition, "logBytes": size}
                         for (broker, topic, partition), size in sorted(measured.items())]}


def manifest_v2(scenario, topics, *, quota_mode, measurements=None, client_id="replica-recovery-v2", quota_report=None):
    logical = sum(topic.records * RECORD_BYTES for topic in topics)
    return {**manifest(scenario, topics), "schemaVersion": 2, "clientId": client_id, "clientQuotaMode": quota_mode,
            "recordBytes": RECORD_BYTES, "plannedPayloadBytes": logical, "logicalPayloadBytes": logical,
            "measuredPayloadBytes": None if measurements is None else measurements["measuredPayloadBytes"],
            "measuredReplicaLogBytes": None if measurements is None else measurements["measuredReplicaLogBytes"],
            "measuredLeaderLogBytes": None if measurements is None else measurements["measuredLeaderLogBytes"],
            "actualPlacement": None if measurements is None else measurements.get("actualPlacement"),
            "byteSemantics": {"plannedPayloadBytes": "requested seed payload", "logicalPayloadBytes": "records times recordBytes",
                              "measuredPayloadBytes": "read consumer values only", "measuredReplicaLogBytes": "Kafka log sizes summed across replicas"},
            "quota": quota_report, "liveWriteTargets": [{"topic": topic.name, "partition": partition}
                for topic in topics for partition, replicas in enumerate(topic.expected) if 6 in replicas],
            "liveWriteRoutingVerified": False}


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--verify", action="store_true")
    modes.add_argument("--snapshot", action="store_true")
    parser.add_argument("scenario", choices=SCENARIOS)
    parser.add_argument("evidence", type=Path)
    parser.add_argument("--schema-version", type=int, choices=[1, 2], default=1)
    parser.add_argument("--payload-mib", type=int)
    parser.add_argument("--client-quota", choices=["preserve", "none", "explicit"])
    parser.add_argument("--quota-bytes-per-second", type=int)
    parser.add_argument("--client-id", default="replica-recovery-v2")
    args = parser.parse_args(argv)
    v2 = args.schema_version == 2 or args.payload_mib is not None or args.client_quota is not None
    if v2 and args.client_quota is None:
        parser.error("V2 fixtures require an explicit --client-quota policy")
    if args.client_quota == "explicit" and (args.quota_bytes_per_second is None or args.quota_bytes_per_second <= 0):
        parser.error("explicit mode requires a positive --quota-bytes-per-second")
    if args.client_quota != "explicit" and args.quota_bytes_per_second is not None:
        parser.error("--quota-bytes-per-second is only valid for explicit mode")
    if args.payload_mib is not None and args.payload_mib <= 0 or not args.client_id.strip():
        parser.error("positive payload and nonblank client ID required")
    args.schema_version = 2 if v2 else 1
    return args


def quota_module():
    spec = importlib.util.spec_from_file_location("fixture_quota_policy", ROOT / "infrastructure/scripts/client-quota-policy.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def main():
    args = parse_args()
    evidence = args.evidence.resolve()
    evidence.mkdir(parents=True, exist_ok=True)
    topics = topics_for(args.scenario, args.payload_mib)
    placements = {topic.name: topic.expected for topic in topics}
    lab = Lab()
    quota_report = None
    if args.schema_version == 2 and not args.snapshot:
        policy = quota_module()
        manager = policy.QuotaPolicy(policy.QuotaLab(), policy.state_path(os.environ.get("COMPOSE_PROJECT_NAME", "")))
        if args.verify:
            manager.lab.identity()
            original = json.loads((evidence / "fixture.json").read_text())
            if original.get("schemaVersion") != 2 or original.get("clientId") != args.client_id \
                    or original.get("clientQuotaMode") != args.client_quota \
                    or original.get("logicalPayloadBytes") != sum(topic.records * RECORD_BYTES for topic in topics):
                raise RuntimeError("V2 verification arguments do not match the immutable fixture manifest")
            entries, callback = manager.lab.read()
            quota_report = manager.report(args.client_quota, entries, callback,
                policy.audit.effective_quota(entries, args.client_id, "ANONYMOUS", callback_class=callback))
            effective = quota_report["effective"]
            if args.client_quota == "none" and (not effective["complete"]
                    or any(value != "unlimited" for value in effective["sources"].values())) \
                    or args.client_quota == "explicit" and (not effective["complete"]
                    or effective["producer_byte_rate"] != args.quota_bytes_per_second):
                raise RuntimeError("V2 effective quota drift before submission")
        else:
            if (evidence / "fixture.json").exists():
                raise RuntimeError("V2 fixture requires a fresh evidence directory; historical manifests are immutable")
            quota_report = manager.apply(args.client_quota, args.client_id, args.quota_bytes_per_second)
        save(evidence / ("quota-audit-verified.json" if args.verify else "quota-audit.json"), quota_report)
    if args.snapshot:
        rows = lab.describe(placements)
        save(evidence / "placement-after.json", rows)
        if {(row["topic"], row["partition"]) for row in rows} != set(expected_rows(placements)):
            raise RuntimeError(f"Incomplete replica placement snapshot {rows}")
        return
    if args.verify:
        verify_brokers(lab, evidence)
        rows = lab.describe(placements)
        if not matches(rows, expected_rows(placements), preferred=True):
            raise RuntimeError(f"Fixture drift before submission: {rows}")
        output = "verified-placement.json"
    else:
        rows = prepare(lab, topics, evidence, args.client_quota, args.client_id,
                       None if quota_report is None else quota_report["effective"]["producer_byte_rate"])
        output = "placement-before.json"
    save(evidence / output, rows)
    background = lab.describe(BACKGROUND)
    save(evidence / "background-placement.json", background)
    if not matches(background, expected_rows(BACKGROUND), preferred=False):
        raise RuntimeError(f"Unexpected background topic placement: {background}")
    (evidence / "reassignments-before.txt").write_text(lab.idle(), encoding="utf-8")
    verify_data(lab, topics, evidence)
    if args.schema_version == 2:
        reads = {topic.name: lab.read_payload(topic, evidence) for topic in topics}
        if any(reads[topic.name]["payloadBytes"] != topic.records * RECORD_BYTES for topic in topics):
            raise RuntimeError("read payload size differs from logical seed payload")
        sizes = parse_log_sizes(lab.kafka("log-dirs", "--describe", "--broker-list", "1,2,3,4,5,6",
                                        "--topic-list", ",".join(topic.name for topic in topics)), rows)
        measurements = {**sizes, "measuredPayloadBytes": sum(value["payloadBytes"] for value in reads.values()),
                        "payloadReads": reads, "actualPlacement": rows}
        suffix = "-verified" if args.verify else ""
        save(evidence / ("measured-bytes" + suffix + ".json"), measurements)
        save(evidence / ("producer" + suffix + ".json"), {"schemaVersion": 2, "scope": "FIXTURE_SEED_PRODUCER", "clientId": args.client_id,
             "properties": seed_properties(args.client_id), "messageSizeBytes": RECORD_BYTES,
             "producerThrottleDiagnostics": None, "diagnosticsSource": "NOT_MEASURED"})
        save(evidence / ("environment" + suffix + ".json"), lab.passport(manager.lab.verified_containers))
        document = manifest_v2(args.scenario, topics, quota_mode=args.client_quota, measurements=measurements,
                               client_id=args.client_id, quota_report=quota_report)
        save(evidence / ("fixture-verified.json" if args.verify else "fixture.json"), document)
    else:
        save(evidence / "fixture.json", manifest(args.scenario, topics))
    print(f"Verified {args.scenario} data and placement in {evidence}")


if __name__ == "__main__":
    main()
