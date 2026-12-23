#!/usr/bin/env python3
"""Read-only pilot planning, immutable input capture and resource admission."""
import argparse
import hashlib
import importlib.util
import json
from pathlib import Path
import shutil

import yaml

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_PROTOCOL = ROOT / "docs/experiments/coordinated-v2/pilot-protocol.yaml"
SCENARIOS = ROOT / "infrastructure/scenarios/coordinated-v2"
CASES = ("no-recovery", "r-step", "c-step", "dataset-duration")
MIB, GIB = 1024**2, 1024**3


def sha(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def plan(case, protocol_path, output, payload_mib=None):
    if case not in CASES:
        raise ValueError("unknown pilot case")
    protocol_path = Path(protocol_path).resolve()
    if not protocol_path.is_file() or protocol_path.stat().st_size > 65536:
        raise ValueError("bounded protocol file required")
    protocol = yaml.safe_load(protocol_path.read_text(encoding="utf-8"))
    if not isinstance(protocol, dict) or protocol.get("schemaVersion") != 1 \
            or protocol.get("scope") != "ACTUATOR_PILOT_NOT_ADAPTIVE_EFFICACY" \
            or not isinstance(protocol.get("revision"), str) or not protocol["revision"]:
        raise ValueError("explicit versioned pilot protocol required")
    if protocol.get("rateStepsMiBps") != [1, 2, 4, 1] or protocol.get("concurrencySteps") != [1, 2, 3, 1] \
            or protocol.get("fixedConcurrencyForRate") != 2 or protocol.get("fixedRateMiBpsForConcurrency") != 1:
        raise ValueError("protocol must retain the declared isolated four-step stimulus")
    hold = protocol.get("stepHoldSeconds")
    if type(hold) is not int or not 1 <= hold <= 300:
        raise ValueError("pilot hold must be an explicit integer in 1..300 seconds")
    if protocol.get("resourceBudget") != dict(replicationFactor=3, replicaOverheadRatio=.15,
                                              readbackReserveRatio=1.0, logReserveGiB=1, freeReserveGiB=3):
        raise ValueError("unsupported protocol resource budget")
    entry = protocol["cases"][case]
    payload = entry["payloadMiB"]
    if type(payload) is not int or not 1 <= payload <= 4096:
        raise ValueError("protocol payload must be 1..4096 MiB")
    if payload_mib is not None and (type(payload_mib) is not int or not 1 <= payload_mib <= 4096):
        raise ValueError("payload must be an integer in 1..4096 MiB")
    if payload_mib is not None and payload_mib != payload:
        raise ValueError("change payload in a newly named protocol revision before the attempt")
    output = Path(output).resolve()
    if output.exists():
        raise ValueError("fresh pilot output required")
    scenario_path = (SCENARIOS / entry["scenario"]).resolve()
    if not scenario_path.is_relative_to(SCENARIOS.resolve()) or not scenario_path.is_file():
        raise ValueError("pilot scenario must be an owned scenario file")
    scenario = yaml.safe_load(scenario_path.read_text(encoding="utf-8"))
    if scenario.get("schemaVersion") != 2 or scenario["resources"]["profile"] != entry["resourceProfile"] \
            or scenario["load"]["clientId"] != "replica-recovery-v2" \
            or scenario["measurement"]["phaseAnchor"] != "RECOVERY_STARTED":
        raise ValueError("scenario and protocol do not agree")
    profile = None
    if case in ("r-step", "c-step"):
        if scenario["recovery"]["control"]["mode"] != "COORDINATED" \
                or scenario["measurement"]["noRecoveryControl"]:
            raise ValueError("scripted pilot requires its explicit coordinated input")
        profile = dict(schemaVersion=1, kind="ACTUATOR_PILOT", revision=protocol["revision"],
                       protocolSha256=sha(protocol_path), coordinate="RATE" if case == "r-step" else "CONCURRENCY",
                       holdSeconds=protocol["stepHoldSeconds"],
                       steps=[dict(rateBytesPerSecond=r * MIB, concurrency=c) for r, c in
                              ([(r, 2) for r in protocol["rateStepsMiBps"]] if case == "r-step" else
                               [(1, c) for c in protocol["concurrencySteps"]])])
        control = scenario["recovery"]["control"]
        if profile["steps"][0] != dict(rateBytesPerSecond=control["throttle"]["initialBytesPerSecond"],
                                      concurrency=control["concurrency"]["initial"]):
            raise ValueError("first pilot step must match the source initial profile")
    elif scenario["recovery"]["control"]["mode"] != "FIXED" \
            or scenario["measurement"]["noRecoveryControl"] != (case == "no-recovery"):
        raise ValueError("fixed control/duration input must not enable scripted actuation")
    return dict(schemaVersion=1, case=case, scope=protocol["scope"], revision=protocol["revision"],
                protocolPath=str(protocol_path), protocolSha256=sha(protocol_path),
                scenarioPath=str(scenario_path), scenarioSha256=sha(scenario_path), scenario=scenario,
                payloadMiB=payload, resourceProfile=entry["resourceProfile"], pilotProfile=profile,
                fixture=dict(scenario="final-broker-failure", schemaVersion=2, clientQuotaMode="none"),
                minimumCopySeconds=entry.get("minimumCopySeconds"),
                observerAvailable=case in ("r-step", "c-step"))


def resource_budget(payload_mib, host_free_bytes, data_free_bytes=None):
    if type(payload_mib) is not int or not 1 <= payload_mib <= 4096 \
            or type(host_free_bytes) is not int or host_free_bytes < 0 \
            or data_free_bytes is not None and (type(data_free_bytes) is not int or data_free_bytes < 0):
        raise ValueError("nonnegative measured free bytes and bounded payload required")
    replica_bytes = int(payload_mib * MIB * 3 * 1.15)
    readback_bytes = payload_mib * MIB
    required = replica_bytes + readback_bytes + 4 * GIB
    data_required = replica_bytes + GIB
    reasons = []
    if host_free_bytes < required:
        reasons.append("HOST_FREE_SPACE_INSUFFICIENT")
    if data_free_bytes is not None and data_free_bytes < data_required:
        reasons.append("DATA_VOLUME_FREE_SPACE_INSUFFICIENT")
    return dict(schemaVersion=1, payloadMiB=payload_mib, replicationFactor=3, replicaOverheadRatio=.15,
                readbackReserveRatio=1.0, readbackReserveBytes=readback_bytes,
                logReserveBytes=GIB, hostFreeReserveBytes=3*GIB, requiredBytes=required,
                requiredDataBytes=data_required, hostFreeBytes=host_free_bytes, dataFreeBytes=data_free_bytes,
                admitted=not reasons, reasons=reasons,
                interpretation="Conservative storage admission before seeding, not a throughput guarantee")


def prepare(value, output):
    output = Path(output)
    if output.exists():
        raise ValueError("fresh pilot output required")
    protocol = Path(value["protocolPath"])
    scenario = Path(value["scenarioPath"])
    if sha(protocol) != value["protocolSha256"] or sha(scenario) != value["scenarioSha256"]:
        raise ValueError("declared inputs changed before capture")
    output.mkdir(parents=True)
    (output / "protocol.yaml").write_bytes(protocol.read_bytes())
    (output / "protocol.sha256").write_text(value["protocolSha256"] + "  protocol.yaml\n", encoding="utf-8")
    for name, body in (("plan.json", value), ("input.json", value["scenario"])):
        (output / name).write_text(json.dumps(body, indent=2) + "\n", encoding="utf-8")
    if value["pilotProfile"] is not None:
        (output / "pilot-actuator.json").write_text(json.dumps(value["pilotProfile"], indent=2)+"\n", encoding="utf-8")


def capture_runner_artifacts(output, experiment):
    """Keep the real Runner result; copy owned load files only if Runner links them."""
    output, experiment = Path(output), Path(experiment)
    if not experiment.resolve().is_relative_to((output / "runtime/experiments").resolve()):
        raise ValueError("Runner artifact directory is outside this pilot runtime")
    record = json.loads((experiment / "experiment.json").read_text())
    matches = list((output / "runtime/load-output").rglob("requests.csv"))
    for path in matches:
        # A fresh runtime has one load session; never combine files from other runs.
        if len(matches) != 1:
            raise ValueError("unique owned load request archive required")
        if not (experiment / "requests.csv").exists():
            shutil.copyfile(path, experiment / "requests.csv")
        for name in ("source-completion.json", "planned-totals.json"):
            source = path.parent / name
            if source.is_file() and not (experiment / name).exists():
                shutil.copyfile(source, experiment / name)
    return record


def resource_snapshot(profile):
    """Read actual owned-container settings; unavailable values remain unavailable."""
    if profile not in ("normal", "v2-disk-only"):
        raise ValueError("unsupported pilot resource profile")
    spec = importlib.util.spec_from_file_location("pilot_resource_readback", ROOT / "infrastructure/scripts/lab-resources.py")
    resources = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(resources)
    data, digest = resources.profile(profile)
    containers = resources.containers()
    metadata = resources.metadata(data, digest, containers)
    calibration_verified = True
    calibration_error = None
    try:
        resources.admission(metadata)
    except resources.Unsupported as error:
        calibration_verified = False
        calibration_error = str(error)
    brokers = {}
    for name, info in containers.items():
        readback = dict(containerId=info["Id"], running=info["State"].get("Running"),
            resources={key:info["HostConfig"].get(key) for key in
                ("NanoCpus", "CpuPeriod", "CpuQuota", "BlkioDeviceReadBps", "BlkioDeviceWriteBps")},
            network={}, ioMax=None)
        target = metadata["brokers"].get(name)
        if not info["State"].get("Running"):
            readback["unavailable"] = "BROKER_STOPPED"
            brokers[name] = readback
            continue
        if target is None:
            reply = resources.execute(info["Id"], "ip", "-j", "link", "show", timeout=10)
            interfaces = [link["ifname"] for link in json.loads(reply.stdout) if link["ifname"].startswith("eth")]
        else:
            interfaces = target["interfaces"]
        for interface in interfaces:
            reply = resources.execute(info["Id"], "tc", "-j", "-s", "qdisc", "show", "dev", interface, check=False, timeout=10)
            readback["network"][interface] = dict(exitCode=reply.returncode, raw=reply.stdout, stderr=reply.stderr)
            if reply.returncode == 0:
                # The actual command uses JSON, retained alongside its exact bytes.
                try:
                    readback["network"][interface]["qdiscs"] = json.loads(reply.stdout)
                except ValueError:
                    readback["network"][interface]["qdiscs"] = None
        reply = resources.execute(info["Id"], "cat", "/sys/fs/cgroup/io.max", check=False, timeout=10)
        readback["ioMax"] = dict(exitCode=reply.returncode, raw=reply.stdout, stderr=reply.stderr)
        brokers[name] = readback
    return dict(schemaVersion=1, provenance="LIVE_OWNED_CONTAINER_RESOURCE_READBACK",
                metadata=metadata, brokers=brokers, capacityMeasured=False,
                calibrationVerified=calibration_verified, calibrationError=calibration_error,
                interpretation="Resource settings and raw readbacks; capacity requires separate calibration")


def resource_admission(snapshot):
    """Qualify observed settings; retain raw readbacks for independent analysis."""
    metadata = snapshot["metadata"]
    profile = metadata["profile"]
    reasons = []
    if set(snapshot.get("brokers", {})) != {f"broker-{i}" for i in range(1, 7)}:
        reasons.append("INCOMPLETE_BROKER_RESOURCE_READBACK")
    targets = set(metadata["brokers"])
    for name, read in snapshot.get("brokers", {}).items():
        if not read.get("containerId"):
            reasons.append(name + ":CONTAINER_ID_UNKNOWN")
        caps = read.get("resources", {})
        nano, period, quota = (caps.get(key) for key in ("NanoCpus", "CpuPeriod", "CpuQuota"))
        cpu = nano / 1e9 if isinstance(nano, int) and nano > 0 else \
            quota / period if isinstance(quota, int) and quota > 0 and isinstance(period, int) and period > 0 else None
        if cpu != profile["cpu"]["cpus"]:
            reasons.append(name + ":CPU_LIMIT_UNCONFIRMED")
        if not read.get("running"):
            if name != "broker-6":
                reasons.append(name + ":UNEXPECTED_STOPPED_BROKER")
            continue
        network = read.get("network", {})
        if not network or any(row.get("exitCode") != 0 or not row.get("qdiscs")
                              or any(q.get("kind") != "noqueue" for q in row["qdiscs"]) for row in network.values()):
            reasons.append(name + ":NORMAL_NETWORK_UNCONFIRMED")
        io = read.get("ioMax") or {}
        if io.get("exitCode") != 0:
            reasons.append(name + ":IO_LIMIT_READBACK_UNAVAILABLE")
            continue
        limits = {line.split()[0]:dict(item.split("=", 1) for item in line.split()[1:])
                  for line in io.get("raw", "").splitlines() if line.strip()}
        expected = profile["disk"] if name in targets else {"readMiBps":None,"writeMiBps":None}
        if any(value is not None for value in expected.values()):
            device = metadata["brokers"][name]["device"]
            actual = limits.get(device, {})
            for key, direction in (("rbps", "readMiBps"), ("wbps", "writeMiBps")):
                wanted = "max" if expected[direction] is None else str(int(expected[direction] * MIB))
                if actual.get(key) != wanted:
                    reasons.append(name + ":DISK_LIMIT_UNCONFIRMED")
        elif any(value != "max" for entry in limits.values() for value in entry.values()):
            reasons.append(name + ":UNEXPECTED_DISK_LIMIT")
    if snapshot.get("calibrationVerified") is not True:
        reasons.append("FRESH_RESOURCE_CALIBRATION_UNCONFIRMED")
    disk = profile["name"] == "v2-disk-only"
    return dict(schemaVersion=1, profile=profile["name"], admitted=not reasons, runtimeVerified=not reasons,
                reasons=reasons, environment=dict(hostIdentity=metadata["hostIdentity"],
                    brokers={n:r.get("containerId") for n,r in snapshot["brokers"].items()}),
                resourceReadbackPath="resource-readback.json",
                resourceReadbackWindowPath="resource-readback-window.json",
                calibrationPath="disk-calibration" if disk else None,
                admissionSnapshotPath="disk-calibration/admission-snapshot.json" if disk else None,
                capacityMeasured=False if not disk else snapshot.get("calibrationVerified") is True,
                interpretation="Measured settings and fresh admission; not an industrial-capacity claim")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("plan", "prepare", "budget", "capture", "resources", "admission"))
    parser.add_argument("--case", choices=CASES)
    parser.add_argument("--protocol", type=Path, default=DEFAULT_PROTOCOL)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--payload-mib", type=int)
    parser.add_argument("--data-free-bytes", type=int)
    parser.add_argument("--experiment", type=Path)
    parser.add_argument("--profile", choices=("normal", "v2-disk-only"), default="normal")
    args = parser.parse_args(argv)
    try:
        if args.command in ("plan", "prepare"):
            value = plan(args.case, args.protocol, args.output, args.payload_mib)
            if args.command == "prepare":
                prepare(value, args.output)
        elif args.command == "budget":
            value = resource_budget(args.payload_mib, shutil.disk_usage(ROOT).free, args.data_free_bytes)
        elif args.command == "capture":
            value = capture_runner_artifacts(args.output, args.experiment)
        elif args.command == "resources":
            value = resource_snapshot(args.profile)
        else:
            value = resource_admission(json.loads((args.output / "resource-readback.json").read_text()))
        print(json.dumps(value))
        return 0
    except (ValueError, KeyError, TypeError, OSError) as error:
        print(json.dumps(dict(error=str(error))))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
