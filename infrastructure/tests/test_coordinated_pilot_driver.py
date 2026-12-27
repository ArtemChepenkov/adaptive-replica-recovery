"""Offline pilot contracts. Physical effects must be checked from original data."""
import importlib.util
import json
import os
from pathlib import Path
import shlex
import subprocess
from urllib.parse import parse_qs, urlsplit
import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
MODULE = ROOT / "infrastructure/tests/coordinated-pilot.py"


@pytest.mark.parametrize("scope,budget", [
    ("ACTUATOR_PILOT_NOT_ADAPTIVE_EFFICACY", "32"),
    ("INDEPENDENT_BASELINE_PILOT_NOT_FINAL", "32"),
    ("INDEPENDENT_CASE_ADMISSION_PILOT_NOT_FINAL", "128"),
])
def test_observer_compiler_and_child_use_native_cwd_with_owned_process_group(tmp_path, scope, budget):
    # Execute only the production function with fakes, never the driver or Java.
    shell = (ROOT / "infrastructure/tests/run-coordinated-pilot.sh").read_text(encoding="utf-8")
    function = "start_observer() {" + shell.split("start_observer() {", 1)[1].split("\n}\n", 1)[0] + "\n}\n"
    (tmp_path / "plan.json").write_text(json.dumps({"scope": scope}), encoding="utf-8")
    compiler = tmp_path / "javac"
    compiler.write_text('''#!/bin/bash
set -eu
printf '%s\\n' "$PWD" > "$output/compiler-cwd.txt"
[[ "$PWD" == /tmp ]] || exit 87
printf '%s\\n' "$@" > "$output/compiler-args.txt"
touch "$output/observer-classes/Fake.class"
''', encoding="utf-8", newline="\n")
    fake_python = tmp_path / "fake-python"
    fake_python.write_text('''#!/bin/bash
set -eu
if [[ "$1" == - ]]; then exec python3 "$@"; fi
printf '%s\\n' "$PWD" > "$output/child-cwd.txt"
[[ "$PWD" == /tmp ]] || exit 88
printf '%s\\n' "$@" > "$output/child-args.txt"
printf '%s\\n' "$$" > "$output/child-pid.txt"
ps -o pgid= -p "$$" | tr -d ' ' > "$output/child-pgid.txt"
printf '{"ready":true}\\n' > "$output/observer-ready.json"
while [[ ! -f "$output/observer.stop" ]]; do sleep .05; done
''', encoding="utf-8", newline="\n")
    linux_path = lambda p: "/mnt/" + p.drive[0].lower() + p.as_posix()[2:] if os.name == "nt" else str(p)
    harness = tmp_path / "harness.sh"
    harness.write_text("set -euo pipefail\n" + function + f'''
export output={shlex.quote(linux_path(tmp_path))}
ROOT={shlex.quote(linux_path(ROOT))}
TASK14_JAVA="$output/java"
PYTHON="$output/fake-python"
cc=http://127.0.0.1:1
RUNNER_KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:2
COMPOSE_PROJECT_NAME=offline-cwd-guard
origin=1
chmod +x "$output/javac" "$PYTHON"
cd "$output"
caller=$PWD
trap 'touch "$output/observer.stop"; [[ -z "${{observer_pid:-}}" ]] || wait "$observer_pid" || true' EXIT
start_observer
[[ "$PWD" == "$caller" ]]
[[ $(cat "$output/child-pid.txt") == "$observer_pid" ]]
[[ $(cat "$output/child-pgid.txt") == "$observer_pid" ]]
touch "$output/observer.stop"
wait "$observer_pid"
! kill -0 -- "-$observer_pid" 2>/dev/null
''', encoding="utf-8", newline="\n")
    command = ["bash", str(harness)] if os.name != "nt" else ["wsl", "-d", "Ubuntu", "--exec", "bash", linux_path(harness)]
    completed = subprocess.run(command, capture_output=True, text=True, timeout=30)
    observed_cwd = {name: (tmp_path / name).read_text().strip() for name in ("compiler-cwd.txt", "child-cwd.txt") if (tmp_path / name).exists()}
    assert completed.returncode == 0, completed.stdout + completed.stderr + repr(observed_cwd)
    assert (tmp_path / "compiler-cwd.txt").read_text().strip() == "/tmp"
    assert (tmp_path / "child-cwd.txt").read_text().strip() == "/tmp"
    compiler_args = (tmp_path / "compiler-args.txt").read_text().splitlines()
    assert compiler_args[-1] == linux_path(ROOT / "infrastructure/tests/KafkaRecoveryObserver.java")
    child_args = (tmp_path / "child-args.txt").read_text().splitlines()
    assert child_args[0] == linux_path(ROOT / "infrastructure/tests/fast_recovery_observer.py")
    assert child_args[child_args.index("--output") + 1] == linux_path(tmp_path)
    assert child_args[child_args.index("--max-output-mib") + 1] == budget


def test_executor_collection_requests_task_details_without_backgrounding_query():
    shell = (ROOT / "infrastructure/tests/run-coordinated-pilot.sh").read_text(encoding="utf-8")
    definition = next(line for line in shell.splitlines() if line.startswith("start_executor_collector() {"))
    body = definition.split("{", 1)[1].rsplit("}", 1)[0]
    tokens = shlex.shlex(body, posix=True, punctuation_chars="&|;")
    tokens.whitespace_split = True
    fields = list(tokens)
    assert fields[:2] == ["start_http_collector", "executor"]
    assert len(fields) == 4 and fields[-1] == ";", "Query parameters must stay inside the quoted request URL"
    request = urlsplit(fields[2].replace("$cc", "http://127.0.0.1:9090"))
    assert request.path == "/state"
    query = parse_qs(request.query)
    assert query.get("json") == ["true"]
    assert query.get("verbose") == ["true"], "Task arrays are required to prove active recovery work"
    assert "sample \"$cc/state?json=true&verbose=true\" executor-samples.jsonl executor" not in shell
    assert shell.count("\nstart_executor_collector\n") == 1, "Exactly one independent executor writer is required"


@pytest.fixture
def pilot():
    spec = importlib.util.spec_from_file_location("pilot_driver", MODULE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("case", ["r-step", "c-step", "no-recovery", "dataset-duration"])
def test_plan_is_read_only_and_preserves_owned_quota_policy(pilot, case, tmp_path):
    target = tmp_path / "not-created"
    value = pilot.plan(case, pilot.DEFAULT_PROTOCOL, target)
    assert not target.exists()
    assert value["case"] == case
    assert value["fixture"]["clientQuotaMode"] == "none"
    assert value["fixture"]["scenario"] == "final-broker-failure"
    assert value["scope"] == "ACTUATOR_PILOT_NOT_ADAPTIVE_EFFICACY"
    assert value["scenario"]["measurement"]["phaseAnchor"] == "RECOVERY_STARTED"


def test_rate_and_concurrency_stimuli_are_isolated(pilot, tmp_path):
    rate = pilot.plan("r-step", pilot.DEFAULT_PROTOCOL, tmp_path / "rate")["pilotProfile"]
    concurrency = pilot.plan("c-step", pilot.DEFAULT_PROTOCOL, tmp_path / "concurrency")["pilotProfile"]
    assert [s["rateBytesPerSecond"] for s in rate["steps"]] == [1048576, 2097152, 4194304, 1048576]
    assert {s["concurrency"] for s in rate["steps"]} == {2}
    assert [s["concurrency"] for s in concurrency["steps"]] == [1, 2, 3, 1]
    assert {s["rateBytesPerSecond"] for s in concurrency["steps"]} == {1048576}
    assert rate["holdSeconds"] == concurrency["holdSeconds"] == 30
    assert len(rate["protocolSha256"]) == 64


def test_r4_measurement_window_and_payload_revision_preserve_admission_thresholds(pilot, tmp_path):
    protocol = yaml.safe_load(pilot.DEFAULT_PROTOCOL.read_text(encoding="utf-8"))
    assert protocol["revision"] == "task16-r4"
    assert protocol["effect"] == dict(relativeTolerance=.20, consecutiveSamples=2,
        maxSampleGapSeconds=2, minBaselineSamples=3, progressWindowSeconds=12, progressSampleSeconds=1)
    expected = {"r-step":3072, "c-step":768, "no-recovery":192, "dataset-duration":1536}
    for case, payload in expected.items():
        value = pilot.plan(case, pilot.DEFAULT_PROTOCOL, tmp_path / case)
        assert value["payloadMiB"] == payload
    archive = pilot.DEFAULT_PROTOCOL.with_name("pilot-protocol-r3.yaml")
    assert pilot.sha(archive) == "b9d9a885ebcc6fa2e53484ab4bb180e644f2067f0a29a38771673d99c0b5f8c6"
    previous = yaml.safe_load(archive.read_text(encoding="utf-8"))
    for key in ("duration", "controlQuality", "resourceBudget", "stepHoldSeconds"):
        assert protocol[key] == previous[key]


def test_controls_cannot_enable_pilot_actuation(pilot, tmp_path):
    control = pilot.plan("no-recovery", pilot.DEFAULT_PROTOCOL, tmp_path / "control")
    duration = pilot.plan("dataset-duration", pilot.DEFAULT_PROTOCOL, tmp_path / "duration")
    assert control["pilotProfile"] is None
    assert control["scenario"]["measurement"]["noRecoveryControl"] is True
    assert duration["pilotProfile"] is None
    assert duration["scenario"]["recovery"]["control"]["mode"] == "FIXED"
    assert duration["scenario"]["recovery"]["control"]["throttle"]["initialBytesPerSecond"] == 4194304
    assert duration["scenario"]["recovery"]["control"]["concurrency"]["initial"] == 6


@pytest.mark.parametrize("payload", [0, -1, 4097, True, 1.5])
def test_payload_override_rejects_invalid_values(pilot, payload, tmp_path):
    with pytest.raises(ValueError):
        pilot.plan("r-step", pilot.DEFAULT_PROTOCOL, tmp_path / "bad", payload)


def test_payload_change_requires_new_protocol_revision(pilot, tmp_path):
    with pytest.raises(ValueError, match="protocol"):
        pilot.plan("r-step", pilot.DEFAULT_PROTOCOL, tmp_path / "bad", 192)


def test_existing_output_cannot_be_reused(pilot, tmp_path):
    with pytest.raises(ValueError, match="fresh"):
        pilot.plan("r-step", pilot.DEFAULT_PROTOCOL, tmp_path)


def test_protocol_change_cannot_mix_rate_and_concurrency(pilot, tmp_path):
    data = yaml.safe_load(pilot.DEFAULT_PROTOCOL.read_text(encoding="utf-8"))
    data["rateStepsMiBps"] = [1, 2, 4, 8]
    changed = tmp_path / "protocol.yaml"
    changed.write_text(yaml.safe_dump(data), encoding="utf-8")
    with pytest.raises(ValueError):
        pilot.plan("r-step", changed, tmp_path / "out")


def test_resource_budget_cannot_silently_ignore_protocol_change(pilot, tmp_path):
    data = yaml.safe_load(pilot.DEFAULT_PROTOCOL.read_text(encoding="utf-8"))
    data["resourceBudget"]["freeReserveGiB"] = 0
    changed = tmp_path / "protocol.yaml"
    changed.write_text(yaml.safe_dump(data), encoding="utf-8")
    with pytest.raises(ValueError, match="resource budget"):
        pilot.plan("r-step", changed, tmp_path / "out")


def test_archived_first_revision_cannot_run_without_readback_storage_reserve(pilot, tmp_path):
    with pytest.raises(ValueError, match="resource budget"):
        pilot.plan("dataset-duration", pilot.DEFAULT_PROTOCOL.with_name("pilot-protocol-r1.yaml"), tmp_path / "out")


@pytest.mark.parametrize("hold", [1, 300])
def test_named_revision_can_set_bounded_hold_without_changing_horizon(pilot, hold, tmp_path):
    data = yaml.safe_load(pilot.DEFAULT_PROTOCOL.read_text(encoding="utf-8"))
    data.update(revision="task16-hold-test", stepHoldSeconds=hold)
    changed = tmp_path / "protocol.yaml"
    changed.write_text(yaml.safe_dump(data), encoding="utf-8")
    value = pilot.plan("r-step", changed, tmp_path / "out")
    assert value["pilotProfile"]["holdSeconds"] == hold
    assert value["scenario"]["measurement"]["horizon"] == "180s"


@pytest.mark.parametrize("hold", [0, -1, 301, True, 30.5])
def test_hold_rejects_nonpositive_unbounded_or_ambiguous_values(pilot, hold, tmp_path):
    data = yaml.safe_load(pilot.DEFAULT_PROTOCOL.read_text(encoding="utf-8"))
    data.update(revision="task16-hold-test", stepHoldSeconds=hold)
    changed = tmp_path / "protocol.yaml"
    changed.write_text(yaml.safe_dump(data), encoding="utf-8")
    with pytest.raises(ValueError, match="hold"):
        pilot.plan("r-step", changed, tmp_path / "out")


def test_budget_uses_replication_logs_and_host_reserve(pilot):
    budget = pilot.resource_budget(1024, 10 * 1024**3, 8 * 1024**3)
    assert budget["requiredBytes"] == int(1024 * 1024**2 * 3 * 1.15) + 5 * 1024**3
    assert budget["admitted"] is True
    tight = pilot.resource_budget(1024, budget["requiredBytes"] - 1, 8 * 1024**3)
    assert tight["admitted"] is False
    assert "HOST_FREE_SPACE_INSUFFICIENT" in tight["reasons"]


def test_budget_checks_docker_volume_space_separately(pilot):
    value = pilot.resource_budget(192, 100 * 1024**3, 1024)
    assert value["admitted"] is False
    assert "DATA_VOLUME_FREE_SPACE_INSUFFICIENT" in value["reasons"]


def test_prepare_binds_exact_protocol_and_writes_new_files_only(pilot, tmp_path):
    out = tmp_path / "out"
    value = pilot.plan("r-step", pilot.DEFAULT_PROTOCOL, out)
    pilot.prepare(value, out)
    saved = json.loads((out / "plan.json").read_text())
    assert saved["protocolSha256"] == pilot.sha(pilot.DEFAULT_PROTOCOL)
    assert (out / "protocol.yaml").read_bytes() == pilot.DEFAULT_PROTOCOL.read_bytes()
    assert json.loads((out / "pilot-actuator.json").read_text())["protocolSha256"] == saved["protocolSha256"]
    with pytest.raises(ValueError):
        pilot.prepare(value, out)


def resource_fixture():
    brokers = {f"broker-{i}":dict(containerId=f"id-{i}",running=i!=6,
        resources=dict(NanoCpus=1000000000,CpuPeriod=0,CpuQuota=0),
        network={"eth0":dict(exitCode=0,qdiscs=[{"kind":"noqueue"}])},
        ioMax=dict(exitCode=0,raw="")) for i in range(1,7)}
    return dict(calibrationVerified=True,brokers=brokers,metadata=dict(
        profile=dict(name="normal",cpu={"cpus":1.0},disk=dict(readMiBps=None,writeMiBps=None)),
        hostIdentity=dict(dockerServerId="engine",bootId="boot"),
        brokers={n:dict(containerId=v["containerId"],device="8:48") for n,v in brokers.items()}))


def test_resource_admission_requires_actual_caps_and_environment_bindings(pilot):
    result = pilot.resource_admission(resource_fixture())
    assert result["admitted"] is True
    assert result["capacityMeasured"] is False
    assert result["environment"]["brokers"]["broker-4"] == "id-4"
    assert result["resourceReadbackPath"] == "resource-readback.json"


@pytest.mark.parametrize("mutation,reason", [
    (lambda x:x["brokers"]["broker-1"]["resources"].update(NanoCpus=0),"CPU_LIMIT_UNCONFIRMED"),
    (lambda x:x["brokers"]["broker-1"].update(network={}),"NORMAL_NETWORK_UNCONFIRMED"),
    (lambda x:x["brokers"]["broker-1"]["ioMax"].update(raw="8:48 rbps=100 wbps=max"),"UNEXPECTED_DISK_LIMIT"),
    (lambda x:x.update(calibrationVerified=False),"FRESH_RESOURCE_CALIBRATION_UNCONFIRMED")])
def test_resource_absence_is_not_assumed_from_profile_name(pilot, mutation, reason):
    snapshot = resource_fixture()
    mutation(snapshot)
    result = pilot.resource_admission(snapshot)
    assert result["admitted"] is False
    assert any(reason in r for r in result["reasons"])


def test_disk_profile_needs_actual_cgroup_values_and_fresh_calibration(pilot):
    snapshot = resource_fixture()
    snapshot["metadata"]["profile"].update(name="v2-disk-only",disk=dict(readMiBps=4,writeMiBps=2))
    snapshot["metadata"]["brokers"]={"broker-4":dict(containerId="id-4",device="8:48")}
    assert pilot.resource_admission(snapshot)["admitted"] is False
    snapshot["brokers"]["broker-4"]["ioMax"]["raw"]="8:48 rbps=4194304 wbps=2097152 riops=max wiops=max"
    result = pilot.resource_admission(snapshot)
    assert result["admitted"] is True
    assert result["admissionSnapshotPath"] == "disk-calibration/admission-snapshot.json"


def test_shell_contract_has_owned_cleanup_and_no_external_actuation():
    text = (ROOT / "infrastructure/tests/run-coordinated-pilot.sh").read_text(encoding="utf-8")
    assert 'trap cleanup EXIT' in text
    assert 'stop_acceptance_runtime' in text
    assert 'client-quota none' in text
    assert 'coordinated-acceptance.sh"' not in text
    assert '--alter --entity-type brokers' not in text
    assert 'TASK16_PILOT_PROFILE' in text
