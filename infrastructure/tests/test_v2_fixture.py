"""Offline fixture/quota ownership contracts; no Docker or Kafka process is started."""
import importlib.util
import json
from pathlib import Path
import sys
from copy import deepcopy

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


fixture = load("v2_fixture", "infrastructure/tests/prepare-acceptance-data.py")
policy = load("v2_quota_policy", "infrastructure/scripts/client-quota-policy.py")


class FakeLab:
    def __init__(self, entries, callback=None):
        self.entries = policy.audit.normalize_entries(entries)
        self.callback = callback
        self.writes = []
        self.proof = {"project": "task14-unit", "clusterId": "known-lab-cluster"}

    def identity(self):
        return dict(self.proof)

    def read(self):
        return self.entries, self.callback

    def write(self, entity, desired, expected=None):
        if expected is not None:
            assert policy.current_entity(self.entries, entity) == expected
        self.writes.append((dict(entity), dict(desired)))
        self.entries = [entry for entry in self.entries if policy.entity_of(entry) != entity]
        self.entries.append({**entity, "quotas": dict(desired)})


def eight_entries():
    return [{**entity, "quotas": {"producer_byte_rate": i + 1, "consumer_byte_rate": i + 2, "request_percentage": 30}}
            for i, entity in enumerate([
                {"user": "ANONYMOUS", "client_id": "replica-recovery-v2"},
                {"user": "ANONYMOUS", "client_id": None}, {"user": "ANONYMOUS"},
                {"user": None, "client_id": "replica-recovery-v2"}, {"user": None, "client_id": None},
                {"user": None}, {"client_id": "replica-recovery-v2"}, {"client_id": None}])]


def test_none_removes_all_eight_applicable_entities_and_restores_originals(tmp_path):
    original = eight_entries() + [{"client_id": "unrelated", "quotas": {"producer_byte_rate": 123}}]
    lab = FakeLab(original)
    state = tmp_path / "quota-state.json"
    manager = policy.QuotaPolicy(lab, state)
    result = manager.apply("none", "replica-recovery-v2")
    assert len(lab.writes) == 8
    assert result["effective"]["source"] == "unlimited"
    assert all(result["effective"]["sources"][key] == "unlimited" for key in policy.audit.QUOTA_KEYS)
    persisted = json.loads(state.read_text())
    assert len(persisted["changes"]) == 8
    assert all(change["original"] and change["lastOwned"] == {} for change in persisted["changes"])
    assert policy.QuotaPolicy(lab, state).restore()["complete"]
    assert policy.audit.effective_quota(lab.entries, "replica-recovery-v2", "ANONYMOUS")["producer_byte_rate"] == 1
    assert next(entry for entry in lab.entries if entry.get("client_id") == "unrelated")["quotas"]["producer_byte_rate"] == 123


def test_explicit_uses_user_client_override_and_preserve_never_writes(tmp_path):
    lab = FakeLab([{"client_id": None, "quotas": {"producer_byte_rate": 6291456}}])
    manager = policy.QuotaPolicy(lab, tmp_path / "state.json")
    assert manager.apply("preserve", "replica-recovery-v2")["effective"]["producer_byte_rate"] == 6291456
    assert not lab.writes
    result = manager.apply("explicit", "replica-recovery-v2", 1048576)
    assert lab.writes == [({"user": "ANONYMOUS", "client_id": "replica-recovery-v2"}, {"producer_byte_rate": 1048576})]
    assert result["effective"]["source"] == "user-client"
    assert manager.restore()["complete"]


def test_restore_never_overwrites_foreign_change_or_foreign_cluster(tmp_path):
    lab = FakeLab(eight_entries())
    manager = policy.QuotaPolicy(lab, tmp_path / "state.json")
    manager.apply("none", "replica-recovery-v2")
    lab.write({"user": "ANONYMOUS", "client_id": "replica-recovery-v2"}, {"producer_byte_rate": 999})
    assert not manager.restore()["complete"]
    assert policy.audit.effective_quota(lab.entries, "replica-recovery-v2", "ANONYMOUS")["producer_byte_rate"] == 999
    writes = len(lab.writes)
    lab.proof["clusterId"] = "foreign"
    with pytest.raises(RuntimeError, match="identity"):
        manager.restore()
    assert len(lab.writes) == writes


def test_originals_and_intent_are_durable_before_first_write(tmp_path):
    lab = FakeLab(eight_entries())
    state = tmp_path / "state.json"
    actual_write = lab.write

    def checked_write(entity, desired, expected=None):
        saved = json.loads(state.read_text())
        assert len(saved["changes"]) == 8
        change = next(value for value in saved["changes"] if value["entity"] == entity)
        assert change["lastOwned"] == desired
        actual_write(entity, desired, expected)

    lab.write = checked_write
    policy.QuotaPolicy(lab, state).apply("none", "replica-recovery-v2")


def test_unknown_callback_blocks_mutation_but_remains_visible_in_preserve(tmp_path):
    lab = FakeLab(eight_entries(), "custom.QuotaCallback")
    manager = policy.QuotaPolicy(lab, tmp_path / "state.json")
    assert not manager.apply("preserve", "replica-recovery-v2")["effective"]["complete"]
    with pytest.raises(RuntimeError, match="unknown"):
        manager.apply("none", "replica-recovery-v2")
    assert not lab.writes


def test_payload_counts_and_legacy_manifest_remain_distinct_from_measured_bytes():
    old = fixture.manifest("final-broker-failure", fixture.SCENARIOS["final-broker-failure"])
    assert old["topics"][0]["payloadBytes"] == 192 * fixture.MIB
    topics = fixture.topics_for("final-broker-failure", 768)
    assert sum(topic.records * fixture.RECORD_BYTES for topic in topics) == 768 * fixture.MIB
    document = fixture.manifest_v2("final-broker-failure", topics, quota_mode="none", measurements=None)
    assert document["schemaVersion"] == 2
    assert document["logicalPayloadBytes"] == 768 * fixture.MIB
    assert document["measuredPayloadBytes"] is None
    assert document["measuredReplicaLogBytes"] is None
    assert document["clientId"] == "replica-recovery-v2"


def test_v2_cli_requires_explicit_quota_policy_and_valid_explicit_rate():
    for args in [["--schema-version", "2"], ["--payload-mib", "192"], ["--client-quota", "explicit"],
                 ["--client-quota", "none", "--quota-bytes-per-second", "1"]]:
        with pytest.raises(SystemExit):
            fixture.parse_args(["final-broker-failure", "evidence", *args])
    assert fixture.parse_args(["final-broker-failure", "evidence"]).client_quota is None
    assert fixture.parse_args(["final-broker-failure", "evidence", "--client-quota", "preserve"]).client_quota == "preserve"


def test_isolated_resource_profiles_change_only_the_named_resource():
    base = yaml.safe_load((ROOT / "infrastructure/profiles/normal.yaml").read_text())
    network = yaml.safe_load((ROOT / "infrastructure/profiles/v2-network-only.yaml").read_text())
    disk = yaml.safe_load((ROOT / "infrastructure/profiles/v2-disk-only.yaml").read_text())
    assert network["cpu"] == disk["cpu"] == base["cpu"]
    assert network["disk"] == base["disk"]
    assert disk["network"] == base["network"]


def test_strict_lab_identity_rejects_foreign_project_override_and_cluster(tmp_path):
    root = tmp_path / "workspace"
    base = root / "infrastructure/docker-compose.yml"
    base.parent.mkdir(parents=True)
    base.write_text("services: {}")
    override = root / "results/new-v2-lab/owned-override.yml"
    override.parent.mkdir(parents=True)
    override.write_text("services: {}")
    (override.parent / "project.txt").write_text("task14-unit")
    containers = [{"Id": f"{broker:064x}", "Config": {"Env": ["CLUSTER_ID=cluster", f"BROKER_ID={broker}"], "Labels": {
        "com.docker.compose.project": "task14-unit", "com.docker.compose.service": f"broker-{broker}",
        "com.docker.compose.project.config_files": f"{base.resolve()},{override.resolve()}"}}} for broker in range(1, 7)]
    proof = policy.validate_lab_metadata("task14-unit", override, containers, "cluster", "engine", root=root)
    assert proof["clusterId"] == "cluster"
    with pytest.raises(RuntimeError):
        policy.validate_lab_metadata("foreign", override, containers, "cluster", "engine", root=root)
    with pytest.raises(RuntimeError):
        policy.validate_lab_metadata("task14-unit", override, containers, "external-cluster", "engine", root=root)
    foreign = deepcopy(containers)
    foreign[0]["Config"]["Labels"]["com.docker.compose.project"] = "foreign"
    with pytest.raises(RuntimeError):
        policy.validate_lab_metadata("task14-unit", override, foreign, "cluster", "engine", root=root)
    foreign = deepcopy(containers)
    foreign[0]["Config"]["Labels"]["com.docker.compose.project.config_files"] = str(base)
    with pytest.raises(RuntimeError):
        policy.validate_lab_metadata("task14-unit", override, foreign, "cluster", "engine", root=root)


def test_unknown_write_outcome_can_be_restored_after_restart(tmp_path):
    lab = FakeLab(eight_entries())
    state = tmp_path / "state.json"
    write = lab.write

    def lost_reply(entity, desired, expected=None):
        write(entity, desired, expected)
        raise RuntimeError("lost CLI response")

    lab.write = lost_reply
    with pytest.raises(RuntimeError, match="lost CLI"):
        policy.QuotaPolicy(lab, state).apply("none", "replica-recovery-v2")
    lab.write = write
    assert policy.QuotaPolicy(lab, state).restore()["complete"]
    assert policy.audit.effective_quota(lab.entries, "replica-recovery-v2", "ANONYMOUS")["producer_byte_rate"] == 1


def test_repeated_cleanup_does_not_reacquire_released_quota_ownership(tmp_path):
    lab = FakeLab(eight_entries())
    manager = policy.QuotaPolicy(lab, tmp_path / "state.json")
    manager.apply("none", "replica-recovery-v2")
    assert manager.restore()["complete"]
    entity = {"user": "ANONYMOUS", "client_id": "replica-recovery-v2"}
    lab.write(entity, {})  # A later external change happens to equal our old requested setting.
    writes = len(lab.writes)
    assert manager.restore()["status"] == "ALREADY_RESTORED"
    assert len(lab.writes) == writes
    assert policy.current_entity(lab.entries, entity) == {}


def test_log_sizes_are_actual_replica_measurements_not_logical_payload():
    rows = [{"topic": "a-topic", "partition": 0, "replicas": [1, 2], "leader": 1}]
    brokers = [{"broker": broker, "logDirs": [{"error": None, "partitions": [
        {"partition": "a-topic-0", "size": size, "isFuture": False}]}]} for broker, size in [(1, 100), (2, 120)]]
    output = json.dumps({"brokers": brokers})
    measured = fixture.parse_log_sizes("Querying brokers\n" + output, rows)
    assert measured["measuredReplicaLogBytes"] == 220
    assert measured["measuredLeaderLogBytes"] == 100
    with pytest.raises(RuntimeError, match="missing"):
        fixture.parse_log_sizes(json.dumps({"brokers": []}), rows)


def test_legacy_seed_still_sets_six_mib_and_v2_preserve_never_changes_quotas(tmp_path, monkeypatch):
    topics = fixture.SCENARIOS["smoke-fixed"]

    class SeedLab:
        def __init__(self):
            self.quota_calls = []

        def idle(self):
            return "idle"

        def create(self, *args):
            pass

        def kafka(self, tool, *args):
            if tool == "configs":
                self.quota_calls.append(args)
                return "producer_byte_rate=6291456"
            return ""

        def run(self, *args, **kwargs):
            return "seeded"

        def with_json(self, *args):
            return "moved"

        def describe(self, placements):
            return [{"topic": name, "partition": i, "replicas": list(replicas), "isr": list(replicas), "leader": replicas[0]}
                    for name, partitions in placements.items() for i, replicas in enumerate(partitions)]

    monkeypatch.setattr(fixture, "verify_brokers", lambda *args: None)
    monkeypatch.setattr(fixture, "wait_for_placement", lambda lab, placements, preferred: lab.describe(placements))
    legacy = SeedLab()
    fixture.prepare(legacy, topics, tmp_path)
    assert any("producer_byte_rate=6291456" in args for args in legacy.quota_calls)
    v2 = SeedLab()
    fixture.prepare(v2, topics, tmp_path, quota_mode="preserve")
    assert not v2.quota_calls


@pytest.mark.parametrize("payload_mib,mode,quota_rate,expected_timeout", [
    (192, "none", None, 240),
    (1536, "none", None, 828),
    (3072, "none", None, 1596),
    (192, None, None, 240),
    (192, "preserve", None, 240),
    (3072, "explicit", 6 * fixture.MIB, 1596),
])
def test_seed_deadline_scales_large_unlimited_pilot_without_applying_quota(
        tmp_path, monkeypatch, payload_mib, mode, quota_rate, expected_timeout):
    topics = fixture.topics_for("final-broker-failure", payload_mib)

    class SeedLab:
        quota_calls = []
        observed_timeout = None

        def idle(self):
            return "idle"

        def create(self, *args):
            pass

        def kafka(self, tool, *args):
            if tool == "configs":
                self.quota_calls.append(args)
            return ""

        def run(self, args, data=None, timeout=90):
            self.observed_timeout = timeout
            # A large seed can require more than the historical 240 s even
            # without a client quota; it is outside the measured horizon.
            if payload_mib == 3072 and timeout < 600:
                raise TimeoutError("large preparation cannot finish in 240 seconds")
            return "seeded"

        def describe(self, placements):
            return [{"topic": name, "partition": i, "replicas": list(replicas),
                     "isr": list(replicas), "leader": replicas[0]}
                    for name, partitions in placements.items() for i, replicas in enumerate(partitions)]

    monkeypatch.setattr(fixture, "verify_brokers", lambda *args: None)
    monkeypatch.setattr(fixture, "wait_for_placement", lambda lab, placements, preferred: lab.describe(placements))
    lab = SeedLab()
    fixture.prepare(lab, topics, tmp_path, quota_mode=mode, quota_rate=quota_rate)
    assert lab.observed_timeout == expected_timeout
    if mode is not None:
        assert not lab.quota_calls
    receipt = json.loads((tmp_path / "seed-deadlines.json").read_text())
    assert receipt[topics[0].name]["timeoutSeconds"] == expected_timeout
    assert receipt[topics[0].name]["scope"] == "PREPARATION_ONLY_NOT_MEASUREMENT_HORIZON"
