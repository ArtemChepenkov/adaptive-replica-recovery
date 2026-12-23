"""Built-in Kafka client quotas are separate from replica recovery throttles."""

import importlib.util
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("quota_audit_v2", ROOT / "infrastructure/scripts/audit-client-quotas.py")
quota_audit = importlib.util.module_from_spec(spec)
spec.loader.exec_module(quota_audit)


def test_default_client_quota_is_not_invisible():
    result = quota_audit.effective_quota([{"entity": "default-client", "producer_byte_rate": 6291456}], "replica-recovery-v2")
    assert result["producer_byte_rate"] == 6291456
    assert result["source"] == "default-client"
    assert result["complete"]


def test_specific_client_overrides_default_per_quota_type():
    entries = [{"entity": "default-client", "producer_byte_rate": 6, "consumer_byte_rate": 8},
               {"client_id": "load", "quotas": {"producer_byte_rate": 2}}]
    result = quota_audit.effective_quota(entries, "load")
    assert result["producer_byte_rate"] == 2
    assert result["consumer_byte_rate"] == 8
    assert result["sources"]["producer_byte_rate"] == "client"
    assert result["sources"]["consumer_byte_rate"] == "default-client"


def test_user_and_client_precedence_has_all_eight_levels():
    entries = [
        {"user": "u", "client_id": "load", "quotas": {"producer_byte_rate": 1}},
        {"user": "u", "client_id": None, "quotas": {"producer_byte_rate": 2}},
        {"user": "u", "quotas": {"producer_byte_rate": 3}},
        {"user": None, "client_id": "load", "quotas": {"producer_byte_rate": 4}},
        {"user": None, "client_id": None, "quotas": {"producer_byte_rate": 5}},
        {"user": None, "quotas": {"producer_byte_rate": 6}},
        {"client_id": "load", "quotas": {"producer_byte_rate": 7}},
        {"client_id": None, "quotas": {"producer_byte_rate": 8}},
    ]
    for index in range(8):
        assert quota_audit.effective_quota(entries[index:], "load", "u")["producer_byte_rate"] == index + 1


def test_missing_limit_is_unlimited_and_zero_is_an_actual_zero():
    result = quota_audit.effective_quota([], "load", "ANONYMOUS")
    assert result["producer_byte_rate"] is None
    assert result["sources"]["producer_byte_rate"] == "unlimited"
    assert result["complete"]
    assert quota_audit.effective_quota([{"client_id": None, "quotas": {"producer_byte_rate": 0}}], "load")["producer_byte_rate"] == 0


def test_unknown_user_does_not_claim_known_effective_quota():
    result = quota_audit.effective_quota([
        {"entity": "default-client", "producer_byte_rate": 6},
        {"user": "might-match", "quotas": {"producer_byte_rate": 1}}], "load")
    assert not result["complete"]
    assert result["producer_byte_rate"] is None
    assert "USER_PRINCIPAL_UNKNOWN" in result["warnings"]


def test_custom_callback_has_unknown_effective_limits():
    result = quota_audit.effective_quota([{"entity": "default-client", "producer_byte_rate": 6}], "load",
                                       "ANONYMOUS", callback_class="example.DynamicQuota")
    assert result["producer_byte_rate"] is None
    assert not result["complete"]
    assert "CUSTOM_QUOTA_CALLBACK" in result["warnings"]


@pytest.mark.parametrize("value", [-1, float("nan"), float("inf"), True, "6"])
def test_invalid_quota_values_are_not_silently_accepted(value):
    with pytest.raises(ValueError):
        quota_audit.effective_quota([{"client_id": None, "quotas": {"producer_byte_rate": value}}], "load")


def test_parser_accepts_actual_cli_default_user_client_and_combined_forms():
    output = """Quota configs for the default client-id are producer_byte_rate=6291456.0
Configs for user-principal 'ANONYMOUS', client-id 'load' are producer_byte_rate=1048576,request_percentage=50.0
Configs for default user-principal, default client-id are consumer_byte_rate=1024
"""
    entries = quota_audit.parse_describe(output)
    assert len(entries) == 3
    result = quota_audit.effective_quota(entries, "load", "ANONYMOUS")
    assert result["producer_byte_rate"] == 1048576
    assert result["consumer_byte_rate"] == 1024
    assert result["request_percentage"] == 50


def test_parser_rejects_unknown_entity_or_malformed_quota_output():
    with pytest.raises(ValueError):
        quota_audit.parse_describe("Quota configs for unknown entity are producer_byte_rate=123")
    with pytest.raises(ValueError):
        quota_audit.parse_describe("Configs for client-id 'load' are producer_byte_rate=not-a-number")


def test_conflicting_duplicate_entity_is_rejected():
    with pytest.raises(ValueError):
        quota_audit.effective_quota([{"client_id": "load", "quotas": {"producer_byte_rate": 1}},
                                   {"client_id": "load", "quotas": {"producer_byte_rate": 2}}], "load")


def test_live_collection_does_not_verify_unknown_callback_behavior():
    report = quota_audit.make_report([], "load", "ANONYMOUS", "UNVERIFIED_CALLBACK_CONFIGURATION",
                                    live=True, origin="DOCKER_KAFKA_CLI", project="task14-unit")
    assert report["liveCollected"]
    assert not report["runtimeVerified"]
    assert not report["effective"]["complete"]


def test_shortcut_entity_label_rejects_conflicting_or_unknown_dimensions():
    for entry in [{"entity": "default-client", "client_id": "specific", "producer_byte_rate": 1},
                  {"entity": "default-client", "user": "u", "producer_byte_rate": 1},
                  {"entity": None, "client_id": "load", "producer_byte_rate": 1},
                  {"entity": "unknown", "client_id": "load", "producer_byte_rate": 1}]:
        with pytest.raises(ValueError):
            quota_audit.normalize_entries([entry])
