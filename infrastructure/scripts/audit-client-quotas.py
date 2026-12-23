"""Read Kafka client/user quotas without changing them.

Built-in precedence and CLI forms follow Kafka 4.0's official documentation:
https://kafka.apache.org/40/design/design/#quota-configuration
https://kafka.apache.org/40/operations/basic-kafka-operations/#setting-quotas
Replication throttles are different settings and are intentionally excluded.
"""

import argparse
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import re
import subprocess


ROOT = Path(__file__).resolve().parents[2]
QUOTA_KEYS = ("producer_byte_rate", "consumer_byte_rate", "request_percentage", "controller_mutation_rate")
DESCRIBE = re.compile(r"^(?:Quota )?[Cc]onfigs for (.*?) are(?:\s+(.*))?$")
ENTITY_PART = re.compile(r"^(?:the )?(?:(default) (user-principal|client-id)|(user-principal|client-id) '([^']*)')$")


def normalize_entries(entries):
    """Preserve absent dimension versus its explicit default (JSON null)."""
    result = {}
    for original in entries:
        if not isinstance(original, dict):
            raise ValueError("quota entries must be objects")
        entry = dict(original)
        has_label = "entity" in entry
        label = entry.pop("entity", None)
        if has_label and label != "default-client":
            raise ValueError("unknown quota entity label")
        if label == "default-client":
            if "client_id" in entry and entry["client_id"] is not None or "user" in entry:
                raise ValueError("conflicting default-client entity dimensions")
            entry["client_id"] = None
        dimensions = {key: entry[key] for key in ("user", "client_id") if key in entry}
        if not dimensions or any(value is not None and (not isinstance(value, str) or not value)
                                 for value in dimensions.values()):
            raise ValueError("quota entity must identify user/client_id or an explicit default")
        quotas = entry.get("quotas", {key: entry[key] for key in QUOTA_KEYS if key in entry})
        if not isinstance(quotas, dict) or any(key not in QUOTA_KEYS for key in quotas):
            raise ValueError("unsupported client quota configuration")
        for value in quotas.values():
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
                raise ValueError("quota must be a finite non-negative number")
        key = tuple((name, dimensions[name]) for name in ("user", "client_id") if name in dimensions)
        normalized = {**dimensions, "quotas": dict(quotas)}
        if key in result and result[key] != normalized:
            raise ValueError("conflicting duplicate quota entity")
        result[key] = normalized
    return list(result.values())


def precedence(entry, client_id, user):
    """Return the eight documented matching levels, most specific first."""
    if "client_id" in entry and entry["client_id"] not in (None, client_id):
        return None
    if "user" in entry:
        if user is None or entry["user"] not in (None, user):
            return None
        if entry["user"] is not None:
            return (0, "user-client") if entry.get("client_id") is not None else (
                (1, "user-default-client") if "client_id" in entry else (2, "user"))
        return (3, "default-user-client") if entry.get("client_id") is not None else (
            (4, "default-user-default-client") if "client_id" in entry else (5, "default-user"))
    return (6, "client") if entry["client_id"] is not None else (7, "default-client")


def effective_quota(entries, client_id, user=None, *, callback_class=None):
    """Resolve each quota independently; an unknown principal/plugin is not unlimited."""
    if not isinstance(client_id, str) or not client_id or user is not None and (not isinstance(user, str) or not user):
        raise ValueError("client ID and any declared user must be non-empty strings")
    entries = normalize_entries(entries)
    warnings = []
    if user is None and any("user" in entry and entry["quotas"] for entry in entries):
        warnings.append("USER_PRINCIPAL_UNKNOWN")
    if callback_class not in (None, "", "null"):
        warnings.append("CUSTOM_QUOTA_CALLBACK")
    sources = {}
    resolved = {}
    for name in QUOTA_KEYS:
        matches = []
        for entry in entries:
            match = precedence(entry, client_id, user)
            if match is not None and name in entry["quotas"]:
                matches.append((match[0], match[1], entry["quotas"][name]))
        if warnings:
            sources[name], resolved[name] = "unknown", None
        elif matches:
            _, sources[name], resolved[name] = min(matches)
        else:
            sources[name], resolved[name] = "unlimited", None
    return {**resolved, "source": sources["producer_byte_rate"], "sources": sources,
            "complete": not warnings, "warnings": warnings, "clientId": client_id, "user": user,
            "units": {"producer_byte_rate": "bytes/s/broker", "consumer_byte_rate": "bytes/s/broker",
                      "request_percentage": "percent-of-one-request-thread/broker",
                      "controller_mutation_rate": "mutations/s/broker"}}


def parse_describe(output):
    """Parse quota CLI records; malformed config records cannot silently disappear."""
    entries = []
    for line in output.splitlines():
        line = line.strip()
        if not line:
            continue
        match = DESCRIBE.fullmatch(line)
        if match is None:
            if "configs for" in line.lower():
                raise ValueError("unrecognized quota configuration line")
            continue  # JVM logging is not a quota record.
        entity, values = match.groups()
        dimensions = {}
        for part in entity.split(", "):
            label = ENTITY_PART.fullmatch(part)
            if label is None:
                raise ValueError("unrecognized quota entity")
            default, default_kind, explicit_kind, value = label.groups()
            key = "user" if (default_kind or explicit_kind) == "user-principal" else "client_id"
            if key in dimensions:
                raise ValueError("duplicate entity dimension")
            dimensions[key] = None if default else value
        quotas = {}
        for pair in (values or "").split(","):
            if not pair.strip():
                continue
            key, separator, value = pair.strip().partition("=")
            if not separator or key in quotas:
                raise ValueError("malformed or duplicate quota value")
            try:
                quotas[key] = float(value)
            except ValueError as invalid:
                raise ValueError("malformed quota value") from invalid
        entries.append({**dimensions, "quotas": quotas})
    return normalize_entries(entries)


class DockerQuotaReader:
    """Read only through the selected lab's broker container and internal bootstrap."""

    def __init__(self, project, override=None):
        if not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", project):
            raise ValueError("invalid Compose project")
        self.command = ["docker", "compose", "--profile", "final", "-p", project,
                        "-f", str(ROOT / "infrastructure/docker-compose.yml")]
        if override is not None:
            override = Path(override).resolve()
            if not override.is_file():
                raise ValueError("Compose override does not exist")
            self.command += ["-f", str(override)]
        self.command += ["exec", "-T", "-e", "KAFKA_HEAP_OPTS=-Xmx256m", "broker-1",
                         "/opt/kafka/bin/kafka-configs.sh", "--bootstrap-server", "broker-1:9092", "--describe"]

    def describe(self, *args):
        reply = subprocess.run(self.command + list(args), capture_output=True, text=True, timeout=45)
        if reply.returncode:
            raise RuntimeError("quota audit failed: " + (reply.stdout + reply.stderr).strip()[-1200:])
        return reply.stdout

    def read(self):
        entries = []
        for dimensions in [("clients",), ("users",), ("users", "clients")]:
            args = [value for kind in dimensions for value in ("--entity-type", kind)]
            entries.extend(parse_describe(self.describe(*args)))
        configs = self.describe("--entity-type", "brokers", "--all")
        callbacks = re.findall(r"\bclient\.quota\.callback\.class=([^\s,]+)", configs)
        custom = [value for value in callbacks if value not in ("null", "None", '""')]
        callback = custom[0] if custom else None if callbacks else "UNVERIFIED_CALLBACK_CONFIGURATION"
        return normalize_entries(entries), callback


def make_report(entries, client_id, user, callback, *, live, origin, project, callback_coverage_known=False):
    effective = effective_quota(entries, client_id, user, callback_class=callback)
    return {"schemaVersion": 2, "generatedAt": datetime.now(timezone.utc).isoformat(),
            "origin": origin, "liveCollected": live, "callbackCoverageKnown": callback_coverage_known,
            "runtimeVerified": live and effective["complete"] and callback_coverage_known,
            "project": project, "entries": normalize_entries(entries), "callbackClass": callback,
            "effective": effective}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--client-id", required=True)
    parser.add_argument("--user", default="ANONYMOUS", help="declared principal (default: isolated PLAINTEXT lab)")
    parser.add_argument("--project", default=os.environ.get("COMPOSE_PROJECT_NAME", "replica-recovery"))
    parser.add_argument("--override", default=os.environ.get("ACCEPTANCE_COMPOSE_OVERRIDE"))
    parser.add_argument("--entries", type=Path, help="offline quota JSON; never presented as live verification")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.entries:
        document = json.loads(args.entries.read_text(encoding="utf-8"))
        entries = document if isinstance(document, list) else document["entries"]
        callback = None if isinstance(document, list) else document.get("callbackClass")
        origin, live = "OFFLINE_JSON", False
    else:
        entries, callback = DockerQuotaReader(args.project, args.override).read()
        origin, live = "DOCKER_KAFKA_CLI", True
    report = make_report(entries, args.client_id, args.user, callback, live=live, origin=origin, project=args.project)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
