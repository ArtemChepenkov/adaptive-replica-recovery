"""Scoped V2 quota ownership for a dedicated task14 lab.

Mutations require a workspace/results Compose override, adjacent matching project.txt,
matching Compose container labels/config_files, six broker identities, and Kafka's
actual ClusterId matching those containers. The state journal is saved before writes.
Restore compares values with lastOwned and refuses to overwrite external changes.
No callback implementation is assumed to be covered by the built-in quota audit.
Ownership checks are optimistic; the Kafka CLI offers no atomic external-writer CAS.
"""
import argparse
from datetime import datetime, timezone
import hashlib
from functools import wraps
import importlib.util
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location("client_quota_audit", Path(__file__).with_name("audit-client-quotas.py"))
audit = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(audit)


def entity_of(entry):
    return {key: entry[key] for key in ("user", "client_id") if key in entry}


def validate_lab_metadata(project, override, containers, actual_cluster_id, docker_id, *, root=ROOT):
    override = Path(override)
    results = (Path(root) / "results").resolve()
    if not re.fullmatch(r"task14-[a-z0-9][a-z0-9-]*", project) or not override.is_absolute() or override.is_symlink():
        raise RuntimeError("quota writes require an isolated task14 project and owned Compose override")
    override = override.resolve()
    if not override.is_relative_to(results) or not override.is_file():
        raise RuntimeError("quota override must be an existing workspace/results file")
    owner = override.parent / "project.txt"
    if owner.is_symlink() or not owner.is_file() or owner.read_text().strip() != project:
        raise RuntimeError("quota override project ownership mismatch")
    expected_files = {(Path(root) / "infrastructure/docker-compose.yml").resolve(), override}
    identities, cluster_ids = {}, set()
    for info in containers:
        labels = info.get("Config", {}).get("Labels") or {}
        service = labels.get("com.docker.compose.service", "")
        if not re.fullmatch(r"broker-[1-6]", service):
            continue
        files = {Path(value).resolve() for value in labels.get("com.docker.compose.project.config_files", "").split(",") if value}
        if labels.get("com.docker.compose.project") != project or expected_files != files:
            raise RuntimeError("quota container project/config_files ownership mismatch")
        if service in identities or not re.fullmatch(r"[a-f0-9]{64}", info.get("Id", "")):
            raise RuntimeError("quota lab broker identity is ambiguous")
        env = dict(value.split("=", 1) for value in info["Config"].get("Env", []) if "=" in value)
        if env.get("BROKER_ID") != service.removeprefix("broker-"):
            raise RuntimeError("quota broker node identity does not match its named lab service")
        cluster_ids.add(env.get("CLUSTER_ID"))
        identities[service] = info["Id"]
    if set(identities) != {f"broker-{broker}" for broker in range(1, 7)} or not docker_id \
            or not actual_cluster_id or cluster_ids != {actual_cluster_id}:
        raise RuntimeError("quota lab cluster identity is not verified")
    return {"project": project, "override": str(override), "overrideSha256": hashlib.sha256(override.read_bytes()).hexdigest(),
            "clusterId": actual_cluster_id, "dockerServerId": docker_id, "containers": identities}


class QuotaLab(audit.DockerQuotaReader):
    def __init__(self, project=None, override=None):
        self.project = project or os.environ.get("COMPOSE_PROJECT_NAME", "")
        self.override = Path(override or os.environ.get("ACCEPTANCE_COMPOSE_OVERRIDE", ""))
        super().__init__(self.project, self.override)
        self.compose = self.command[:self.command.index("exec")]

    @staticmethod
    def run(args):
        reply = subprocess.run(args, capture_output=True, text=True, timeout=45)
        if reply.returncode:
            raise RuntimeError("quota lab command failed: " + (reply.stdout + reply.stderr)[-1200:])
        return reply.stdout

    def identity(self):
        # Check filesystem ownership before talking to any configured endpoint.
        if not re.fullmatch(r"task14-[a-z0-9][a-z0-9-]*", self.project) or not self.override.is_absolute() \
                or not self.override.resolve().is_relative_to((ROOT / "results").resolve()) \
                or (self.override.parent / "project.txt").read_text().strip() != self.project:
            raise RuntimeError("quota writes require an owned isolated task14 lab")
        ids = self.run(self.compose + ["ps", "-aq"]).split()
        if not ids:
            raise RuntimeError("quota lab has no containers")
        containers = json.loads(self.run(["docker", "inspect", *ids]))
        self.verified_containers = containers
        output = self.run(self.command[:self.command.index("/opt/kafka/bin/kafka-configs.sh")] + [
            "/opt/kafka/bin/kafka-metadata-quorum.sh", "--bootstrap-server", "broker-1:9092", "describe", "--status"])
        cluster = re.search(r"^ClusterId:\s*(\S+)\s*$", output, re.MULTILINE)
        docker_id = self.run(["docker", "info", "--format", "{{.ID}}"]).strip()
        return validate_lab_metadata(self.project, self.override, containers, cluster.group(1) if cluster else None, docker_id)

    def write(self, entity, desired, expected=None):
        current = current_entity(self.read()[0], entity)
        if expected is not None and current != expected:
            raise RuntimeError("quota ownership lost immediately before alteration")
        args = self.command[:-1] + ["--alter"]
        for key, kind in (("user", "users"), ("client_id", "clients")):
            if key in entity:
                args += ["--entity-type", kind]
                args += ["--entity-default"] if entity[key] is None else ["--entity-name", entity[key]]
        deleted = sorted(set(current) - set(desired))
        if deleted:
            args += ["--delete-config", ",".join(deleted)]
        if desired:
            args += ["--add-config", ",".join(f"{key}={value}" for key, value in sorted(desired.items()))]
        self.run(args)

    def read(self):
        entries, _ = super().read()
        callbacks = []
        self.callback_coverage_known = True
        for broker in range(1, 7):
            config = self.describe("--entity-type", "brokers", "--entity-name", str(broker), "--all")
            values = re.findall(r"\bclient\.quota\.callback\.class=([^\s,]+)", config)
            if not values:
                self.callback_coverage_known = False
            callbacks += values
        custom = [value for value in callbacks if value not in ("null", "None", '""')]
        return entries, custom[0] if custom else None if self.callback_coverage_known else "UNVERIFIED_CALLBACK_CONFIGURATION"


def current_entity(entries, entity):
    return next((dict(entry["quotas"]) for entry in audit.normalize_entries(entries) if entity_of(entry) == entity), {})


def durable_save(path, document):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.is_symlink():
        raise RuntimeError("quota state must not be a symlink")
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, prefix=path.name + ".", delete=False) as stream:
        temporary = Path(stream.name)
        json.dump(document, stream, indent=2)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    try:
        os.replace(temporary, path)
        if os.name != "nt":
            directory_fd = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
    finally:
        temporary.unlink(missing_ok=True)


def exclusive_operation(method):
    """Serialize this helper's writers; the OS releases the lock after a process crash."""
    @wraps(method)
    def locked(self, *args, **kwargs):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        lock_path = self.path.with_name(self.path.name + ".lock")
        if lock_path.is_symlink():
            raise RuntimeError("quota operation lock must not be a symlink")
        with lock_path.open("a+b") as stream:
            if stream.seek(0, os.SEEK_END) == 0:
                stream.write(b"0")
                stream.flush()
            stream.seek(0)
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            try:
                return method(self, *args, **kwargs)
            finally:
                stream.seek(0)
                if os.name == "nt":
                    msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    fcntl.flock(stream.fileno(), fcntl.LOCK_UN)
    return locked


class QuotaPolicy:
    def __init__(self, lab, state_path):
        self.lab, self.path = lab, Path(state_path)

    @exclusive_operation
    def apply(self, mode, client_id, rate=None):
        if mode not in {"preserve", "none", "explicit"} or not client_id or mode == "explicit" and (type(rate) is not int or rate <= 0) \
                or mode != "explicit" and rate is not None:
            raise ValueError("quota mode/rate combination is invalid")
        identity = self.lab.identity()
        entries, callback = self.lab.read()
        effective = audit.effective_quota(entries, client_id, "ANONYMOUS", callback_class=callback)
        if self.path.is_symlink():
            raise RuntimeError("quota state must not be a symlink")
        if self.path.exists() and json.loads(self.path.read_text()).get("status") != "RESTORED":
            raise RuntimeError("previous quota ownership has not been restored")
        if mode == "preserve":
            return self.report(mode, entries, callback, effective)
        if not effective["complete"]:
            raise RuntimeError("effective quota source is unknown; mutation is not admitted")
        selected = [entry for entry in audit.normalize_entries(entries)
                    if audit.precedence(entry, client_id, "ANONYMOUS") is not None and entry["quotas"]]
        targets = [(entity_of(entry), {}) for entry in selected] if mode == "none" else [
            ({"user": "ANONYMOUS", "client_id": client_id}, {
                **current_entity(entries, {"user": "ANONYMOUS", "client_id": client_id}), "producer_byte_rate": rate})]
        state = {"schemaVersion": 2, "identity": identity, "clientId": client_id, "mode": mode, "status": "APPLYING",
                 "changes": [{"entity": entity, "original": current_entity(entries, entity),
                              "lastOwned": current_entity(entries, entity), "target": target, "status": "PENDING"}
                             for entity, target in targets]}
        durable_save(self.path, state)  # All originals, before the first alteration.
        for change in state["changes"]:
            current = current_entity(self.lab.read()[0], change["entity"])
            if current != change["lastOwned"]:
                raise RuntimeError("quota ownership lost before alteration")
            change["lastOwned"], change["status"] = change["target"], "APPLYING"
            durable_save(self.path, state)  # Crash-safe expected owned value, even if the HTTP/CLI result is lost.
            self.lab.write(change["entity"], change["target"], expected=current)
            if current_entity(self.lab.read()[0], change["entity"]) != change["target"]:
                raise RuntimeError("quota alteration read-back failed")
            change["status"] = "OWNED"
            durable_save(self.path, state)
        entries, callback = self.lab.read()
        effective = audit.effective_quota(entries, client_id, "ANONYMOUS", callback_class=callback)
        if not effective["complete"] or mode == "none" and any(effective["sources"][key] != "unlimited" for key in audit.QUOTA_KEYS) \
                or mode == "explicit" and effective["producer_byte_rate"] != rate:
            raise RuntimeError("effective quota verification failed")
        state["status"] = "OWNED"
        durable_save(self.path, state)
        return self.report(mode, entries, callback, effective)

    @exclusive_operation
    def restore(self):
        if self.path.is_symlink():
            raise RuntimeError("quota state must not be a symlink")
        if not self.path.exists():
            return {"complete": True, "status": "NO_OWNED_QUOTAS"}
        state = json.loads(self.path.read_text())
        if state.get("status") == "RESTORED":
            return {"complete": True, "status": "ALREADY_RESTORED"}
        if state["identity"] != self.lab.identity():
            raise RuntimeError("quota restore lab identity changed")
        lost = []
        for change in reversed(state["changes"]):
            if change["status"] == "RESTORED":
                continue
            current = current_entity(self.lab.read()[0], change["entity"])
            if current == change["original"]:
                change["status"] = "RESTORED"
            elif change["status"] == "OWNERSHIP_LOST" or current != change["lastOwned"]:
                lost.append(change["entity"])
                change["status"] = "OWNERSHIP_LOST"
            else:
                self.lab.write(change["entity"], change["original"], expected=current)
                if current_entity(self.lab.read()[0], change["entity"]) != change["original"]:
                    raise RuntimeError("quota restore read-back failed")
                change["status"] = "RESTORED"
            durable_save(self.path, state)
        state["status"] = "OWNERSHIP_LOST" if lost else "RESTORED"
        durable_save(self.path, state)
        return {"complete": not lost, "status": state["status"], "ownershipLost": lost}

    def report(self, mode, entries, callback, effective):
        return {"schemaVersion": 2, "mode": mode, "entries": audit.normalize_entries(entries),
                "callbackClass": callback, "effective": effective,
                "liveCollected": isinstance(self.lab, QuotaLab),
                "runtimeVerified": isinstance(self.lab, QuotaLab) and effective["complete"]
                    and getattr(self.lab, "callback_coverage_known", False),
                "physicalThrottleVerified": False,
                "generatedAt": datetime.now(timezone.utc).isoformat(), "origin": "ISOLATED_LAB_QUOTA_POLICY"}


def state_path(project):
    if not re.fullmatch(r"task14-[a-z0-9][a-z0-9-]*", project):
        raise RuntimeError("quota state requires an isolated task14 project")
    return ROOT / "results/lab-state" / (project + "-client-quotas-v2.json")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=["apply", "restore", "cleanup"])
    parser.add_argument("--mode", choices=["preserve", "none", "explicit"])
    parser.add_argument("--client-id", default="replica-recovery-v2")
    parser.add_argument("--quota-bytes-per-second", type=int)
    parser.add_argument("--phase", default="all")
    args = parser.parse_args()
    if args.operation == "apply" and args.mode is None:
        parser.error("apply requires an explicit --mode")
    resource_output = None
    if args.operation == "cleanup":
        reply = subprocess.run([sys.executable, str(ROOT / "infrastructure/scripts/lab-resources.py"), "cleanup", args.phase],
                               capture_output=True, text=True, timeout=180)
        if reply.returncode:
            raise RuntimeError(reply.stderr or reply.stdout)
        resource_output = reply.stdout
        resource_result = json.loads(resource_output)
        if not isinstance(resource_result, dict) or type(resource_result.get("success")) is not bool \
                or not isinstance(resource_result.get("errors"), list) or not isinstance(resource_result.get("details"), dict):
            raise RuntimeError("invalid lab cleanup result")
        if args.phase not in {"all", "reassignments"}:
            print(reply.stdout, end="")
            return
    project = os.environ.get("COMPOSE_PROJECT_NAME", "")
    if args.operation != "apply" and (not project.startswith("task14-") or not state_path(project).exists()):
        if resource_output is not None:
            print(resource_output, end="")
        else:
            print(json.dumps({"complete": True, "status": "NO_OWNED_QUOTAS"}))
        return
    manager = QuotaPolicy(QuotaLab(), state_path(project))
    result = manager.apply(args.mode, args.client_id, args.quota_bytes_per_second) if args.operation == "apply" else manager.restore()
    if resource_output is not None:
        resource_result["details"]["clientQuotas"] = result
        if result.get("complete") is not True:
            resource_result["success"] = False
            resource_result["errors"].append("Client quota restoration is incomplete: " + str(result.get("status")))
        print(json.dumps(resource_result))
        if not resource_result["success"]:
            raise SystemExit(1)
        return
    print(json.dumps(result))
    if result.get("complete") is False:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
