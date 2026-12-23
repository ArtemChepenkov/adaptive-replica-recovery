#!/usr/bin/env python3
"""Offline plan/render and conservative normalization of original acceptance artifacts.

This program makes no network calls. Missing observations stay missing: confirmed
settings do not imply a measured effect or a complete admission ledger.
"""
import argparse
import importlib.util
import hashlib
import json
import math
from pathlib import Path
from pathlib import PurePosixPath
import statistics
import re
import xml.etree.ElementTree as ET
from datetime import datetime

CASES = ("rate-up-down", "concurrency-up-down", "draining", "stale", "source-lost", "source-restart", "conflict",
         "partial-apply", "stop-restart", "legacy", "ui")
ROOT = Path(__file__).resolve().parents[2]
_observer_spec = importlib.util.spec_from_file_location('fast_recovery_observer', Path(__file__).with_name('fast_recovery_observer.py'))
_observer = importlib.util.module_from_spec(_observer_spec)
_observer_spec.loader.exec_module(_observer)


def sha256_file(path):
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(block)
    return digest.hexdigest()


def _owned_file(root, name):
    if not isinstance(name, str) or not name or '\\' in name or ':' in name:
        raise ValueError('artifact requires a portable workspace-relative path')
    relative = PurePosixPath(name)
    if relative.is_absolute() or any(part in ('..', '.') for part in relative.parts):
        raise ValueError('artifact path escapes its declared root')
    root = Path(root).resolve()
    file = root.joinpath(*relative.parts)
    if root not in file.resolve().parents or not file.is_file() \
            or any(parent.is_symlink() for parent in (file, *file.parents) if parent != root and root in parent.parents):
        raise ValueError('artifact must be a regular file inside its declared root')
    return file


def _verify_source_hashes(hashes, source_root):
    if not isinstance(hashes, dict) or not 1 <= len(hashes) <= 512:
        raise ValueError('bounded source hashes required')
    for name, expected in hashes.items():
        if not isinstance(expected, str) or not re.fullmatch('[0-9a-f]{64}', expected) \
                or sha256_file(_owned_file(source_root, name)) != expected:
            raise ValueError('component proof source hash does not match the current workspace')


def verify_lifecycle_proof(proof_path, source_root=ROOT, report_root=None):
    proof_path = Path(proof_path)
    if not proof_path.is_file() or proof_path.is_symlink() or proof_path.stat().st_size > 512 * 1024:
        raise ValueError('bounded regular lifecycle proof required')
    proof = read(proof_path)
    if not isinstance(proof, dict) or type(proof.get('schemaVersion')) is not int or proof.get('schemaVersion') != 1 \
            or proof.get('provenance') != 'DETERMINISTIC_COMPONENT_TESTS':
        raise ValueError('explicit deterministic component-test provenance required')
    hashes, reports, claims = proof.get('sourceSha256'), proof.get('reports'), proof.get('claims')
    if not isinstance(hashes, dict) or not 1 <= len(hashes) <= 512 or not isinstance(reports, list) or not 1 <= len(reports) <= 32:
        raise ValueError('bounded source hashes and JUnit reports required')
    _verify_source_hashes(hashes, source_root)
    report_root = source_root if report_root is None else report_root
    tested = set()
    for report in reports:
        if not isinstance(report, dict):
            raise ValueError('typed report reference required')
        file = _owned_file(report_root, report.get('path'))
        if file.stat().st_size > 10 * 1024 * 1024 or sha256_file(file) != report.get('sha256'):
            raise ValueError('lifecycle report hash does not match')
        names = report.get('testNames')
        if not isinstance(names, list) or not 1 <= len(names) <= 128 or any(not isinstance(n, str) or not n for n in names):
            raise ValueError('exact relevant test names required')
        try:
            data = file.read_bytes()
            if b'<!DOCTYPE' in data or b'<!ENTITY' in data:
                raise ValueError('plain JUnit XML required')
            document = ET.fromstring(data)
        except ET.ParseError as error:
            raise ValueError('invalid JUnit lifecycle report') from error
        suites = [suite for suite in document.iter('testsuite') if suite.get('name') == report.get('suite')]
        if len(suites) != 1 or any(int(suites[0].get(key, '0')) != 0 for key in ('failures', 'errors')):
            raise ValueError('matching passing JUnit suite required')
        for name in names:
            cases = [case for case in suites[0].iter('testcase') if case.get('name') == name]
            if not cases or any(any(case.find(tag) is not None for tag in ('failure', 'error', 'skipped')) for case in cases):
                raise ValueError('claimed lifecycle test was not actually passed')
            tested.add((report['suite'], name))
    if len(tested) < 2 or not isinstance(claims, dict) \
            or any(type(claims.get(name)) is not bool for name in ('stoppedDuringPendingIo', 'oldCallbackFenced', 'workersStopped')) \
            or type(claims.get('lateWritesAfterStop')) is not int or claims['lateWritesAfterStop'] < 0:
        raise ValueError('typed lifecycle claims and at least two relevant passed tests required')
    return {**proof, 'verified': True, 'verification': {'verified': True, 'sourceHashesMatch': True,
            'reportsPassed': True, 'interpretation': 'DETERMINISTIC_COMPONENTS_ONLY_NOT_PHYSICAL_THREADS'}}


def copy_lifecycle_proof(source, directory, source_root=ROOT):
    original_digest = sha256_file(Path(source))
    proof = verify_lifecycle_proof(source, source_root)
    directory = Path(directory)
    if not directory.is_dir() or directory.is_symlink() or (directory/'lifecycle-proof.json').exists() \
            or (directory/'lifecycle-reports').exists():
        raise ValueError('fresh case lifecycle destinations required')
    (directory/'lifecycle-reports').mkdir()
    copies = []
    for index, report in enumerate(proof['reports']):
        original = _owned_file(source_root, report['path'])
        data = original.read_bytes()
        if hashlib.sha256(data).hexdigest() != report['sha256']:
            raise ValueError('report changed while copying lifecycle proof')
        relative = f'lifecycle-reports/report-{index:02}.xml'
        (directory/relative).write_bytes(data)
        copies.append({**report, 'path': relative, 'originalPath': report['path']})
    if sha256_file(Path(source)) != original_digest:
        raise ValueError('lifecycle capsule changed while copying')
    copied = {**proof, 'reports': copies, 'originalProofSha256': original_digest}
    (directory/'lifecycle-proof.json').write_text(json.dumps(copied, ensure_ascii=False, indent=2), encoding='utf-8')
    return copied


def verify_partial_evidence(source, source_root=ROOT):
    source = Path(source)
    if not source.is_file() or source.is_symlink() or source.stat().st_size > 512 * 1024:
        raise ValueError('bounded regular partial-apply evidence required')
    evidence = read(source)
    if not isinstance(evidence, dict) or type(evidence.get('schemaVersion')) is not int \
            or evidence.get('schemaVersion') != 2 or evidence.get('case') != 'partial-apply' \
            or evidence.get('environment') != 'FAKE_BACKEND' or evidence.get('provenance') != 'DETERMINISTIC_COMPONENT_TESTS':
        raise ValueError('explicit deterministic FAKE_BACKEND partial-apply evidence required')
    _verify_source_hashes(evidence.get('sourceSha256'), source_root)
    artifacts = evidence.get('rawSources')
    if not isinstance(artifacts, list) or not 1 <= len(artifacts) <= 64:
        raise ValueError('bounded raw component-test artifacts required')
    seen = set()
    for item in artifacts:
        if not isinstance(item, dict):
            raise ValueError('typed raw artifact reference required')
        name, expected = item.get('path'), item.get('sha256')
        if not isinstance(name, str) or name in seen or name in ('evidence.json','check.json','input-evidence.sha256','input-verification.json'):
            raise ValueError('raw artifact would overwrite an evidence document')
        file = _owned_file(source.parent, name)
        if file.stat().st_size > 10 * 1024 * 1024 or not isinstance(expected, str) \
                or not re.fullmatch('[0-9a-f]{64}', expected) or sha256_file(file) != expected:
            raise ValueError('partial-apply raw artifact hash does not match')
        seen.add(name)
    return {**evidence, 'verification': {'verified': True, 'sourceHashesMatch': True, 'rawSourcesMatch': True,
            'interpretation': 'DETERMINISTIC_COMPONENTS_ONLY_NOT_KAFKA_PARTIAL_FAILURE'}}


def copy_partial_evidence(source, directory, source_root=ROOT):
    source, directory = Path(source), Path(directory)
    original_digest = sha256_file(source)
    evidence = verify_partial_evidence(source, source_root)
    if not directory.is_dir() or directory.is_symlink() or (directory/'evidence.json').exists():
        raise ValueError('fresh case partial-apply destinations required')
    for item in evidence['rawSources']:
        relative = PurePosixPath(item['path'])
        destination = directory.joinpath(*relative.parts)
        if destination.exists() or destination.is_symlink() or directory.resolve() not in destination.resolve().parents \
                or any(p.is_symlink() for p in destination.parents if directory in p.parents):
            raise ValueError('raw artifact destination must be fresh and owned')
        data = _owned_file(source.parent, item['path']).read_bytes()
        if hashlib.sha256(data).hexdigest() != item['sha256']:
            raise ValueError('partial-apply artifact changed while copying')
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(data)
    if sha256_file(source) != original_digest:
        raise ValueError('partial-apply evidence changed while copying')
    evidence = {**evidence, 'originalEvidenceSha256': original_digest}
    (directory/'evidence.json').write_text(json.dumps(evidence, ensure_ascii=False, indent=2), encoding='utf-8')
    return evidence


def plan(case, output, root=ROOT):
    root, output = root.resolve(), Path(output).resolve()
    if case not in (*CASES, "all"):
        raise ValueError("unsupported acceptance case")
    if root / "results" not in output.parents or output.exists():
        raise ValueError("choose a fresh output directory under this workspace/results")
    return {"schemaVersion": 2, "cases": list(CASES) if case == "all" else [case],
            "output": str(output), "serial": True, "physicalRun": False}


def read(path, default=None):
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else default


def rows(path):
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def _execution_identity(directory):
    """Bind V2 telemetry to the task accepted by this archived Runner experiment."""
    accepted, experiment = (read(_owned_file(directory, name)) for name in ('accepted.json', 'experiment.json'))
    experiment_id = accepted.get('id')
    if not isinstance(experiment_id, str) or not re.fullmatch(r'[A-Za-z0-9_-]+', experiment_id) \
            or experiment.get('id') != experiment_id or (experiment.get('spec') or {}).get('schemaVersion') != 2:
        raise ValueError('own accepted V2 experiment identity required')
    ids, markers = set(), set()
    for event in rows(_owned_file(directory, 'events.log')):
        if not isinstance(event, dict):
            raise ValueError('structured Runner events required')
        message = event.get('message', '')
        if not isinstance(message, str) or not any(marker in message for marker in ('RECOVERY_REQUEST_ACCEPTED', 'RECOVERY_TASK')):
            continue
        match = re.fullmatch(r'(RECOVERY_REQUEST_ACCEPTED|RECOVERY_TASK) ([A-Za-z0-9_-]+)', message)
        if not match or event.get('source') != 'cruise-control' or event.get('severity') != 'INFO' \
                or event.get('experimentId', experiment_id) != experiment_id \
                or event.get('executionId', match[2]) != match[2]:
            raise ValueError('recovery task event must belong to this Runner experiment')
        markers.add(match[1])
        ids.add(match[2])
    if len(ids) != 1 or 'RECOVERY_REQUEST_ACCEPTED' not in markers:
        raise ValueError('one accepted V2 recovery execution required')
    return {'experimentId': experiment_id, 'executionId': next(iter(ids)), 'markers': sorted(markers), 'verified': True}


def _controller_cleanup(directory, execution):
    lab = read(_owned_file(directory, 'cleanup.json'), {}) if (directory/'cleanup.json').exists() else {}
    attempts = lab.get('attempts') or []
    def elapsed(name):
        path = directory/name
        if not path.exists():
            return None
        value = _owned_file(directory, name).read_text().strip()
        return int(value) if re.fullmatch(r'[0-9]+', value) else None
    name = 'control-after-cleanup-sample.json'
    sample = read(_owned_file(directory, name), {}) if (directory/name).exists() else {}
    control = (sample.get('body') or {}).get('coordinatedControl') or {}
    resets, observed, completed = elapsed('cleanup-resets-observer-end.txt'), sample.get('observerElapsedNanos'), elapsed('cleanup-observer-end.txt')
    return {'executionId': control.get('executionId'), 'phase': control.get('phase'),
        'resetsCompletedElapsedNanos': resets, 'observedElapsedNanos': observed, 'cleanupCompletedElapsedNanos': completed,
        'verified': bool(execution and control.get('executionId') == execution and control.get('phase') == 'STOPPED'
            and len(attempts) >= 2 and all(attempt.get('verified') is True for attempt in attempts[-2:])
            and lab.get('foreignChangesPreserved') is True
            and all(type(value) is int and value >= 0 for value in (resets, observed, completed))
            and resets < observed <= completed), 'rawSource': name}


def finite(value):
    return type(value) in (int, float) and math.isfinite(value)


def duration_nanos(value):
    match = re.fullmatch(r"(?:PT)?(\d+(?:\.\d+)?)(ms|s|m|h|S|M|H)", str(value))
    if not match:
        raise ValueError("unsupported explicit duration")
    factor = {"ms": 1_000_000, "s": 1_000_000_000, "m": 60_000_000_000, "h": 3_600_000_000_000}[match[2].lower()]
    return int(float(match[1]) * factor)


def validate_profile(profile):
    if not isinstance(profile, dict) or profile.get("schemaVersion") != 2:
        raise ValueError("explicit schema2 measurement profile required")
    control = profile["recovery"]["control"]
    if control["mode"] not in ("COORDINATED", "COORDINATED_RATE_ONLY", "FIXED", "STOCK", "LEGACY_AIMD"):
        raise ValueError("unsupported explicit mode")
    rate, concurrency = control["throttle"], control["concurrency"]
    for group, keys in ((rate, ("minBytesPerSecond", "initialBytesPerSecond", "maxBytesPerSecond")),
                        (concurrency, ("min", "initial", "max"))):
        values = [group[key] for key in keys]
        if any(type(value) is not int or value <= 0 for value in values) or not values[0] <= values[1] <= values[2]:
            raise ValueError("explicit positive ordered limits required")
    if concurrency["max"] > 6 or rate["maxBytesPerSecond"] > 1024**3:
        raise ValueError("technical acceptance profile exceeds the bounded lab capacity")
    horizon = duration_nanos(profile["measurement"]["horizon"])
    drain = duration_nanos(profile["measurement"]["cohortDrainTimeout"])
    if horizon <= 0 or horizon > 1800 * 10**9 or drain <= 0 or drain > 30 * 10**9 \
            or duration_nanos(profile["timeout"]) < horizon + drain:
        raise ValueError("bounded positive measurement intervals required")
    return profile


def _grows(action):
    before, target = action.get("before") or {}, action.get("target") or {}
    return any(target.get(key, 0) > before.get(key, math.inf) for key in ("rateBytesPerSecond", "concurrency"))


def _stale_facts(directory, raw, sources, config, manifest):
    proxies = rows(directory / "proxy-samples.jsonl")
    groups = {}
    for row in proxies:
        body = row.get("body") or {}
        key = (body.get("loadSessionId"), body.get("sourceInstanceId"), body.get("snapshotSequence"), body.get("sourceElapsedNanos"))
        if all(value is not None for value in key):
            groups.setdefault(key, []).append(row)
    threshold = duration_nanos(config["recovery"]["control"]["observation"]["maxSnapshotAge"])
    manifest["maxSnapshotAgeNanos"] = threshold
    candidates = [group for group in groups.values() if len(group) >= 2 and group[-1]["observerElapsedNanos"] - group[0]["observerElapsedNanos"] > threshold]
    if not candidates:
        return
    cached = candidates[0]
    first, last = cached[0]["observerElapsedNanos"], cached[-1]["observerElapsedNanos"]
    duplicate_controls = [r for r in raw if first <= r.get("observerElapsedNanos", -1) <= last]
    stale = [r for r in duplicate_controls if (r.get("body", {}).get("coordinatedControl") or {}).get("phase") == "METRICS_STALE"]
    manifest["cachedHttp200Observed"] = True
    manifest["staleAgeNanos"] = last - first
    before = [r for r in raw if r.get("observerElapsedNanos", -1) < first]
    baseline = ((before[-1].get("body", {}).get("coordinatedControl") or {}).get("lastAction") or {}) if before else {}
    generation = baseline.get("actionGeneration", -1)
    if stale and duplicate_controls:
        manifest["growthOnDuplicate"] = any(
            (a := (r.get("body", {}).get("coordinatedControl") or {}).get("lastAction") or {}).get("status") == "CONFIRMED"
            and a.get("actionGeneration", -1) > generation and _grows(a) for r in duplicate_controls)
    fallback = config["recovery"]["control"]["throttle"]["fallbackBytesPerSecond"]
    minimum_c = config["recovery"]["control"]["concurrency"]["min"]
    manifest["fallbackReadbackVerified"] = bool(stale) and any(
        r.get("verified") and r.get("rateBytesPerSecond") == fallback and r.get("concurrency") == minimum_c
        and first + threshold <= r.get("observerElapsedNanos", -1) <= last + 2_000_000_000 for r in manifest["readbacks"])
    direct = [r for r in sources if first <= r.get("observerElapsedNanos", -1) <= last]
    identities = {(r["body"].get("loadSessionId"), r["body"].get("sourceInstanceId")) for r in direct}
    manifest["measurementSourceContinuous"] = len(identities) == 1 and len({r["body"].get("snapshotSequence") for r in direct}) >= 3
    restorations = [r for r in rows(directory / "injections.jsonl") if r.get("kind") == "CC_ONLY_FRESH_RESTORED"]
    if restorations:
        restored = restorations[-1]["observerElapsedNanos"]
        later = [r for r in raw if r.get("observerElapsedNanos", -1) >= restored]
        for r in later:
            action = (r.get("body", {}).get("coordinatedControl") or {}).get("lastAction") or {}
            if action.get("status") != "CONFIRMED" or not _grows(action) or action.get("actionGeneration", -1) <= generation:
                continue
            matching = [s for s in sources if restored <= s.get("observerElapsedNanos", -1) <= r["observerElapsedNanos"]]
            if matching:
                epochs = matching[-1]["body"].get("epochs") or []
                manifest["freshEpochsBeforeGrowth"] = len({e["sequence"] for e in epochs if e.get("startElapsedNanos", -1) >= cached[-1]["body"]["sourceElapsedNanos"]})
            break


def _source_identity(body):
    values = body.get("loadSessionId"), body.get("sourceInstanceId")
    return values if all(isinstance(value, str) and value for value in values) else None


def _lost_source_facts(directory, raw, sources, config, manifest):
    threshold = duration_nanos(config["recovery"]["control"]["observation"]["maxSnapshotAge"])
    manifest.update(maxSnapshotAgeNanos=threshold, lostSourceHttpFailureObserved=False,
        sourceLossDurationNanos=0, fallbackReadbackVerified=False, measurementSourceContinuous=False,
        growthWhileSourceLost=None, freshEpochsBeforeGrowth=0,
        sourceLossExperimentCompleted=read(directory/"experiment.json", {}).get("state") == "COMPLETED")
    injections = rows(directory/"injections.jsonl")
    starts = [row for row in injections if row.get("kind") == "CC_ONLY_SOURCE_LOST"]
    ends = [row for row in injections if row.get("kind") == "CC_ONLY_FRESH_RESTORED"]
    if len(starts) != 1 or len(ends) != 1:
        return
    first, restored = starts[0].get("observerElapsedNanos"), ends[0].get("observerElapsedNanos")
    if type(first) is not int or type(restored) is not int or not 0 <= first < restored:
        return
    responses = [row for row in rows(directory/"proxy-response-samples.jsonl")
        if type(row.get("observerElapsedNanos")) is int and first <= row["observerElapsedNanos"] < restored]
    failures = [row for row in responses if row.get("httpStatus") == 503]
    span = max((row["observerElapsedNanos"] for row in failures), default=0) - min(
        (row["observerElapsedNanos"] for row in failures), default=0)
    manifest["sourceLossDurationNanos"] = span
    manifest["lostSourceHttpFailureObserved"] = len(failures) >= 2 and span > threshold and len(failures) == len(responses)
    during = [row for row in raw if first <= row.get("observerElapsedNanos", -1) < restored]
    stale = [row for row in during if (row.get("body", {}).get("coordinatedControl") or {}).get("phase") == "METRICS_STALE"]
    before = [row for row in raw if row.get("observerElapsedNanos", -1) < first]
    baseline_control = before[-1].get("body", {}).get("coordinatedControl") or {} if before else {}
    baseline = baseline_control.get("lastAction") or {}
    if baseline.get("actionGeneration") is not None and stale:
        manifest["growthWhileSourceLost"] = any((action := (row.get("body", {}).get("coordinatedControl") or {}).get("lastAction") or {}).get("status") == "CONFIRMED"
            and action.get("actionGeneration", -1) > baseline["actionGeneration"] and _grows(action) for row in during)
    fallback = config["recovery"]["control"]["throttle"]["fallbackBytesPerSecond"]
    minimum_c = config["recovery"]["control"]["concurrency"]["min"]
    manifest["fallbackReadbackVerified"] = bool(stale) and any(row.get("verified") is True
        and row.get("rateBytesPerSecond") == fallback and row.get("concurrency") == minimum_c
        and first + threshold <= row.get("observerElapsedNanos", -1) < restored for row in manifest["readbacks"])
    direct = [row for row in sources if first <= row.get("observerElapsedNanos", -1) < restored]
    identities = {_source_identity(row["body"]) for row in direct}
    sequences = [row["body"].get("snapshotSequence") for row in direct]
    elapsed = [row["body"].get("sourceElapsedNanos") for row in direct]
    manifest["measurementSourceContinuous"] = len(identities) == 1 and None not in identities and len(direct) >= 3 \
        and all(type(value) is int for value in sequences + elapsed) \
        and all(a < b for a, b in zip(sequences, sequences[1:])) and all(a < b for a, b in zip(elapsed, elapsed[1:]))
    later_sources = [row for row in sources if row.get("observerElapsedNanos", -1) >= restored]
    if not later_sources or not manifest["measurementSourceContinuous"]:
        return
    cutoff = later_sources[0]["body"].get("sourceElapsedNanos")
    identity = next(iter(identities))
    if type(cutoff) is not int or _source_identity(later_sources[0]["body"]) != identity:
        return
    for row in raw:
        if row.get("observerElapsedNanos", -1) < restored:
            continue
        action = (row.get("body", {}).get("coordinatedControl") or {}).get("lastAction") or {}
        if action.get("status") != "CONFIRMED" or not _grows(action) \
                or action.get("actionGeneration", -1) <= baseline.get("actionGeneration", -1):
            continue
        matching = [sample for sample in later_sources if sample["observerElapsedNanos"] <= row["observerElapsedNanos"]]
        if matching and all(_source_identity(sample["body"]) == identity for sample in matching):
            minimum = config["recovery"]["control"]["observation"]["minEpochSamples"]
            ratio = config["recovery"]["control"]["reaction"]["healthyRatio"]
            healthy = set()
            for epoch in matching[-1]["body"].get("epochs", []):
                aggregate = epoch.get("aggregates") or {}
                completed, errors, p99 = (aggregate.get(key) for key in ("completed", "errors", "p99Ms"))
                if (type(epoch.get("sequence")) is int and type(epoch.get("startElapsedNanos")) is int
                        and type(epoch.get("endElapsedNanos")) is int
                        and cutoff <= epoch["startElapsedNanos"] < epoch["endElapsedNanos"] <= matching[-1]["body"].get("sourceElapsedNanos", -1)
                        and type(completed) is int and completed >= minimum
                        and type(errors) is int and 0 <= errors <= completed and finite(p99)
                        and p99 <= config["slo"]["produceP99Ms"] * ratio
                        and errors / completed <= config["slo"]["maxErrorRate"] * ratio):
                    healthy.add(epoch["sequence"])
            manifest["freshEpochsBeforeGrowth"] = len(healthy)
        break


def _docker_started_at_nanos(value):
    # Docker uses RFC3339Nano. Python 3.10 fromisoformat rejects nine digits;
    # newer Python accepts them but truncates to microseconds. Keep exact order.
    match = re.fullmatch(r'(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2})', value)
    if not match:
        raise ValueError('invalid Docker StartedAt')
    seconds = datetime.fromisoformat(match[1] + match[3].replace('Z', '+00:00'))
    delta = seconds - datetime.fromisoformat('1970-01-01T00:00:00+00:00')
    return (delta.days * 86400 + delta.seconds) * 10**9 + int((match[2] or '').ljust(9, '0'))


def _source_restart_facts(directory, sources, config, manifest):
    before = read(directory/"source-before-restart.json", {})
    containers = [read(directory/name, {}) for name in ("container-before-restart.json", "container-after-restart.json")]
    first, last = containers
    project = manifest["executionContext"].get("composeProject")
    changed = False
    try:
        changed = (bool(project) and first.get("composeProject") == last.get("composeProject") == project
            and isinstance(first.get("id"), str) and bool(first["id"]) and first["id"] == last.get("id")
            and all(container.get("running") is True and type(container.get("pid")) is int and container["pid"] > 0 for container in containers)
            and first["pid"] != last["pid"] and _docker_started_at_nanos(first["startedAt"])
                < _docker_started_at_nanos(last["startedAt"]))
    except (KeyError, TypeError, ValueError):
        pass
    identity = _source_identity(before)
    known = identity is not None and before.get("schemaVersion") == 2 \
        and any(row.get("body") == before for row in sources)
    status = read(directory/"source-after-restart-status.json", {})
    response = read(directory/"source-after-restart-response.json", {})
    unavailable = status.get("state") == "IDLE" and status.get("runId") is None \
        and status.get("cleanupComplete") is True and response.get("httpStatus") == 409
    experiment, accepted, summary, measurement, injection = (read(directory/name, {}) for name in
        ("experiment.json", "accepted.json", "summary-api.json", "measurement-summary-api.json", "source-restart-injection.json"))
    summary_response = read(directory/"summary-api-response.json", {"httpStatus": 200})
    measurement_response = read(directory/"measurement-summary-api-response.json", {"httpStatus": 200})
    summary_code, measurement_code = summary_response.get("httpStatus"), measurement_response.get("httpStatus")
    summary_unavailable = summary_code == 503 and summary.get("status") == 503 \
        and summary_response.get("experimentId") == experiment.get("id")
    measurement_unavailable = measurement_code == 503 and measurement.get("status") == 503 \
        and measurement_response.get("experimentId") == experiment.get("id")
    summary_matches = summary_code == 200 and summary.get("experimentId") == experiment.get("id") \
        and summary.get("finalState") == "FAILED" and summary.get("reason") == "EXECUTION_FAILED"
    measurement_matches = measurement_code == 200 and measurement.get("experimentId") == experiment.get("id")
    event_messages = [row.get("message", "") for row in rows(directory/"events.log") if row.get("severity") == "ERROR"]
    source_errors = ("LOAD_GENERATOR_NOT_RUNNING_OR_REPLACED", "LOAD_V2_SOURCE_", "invalid Load Generator metrics schemaVersion 2",
                     "HTTP GET returned 409", "HTTP GET failed after")
    reason = any(any(error in message for error in source_errors) and not message.startswith("V2_STOP_OR_DRAIN_FAILED") for message in event_messages)
    preserved, incomplete_horizon, horizon_evidence = False, False, "UNAVAILABLE"
    try:
        horizon = duration_nanos(config["measurement"]["horizon"]) / 10**9
        preserved = horizon > 0 and duration_nanos(experiment["spec"]["measurement"]["horizon"]) / 10**9 == horizon \
            and (measurement_matches or measurement_unavailable)
        if measurement_matches:
            preserved = preserved and measurement.get("horizonSeconds") == horizon
            covered, missing = measurement.get("coveredDurationSeconds"), measurement.get("missingDurationSeconds")
            incomplete_horizon = finite(covered) and finite(missing) and 0 <= covered < horizon and missing > 0 \
                and abs(covered + missing - horizon) < 1e-6 and measurement.get("lifecycleComplete") is False
            horizon_evidence = "MEASUREMENT_SUMMARY"
        elif measurement_unavailable:
            # Keep the 503 body intact. Persisted Runner marks prove only the
            # early lifecycle stop; they do not supply a replacement SLO summary.
            timeline = experiment["timeline"]
            preserved = preserved and duration_nanos(timeline["horizon"]) / 10**9 == horizon
            fault, stopped = timeline["faultConfirmed"]["elapsedNanos"], timeline["measurementStopped"]["elapsedNanos"]
            incomplete_horizon = type(fault) is int and type(stopped) is int and 0 <= fault <= stopped < fault + horizon * 10**9
            horizon_evidence = "PERSISTED_RUNNER_TIMELINE"
    except (KeyError, TypeError, ValueError):
        pass
    terminal_file = directory/"terminal-observer.txt"
    terminal = int(terminal_file.read_text()) if terminal_file.exists() else -1
    start, end = injection.get("observerBeforeElapsedNanos"), injection.get("observerAfterElapsedNanos")
    failed = bool(experiment.get("id")) and experiment.get("state") == "FAILED" \
        and experiment.get("reason") == "EXECUTION_FAILED" and (summary_matches or summary_unavailable) \
        and (measurement_matches or measurement_unavailable) and experiment.get("recoveryStartedAt") is not None \
        and experiment["id"] == accepted.get("id") == injection.get("experimentId") \
        and injection.get("kind") == "ACTUAL_GENERATOR_RESTART" and injection.get("executionId") == manifest.get("executionId") \
        and type(injection.get("activeMovements")) is int and injection["activeMovements"] > 0 \
        and type(start) is int and type(end) is int and 0 <= start < end <= terminal and incomplete_horizon
    manifest.update(sourceRestartProcessChanged=bool(changed), sourceBeforeRestartKnown=known,
        sourceUnavailableAfterRestart=unavailable, restartFailedClosed=bool(failed), restartHorizonPreserved=preserved,
        restartSourcesNotMixed=bool(identity is not None and sources and all(_source_identity(row.get("body") or {}) == identity for row in sources)),
        restartFailureReasonObserved=reason, watchdogTimedOut=(directory/"watchdog.txt").exists(),
        restartSummaryAvailability={"summaryHttpStatus": summary_code, "measurementSummaryHttpStatus": measurement_code,
            "horizonEvidence": horizon_evidence},
        sourceRestartIdentities={"before": before if identity is not None else None, "after": None,
            "afterAvailability": "NO_ACTIVE_V2_SESSION" if unavailable else "UNVERIFIED",
            "beforeContainer": first, "afterContainer": last})


def _effects(points, actions):
    output = []
    for action in actions:
        if action.get("status") != "CONFIRMED" or action.get("coordinate") != "RATE":
            continue
        confirmed = action.get("confirmedElapsedNanos")
        if type(confirmed) is not int or not action.get("before") or not action.get("target"):
            continue
        before, after, seen = [], [], set()
        previous_time = None
        for control in points:
            progress = control.get("progress") or {}
            sampled = progress.get("sampledElapsedNanos")
            if control.get("executionId") != action["executionId"] or type(sampled) is not int or sampled in seen:
                continue
            if previous_time is not None and sampled < previous_time:
                # A cross-frame CC clock regression cannot support an effect.
                return []
            seen.add(sampled)
            # A measured P point is an interval ending at sampled; its start must
            # also follow confirmation. Never attribute a straddling interval.
            interval_after = previous_time is not None and previous_time >= confirmed
            previous_time = sampled
            latest = control.get("lastAction") or {}
            if latest.get("status") in ("REQUESTED", "APPLYING", "PARTIAL", "FAILED"):
                continue
            if not progress.get("measured") or not finite(progress.get("netBytesPerSecond")) or not progress.get("taskGroupId"):
                continue
            if sampled < confirmed and confirmed - sampled <= 15_000_000_000 and control.get("applied") == action["before"]:
                before.append(progress)
            elif sampled > confirmed and sampled - confirmed <= 15_000_000_000 and interval_after and control.get("applied") == action["target"] \
                    and latest.get("actionGeneration") == action.get("actionGeneration"):
                after.append(progress)
        for group in {p["taskGroupId"] for p in before}:
            b = [p for p in before if p["taskGroupId"] == group][-3:]
            a = [p for p in after if p["taskGroupId"] == group][:3]
            if len(b) < 3 or len(a) < 3:
                continue
            output.append({"executionId": action["executionId"], "actionGeneration": action["actionGeneration"],
                "kind": "NET_PROGRESS_CHANGE", "measured": True, "clockDomain": "CC",
                "beforeValue": statistics.median(p["netBytesPerSecond"] for p in b),
                "afterValue": statistics.median(p["netBytesPerSecond"] for p in a),
                "beforeTaskGroupId": group, "afterTaskGroupId": group,
                "beforeObservedElapsedNanos": b[-1]["sampledElapsedNanos"],
                "observedElapsedNanos": a[-1]["sampledElapsedNanos"],
                "beforeSamples": [p["sampledElapsedNanos"] for p in b],
                "afterSamples": [p["sampledElapsedNanos"] for p in a]})
            break
    return output


def _concurrency_progress(points, actions):
    """Measured copying after C confirmation; no throughput improvement is implied."""
    output = []
    for action in actions:
        confirmed = action.get("confirmedElapsedNanos")
        if action.get("status") != "CONFIRMED" or action.get("coordinate") != "CONCURRENCY" \
                or type(confirmed) is not int or confirmed < 0 or not action.get("target"):
            continue
        previous, seen = None, set()
        for control in points:
            if control.get("executionId") != action.get("executionId"):
                continue
            progress = control.get("progress") or {}
            sampled, group = progress.get("sampledElapsedNanos"), progress.get("taskGroupId")
            if type(sampled) is not int or sampled < 0 or sampled in seen:
                continue
            if previous is not None and sampled < previous[0]:
                return []
            seen.add(sampled)
            latest = control.get("lastAction") or {}
            same_action = (latest.get("executionId"), latest.get("actionGeneration"), latest.get("status"), control.get("applied"))
            interval_start = previous[0] if previous is not None and previous[1:] == (group, same_action) else None
            previous = (sampled, group, same_action)
            value = progress.get("netBytesPerSecond")
            if (progress.get("measured") is not True or not finite(value) or value < 0 or not group
                    or interval_start is None or not confirmed <= interval_start < sampled
                    or latest.get("status") != "CONFIRMED" or latest.get("executionId") != action["executionId"]
                    or latest.get("actionGeneration") != action.get("actionGeneration")
                    or control.get("applied") != action["target"]):
                continue
            output.append({"executionId": action["executionId"], "actionGeneration": action["actionGeneration"],
                "clockDomain": "CC", "measured": True, "taskGroupId": group, "applied": control["applied"],
                "intervalStartElapsedNanos": interval_start, "observedElapsedNanos": sampled,
                "netBytesPerSecond": value})
    return output


def _admission_ledger(raw, execution, actions):
    unavailable = {"admissionLedgerComplete": False, "admissionSamples": [], "starts": [],
                   "activeTasksAborted": None, "naturalDrainObserved": None,
                   "admissionLedgerQuality": "TASK_LEDGER_UNAVAILABLE"}
    frames = [r.get("body", {}).get("coordinatedTaskEvents") for r in raw]
    frames = [f for f in frames if isinstance(f, dict)]
    if not frames or not execution:
        return unavailable
    merged, identities = {}, set()
    frontier, finalized, stop_mark = 0, False, None
    try:
        for frame in frames:
            if type(frame.get("schemaVersion")) is not int or frame["schemaVersion"] != 1 or frame.get("executionId") != execution \
                    or frame.get("clockId") != execution + ":coordinated":
                raise ValueError("identity")
            origin = frame["monotonicOriginNanos"]
            if type(origin) is not int:
                raise ValueError("clock origin")
            identities.add((frame["clockId"], origin))
            first, next_sequence, dropped = (frame[k] for k in ("firstRetainedSequence", "nextSequence", "droppedEvents"))
            if any(type(n) is not int or n < 0 for n in (first, next_sequence, dropped)) \
                    or first != dropped or frame.get("truncated") != (dropped > 0) \
                    or next_sequence < frontier or type(frame.get("finalized")) is not bool \
                    or type(frame.get("truncated")) is not bool \
                    or finalized and (not frame["finalized"] or next_sequence != frontier):
                raise ValueError("frontier")
            mark = frame.get("stopMark")
            if mark is not None:
                if not isinstance(mark, dict) or set(mark) != {"elapsedNanos", "beforeSequence", "cause"} \
                        or any(type(mark[k]) is not int or mark[k] < 0 for k in ("elapsedNanos", "beforeSequence")) \
                        or mark["cause"] not in ("USER_REQUEST", "INTERNAL") \
                        or mark["beforeSequence"] > next_sequence \
                        or stop_mark is None and (mark["beforeSequence"] < frontier or finalized):
                    raise ValueError("stop boundary")
                if stop_mark is not None and mark != stop_mark:
                    raise ValueError("replaced stop boundary")
                stop_mark = dict(mark)
            elif stop_mark is not None:
                raise ValueError("lost stop boundary")
            events = frame["events"]
            if len(events) > 64 or first + len(events) != next_sequence:
                raise ValueError("tail")
            for index, event in enumerate(events):
                sequence = event["sequence"]
                if type(sequence) is not int or sequence != first + index:
                    raise ValueError("sequence")
                if sequence in merged and merged[sequence] != event:
                    raise ValueError("contradictory overlap")
                merged[sequence] = event
            frontier, finalized = next_sequence, frame["finalized"]
            if len(merged) > 100000:
                raise ValueError("collector bound")
        if len(identities) != 1 or len(merged) != frontier or not finalized \
                or any(sequence != index for index, sequence in enumerate(sorted(merged))):
            raise ValueError("incomplete scope")
        active, samples, starts = set(), [], []
        aborted, natural, last_time = False, False, -1
        raw_aborted, control_aborts = False, 0
        post_stop_counts = {kind: 0 for kind in ("ABORTING", "ABORTED", "DEAD", "COMPLETED")}
        trusted_stop = stop_mark is not None and stop_mark["cause"] == "USER_REQUEST"
        increases = [a for a in actions if a.get("executionId") == execution and a.get("status") == "CONFIRMED"
            and a.get("coordinate") == "CONCURRENCY" and (a.get("target") or {}).get("concurrency", 0) > (a.get("before") or {}).get("concurrency", math.inf)]
        for event in (merged[k] for k in sorted(merged)):
            time = event["elapsedNanos"]
            before, after = event["activeBefore"], event["activeAfter"]
            cap, manager, confirmed = (event[k] for k in ("effectiveAdmissionC", "actualManagerC", "confirmedAdmissionC"))
            task, kind = str(event["taskId"]), event["kind"]
            if type(event["taskId"]) is not int or event["taskId"] < 0 \
                    or not isinstance(event.get("topic"), str) or not event["topic"] \
                    or type(event.get("partition")) is not int or event["partition"] < 0:
                raise ValueError("task identity")
            if any(type(n) is not int or n < 0 for n in (time, before, after, cap, manager, confirmed)) \
                    or min(cap, manager, confirmed) < 1 or cap != min(manager, confirmed) \
                    or time < last_time or before != len(active):
                raise ValueError("contradictory transition")
            last_time = time
            after_stop = stop_mark is not None and event["sequence"] >= stop_mark["beforeSequence"]
            if stop_mark is not None and (after_stop and time < stop_mark["elapsedNanos"]
                    or not after_stop and time > stop_mark["elapsedNanos"]):
                raise ValueError("stop clock contradicts sequence")
            if after_stop and kind == "ADMITTED":
                raise ValueError("admission after stop")
            if after_stop and kind in post_stop_counts:
                post_stop_counts[kind] += 1
            if kind in ("ABORTING", "ABORTED", "DEAD"):
                raw_aborted = True
                if not (after_stop and trusted_stop):
                    control_aborts += 1
                    aborted = True
            samples.append({"observedElapsedNanos": time, "clockDomain": "CC", "activeMovements": before,
                            "appliedConcurrency": cap, "activeTaskIds": sorted(active)})
            if kind == "ADMITTED":
                if task in active or after != before + 1:
                    raise ValueError("duplicate admission")
                starts.append({"taskId": task, "observedElapsedNanos": time, "clockDomain": "CC",
                    "activeBefore": before, "appliedConcurrency": cap,
                    "afterConfirmedIncrease": any(a["confirmedElapsedNanos"] <= time
                        and before >= a["before"]["concurrency"] and cap >= a["target"]["concurrency"] for a in increases)})
                active.add(task)
            elif kind in ("COMPLETED", "ABORTED", "DEAD"):
                if task not in active or after != before - 1:
                    raise ValueError("terminal transition without admission")
                active.remove(task)
                natural |= kind == "COMPLETED" and not after_stop and before > cap and after <= cap
            elif kind == "ABORTING":
                if task not in active or after != before:
                    raise ValueError("abort without active task")
            else:
                raise ValueError("unknown transition")
            samples.append({"observedElapsedNanos": time, "clockDomain": "CC", "activeMovements": after,
                            "appliedConcurrency": cap, "activeTaskIds": sorted(active)})
        if active:
            raise ValueError("finalized scope retains active tasks")
        return {"admissionLedgerComplete": True, "admissionSamples": samples, "starts": starts,
                "activeTasksAborted": aborted, "naturalDrainObserved": natural and not aborted,
                "rawActiveTasksAborted": raw_aborted, "abortDuringControlEvents": control_aborts,
                "postStopEventCounts": post_stop_counts, "admissionStopMark": stop_mark,
                "admissionTaskEvents": [merged[k] for k in sorted(merged)],
                "admissionLedgerQuality": "COMPLETE_CC_ADMISSION_NOT_KAFKA_ACK",
                "admissionClockId": frames[-1]["clockId"], "admissionMonotonicOriginNanos": frames[-1]["monotonicOriginNanos"]}
    except (KeyError, TypeError, ValueError):
        return {**unavailable, "admissionLedgerQuality": "TASK_LEDGER_INCOMPLETE_OR_CONTRADICTORY"}


def _collect_legacy(directory):
    results, raw_sources, owners = [], [], []
    for method in ("FIXED", "LEGACY_AIMD"):
        names = ("input.json", "accepted.json", "experiment.json", "events.log", "legacy-result.json",
                 "legacy-check-exit-code.txt", "control-samples.jsonl", "cleanup.json")
        files = {name: _owned_file(directory, method + "/" + name) for name in names}
        accepted, experiment, report, config, cleanup = (read(files[name]) for name in
            ("accepted.json", "experiment.json", "legacy-result.json", "input.json", "cleanup.json"))
        experiment_id = accepted.get("id")
        task_messages = [event.get("message", "") for event in rows(files["events.log"])]
        task_messages = [message for message in task_messages if message.startswith("RECOVERY_TASK ")]
        if len(task_messages) != 1 or not re.fullmatch(r"RECOVERY_TASK [A-Za-z0-9_-]+", task_messages[0]):
            raise ValueError("exactly one task ID from each legacy run's own events.log required")
        execution_id = task_messages[0].split(" ")[1]
        spec = experiment.get("spec") or {}
        adaptive = method == "LEGACY_AIMD"
        if (not isinstance(experiment_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", experiment_id)
                or experiment.get("id") != experiment_id or report.get("experimentId") != experiment_id
                or experiment.get("schemaVersion") != 1 or report.get("schemaVersion") != 1
                or spec.get("schemaVersion") != 1 or config.get("schemaVersion") != 1
                or (spec.get("recovery") or {}).get("adaptiveThrottleEnabled") is not adaptive
                or (config.get("recovery") or {}).get("adaptiveThrottleEnabled") is not adaptive
                or (spec.get("recovery") or {}).get("control") is not None
                or report.get("case") != "legacy-" + method):
            raise ValueError("legacy method must match its own accepted experiment, schema1 settings and result report")
        controls = rows(files["control-samples.jsonl"])
        if not controls:
            raise ValueError("legacy control observation coverage required")
        owners.append(any((row.get("body", {}).get("coordinatedControl") or {}).get("executionId") == execution_id
                          for row in controls))
        code = int(files["legacy-check-exit-code.txt"].read_text(encoding="utf-8"))
        results.append({"method": method, "schemaVersion": 1, "experimentId": experiment_id,
            "executionId": execution_id, "identityVerified": True, "cleanup": cleanup,
            "passed": code == 0 and experiment.get("state") == report.get("finalState") == "COMPLETED"})
        raw_sources.extend({"path": method + "/" + name, "sha256": sha256_file(file)} for name, file in files.items())
    execution_ids = {row["method"]: row["executionId"] for row in results}
    experiment_ids = {row["method"]: row["experimentId"] for row in results}
    if len(set(execution_ids.values())) != 2 or len(set(experiment_ids.values())) != 2:
        raise ValueError("legacy methods require distinct executions and experiments")
    cleanups = [row["cleanup"] for row in results]
    return {"schemaVersion": 2, "case": "legacy", "environment": "REAL_KAFKA", "legacyResults": results,
        "executionIds": execution_ids, "experimentIds": experiment_ids, "v2OwnerAcquired": any(owners),
        "cleanup": {"attempts": [attempt for cleanup in cleanups for attempt in cleanup.get("attempts", [])],
                    "foreignChangesPreserved": all(cleanup.get("foreignChangesPreserved") is True for cleanup in cleanups)},
        "rawSources": raw_sources}


def collect(case, directory):
    if case not in CASES:
        raise ValueError("unsupported acceptance case")
    directory = Path(directory)
    if case == "legacy":
        return _collect_legacy(directory)
    context = read(directory / "execution-context.json", {})
    raw = rows(directory / "control-samples.jsonl")
    identity = _execution_identity(directory) if context.get('environment') == 'REAL_KAFKA' else None
    expected = identity['executionId'] if identity else None
    if expected:
        raw = [r for r in raw if (r.get("body", {}).get("coordinatedControl") or {}).get("executionId") == expected]
    elif context.get("environment") == "REAL_KAFKA":
        # A previous execution's terminal diagnostic snapshot may remain in CC.
        # Without the current Runner task identity it cannot certify this run.
        raw = []
    points = [row.get("body", {}).get("coordinatedControl") for row in raw]
    points = [point for point in points if isinstance(point, dict)]
    identities = {p.get("executionId") for p in points if p.get("executionId")}
    execution = expected or (next(iter(identities)) if len(identities) == 1 else None)
    independent_rows = rows(directory / _observer.RAW_FILE)
    extra_points = _observer.control_rows(independent_rows, execution, context.get('observerClockId'))
    # Keep every distinct state of a generation, but use confirmed facts only
    # for effect attribution. A later failed/partial state remains visible.
    action_map = {}
    # Fast HTTP snapshots enrich action history only. They are not interleaved
    # into the old CC progress/ledger stream, whose arrival order differs.
    for point in points + [r['body']['coordinatedControl'] for r in extra_points]:
        action = point.get("lastAction")
        if action:
            if identity and action.get('executionId') != expected:
                raise ValueError('current control action belongs to a different execution')
            key = (action.get("executionId"), action.get("actionGeneration"), action.get("status"))
            action_map[key] = action
    actions = list(action_map.values())
    readbacks = []
    for observed in rows(directory / "readback-samples.jsonl"):
        action = next((a for a in actions if a.get("executionId") == observed.get("executionId")
            and a.get("actionGeneration") == observed.get("actionGeneration") and a.get("status") == "CONFIRMED"), None)
        if not action or not action.get("target"):
            continue
        brokers = observed.get("brokers") or {}
        if observed.get("rawConfigs"):
            for broker, text in observed["rawConfigs"].items():
                leader = re.search(r"\bleader\.replication\.throttled\.rate=(\d+)", text)
                follower = re.search(r"\bfollower\.replication\.throttled\.rate=(\d+)", text)
                brokers[broker] = {"leaderRate": int(leader[1]) if leader else None,
                                  "followerRate": int(follower[1]) if follower else None}
        expected_brokers = set((action.get("brokerStatuses") or {}).keys())
        target = action["target"]
        actual_c = observed.get('concurrency')
        if observed.get('rawConfigs'):
            manager = observed.get('managerReadback') or {}
            actual_c = manager.get('currentManagerC') if type(manager.get('schemaVersion')) is int and manager['schemaVersion'] == 1 \
                and manager.get('executionId') == action['executionId'] \
                and type(manager.get('currentManagerC')) is int and manager['currentManagerC'] > 0 \
                and type(manager.get('currentConfirmedAdmissionC')) is int \
                and manager.get('currentConfirmedAdmissionC') == manager['currentManagerC'] else None
        verified = bool(expected_brokers) and expected_brokers == set(brokers) and all(
            values.get("leaderRate") == target["rateBytesPerSecond"] and values.get("followerRate") == target["rateBytesPerSecond"]
            for values in brokers.values()) and actual_c == target["concurrency"]
        if observed.get("rawConfigs"):
            verified = verified and observed.get("controlReadbackConsistent") is True
        readbacks.append({"executionId": action["executionId"], "actionGeneration": action["actionGeneration"],
            "verified": verified, "rateBytesPerSecond": target["rateBytesPerSecond"],
            "concurrency": actual_c, "brokerIds": sorted(int(b) for b in brokers),
            "rawSource": "readback-samples.jsonl", "observerElapsedNanos": observed.get("observerElapsedNanos")})
    cleanup = read(directory / "cleanup.json", {"attempts": [], "foreignChangesPreserved": False})
    environment = "REAL_KAFKA" if context.get("environment") == "REAL_KAFKA" and context.get("composeProject") else "UNAVAILABLE"
    manifest = {"schemaVersion": 2, "case": case, "environment": environment, "executionId": execution,
        "clockDomains": {"observerElapsedNanos": "COLLECTOR", "progress.sampledElapsedNanos": "CC"},
        "actions": actions, "readbacks": readbacks, "effects": _effects(points, actions),
        "concurrencyProgress": _concurrency_progress(points, actions),
        "admissionSamples": [], "starts": [], "admissionLedgerComplete": False,
        "cleanup": cleanup, "qualityFlags": ["TASK_LEDGER_UNAVAILABLE"], "rawSources": [], "executionContext": context}
    if (directory / _observer.RAW_FILE).exists():
        independent = _observer.observations(independent_rows, actions, execution, context.get('observerClockId'))
        receipt = read(directory / 'observer-summary.json', {})
        manifest['readbacks'].extend(independent['readbacks'])
        manifest['effects'].extend(independent['effects'])
        manifest['independentObserver'] = _observer.observer_status(independent_rows, independent, receipt, context.get('observerClockId'))
        manifest['clockDomains']['independentKafkaSamples'] = 'COLLECTOR'
    if identity:
        manifest['experimentId'] = identity['experimentId']
        manifest['executionIdentity'] = identity
    manifest['controllerCleanup'] = _controller_cleanup(directory, execution)
    ledger = _admission_ledger(raw, execution, actions)
    manifest.update(ledger)
    manifest["qualityFlags"] = [] if ledger["admissionLedgerComplete"] else [ledger["admissionLedgerQuality"]]
    if context.get("environment") == "REAL_KAFKA" and not expected:
        manifest["qualityFlags"].append("CURRENT_EXECUTION_ID_UNAVAILABLE")
    # Original task-start logs and sparse state polls are retained, but do not
    # become a complete admission ledger with invented activeBefore values.
    if len(identities) > 1:
        manifest["qualityFlags"].append("MULTIPLE_EXECUTIONS_REQUIRES_SEPARATE_EVIDENCE")
    config = read(directory / "input.json", {})
    control = config.get("recovery", {}).get("control", {})
    source_samples = rows(directory / "source-samples.jsonl")
    if case == "stale" and config:
        _stale_facts(directory, raw, source_samples, config, manifest)
    if case == "source-lost" and config:
        _lost_source_facts(directory, raw, source_samples, config, manifest)
    if case == "source-restart":
        _source_restart_facts(directory, source_samples, config, manifest)
    for raw_point in raw:
        point = raw_point.get("body", {}).get("coordinatedControl") or {}
        applied = point.get("applied") or {}
        if point.get("phase") == "CONSTRAINT_CONFLICT":
            nearby = [s for s in source_samples if abs(s.get("observerElapsedNanos", -10**30)
                - raw_point.get("observerElapsedNanos", 10**30)) <= 2_000_000_000]
            violated = None
            if nearby:
                aggregate = nearby[-1].get("body", {}).get("slo", {})
                if aggregate.get("completed", 0) > 0:
                    error_bad = aggregate.get("errors", 0) / aggregate["completed"] > config.get("slo", {}).get("maxErrorRate", 1)
                    p99 = aggregate.get("p99Ms")
                    violated = error_bad or finite(p99) and p99 > config.get("slo", {}).get("produceP99Ms", math.inf)
            manifest["conflictSample"] = {"phase": point["phase"],
                "minRate": control.get("throttle", {}).get("minBytesPerSecond"),
                "minConcurrency": control.get("concurrency", {}).get("min"),
                "appliedRate": applied.get("rateBytesPerSecond"), "appliedConcurrency": applied.get("concurrency"),
                "activeMovements": point.get("activeMovements"), "sloViolated": violated,
                "sourcePairMaxSkewNanos": 2_000_000_000}
    manifest["zeroThrottleApplied"] = any((p.get("applied") or {}).get("rateBytesPerSecond") == 0 for p in points)
    browser = read(directory / "browser.json")
    if browser:
        manifest.update({key: browser.get(key) for key in ("browserFlowPassed", "uiControlHash", "cliControlHash",
            "sameExperimentId", "unknownShownAsZero")})
    lifecycle = directory/'lifecycle-proof.json'
    if lifecycle.exists():
        manifest['deterministicLifecycleProof'] = verify_lifecycle_proof(lifecycle, ROOT, directory)
    if case == 'stop-restart':
        original = read(directory/'experiment.json', {})
        stopped = read(directory/'stop.json', {})
        followup = read(directory/'restart/experiment.json', {})
        accepted = read(directory/'restart/accepted.json', {})
        cleanup_end = directory/'cleanup-observer-end.txt'
        request_start = directory/'restart/request-observer-before.txt'
        next_context = read(directory/'restart/execution-context.json', {})
        same_clock = bool(context.get('observerClockId')) and context.get('observerClockId') == next_context.get('observerClockId') \
            and type(context.get('observerMonotonicOriginNanos')) is int \
            and context.get('observerMonotonicOriginNanos') == next_context.get('observerMonotonicOriginNanos')
        requested_after_cleanup = same_clock and cleanup_end.exists() and request_start.exists() \
            and 0 <= int(cleanup_end.read_text()) < int(request_start.read_text())
        try:
            next_identity = _execution_identity(directory/'restart')
        except (OSError, ValueError, TypeError, KeyError):
            next_identity = None
        manifest['physicalStopObserved'] = bool(original.get('id')) and original.get('state') == 'CANCELLED' and stopped.get('id') == original.get('id')
        manifest['nextExecutionStartedAfterCleanup'] = bool(requested_after_cleanup
            and len(cleanup.get('attempts', [])) >= 2 and all(a.get('verified') is True for a in cleanup['attempts'][-2:])
            and cleanup.get('foreignChangesPreserved') is True and followup.get('id')
            and followup['id'] != original.get('id') and accepted.get('id') == followup['id']
            and followup.get('recoveryStartedAt') is not None and next_identity
            and next_identity['executionId'] != execution)
        manifest['nextExecutionCleanupVerified'] = bool(next_identity
            and _controller_cleanup(directory/'restart', next_identity['executionId'])['verified'])
    for path in sorted(directory.iterdir()):
        if path.is_file() and path.name not in ("evidence.json", "check.json"):
            digest = hashlib.sha256()
            with path.open('rb') as stream:
                for block in iter(lambda: stream.read(1024 * 1024), b''):
                    digest.update(block)
            manifest["rawSources"].append({"path": path.name, "sha256": digest.hexdigest()})
    calibration = directory/'network-calibration'
    if calibration.exists():
        if calibration.is_symlink():
            raise ValueError('calibration directory must not be a symlink')
        files = [path for path in calibration.rglob('*') if path.is_file()]
        if len(files) > 128:
            raise ValueError('too many calibration raw files')
        for path in sorted(files):
            relative = path.relative_to(directory).as_posix()
            owned = _owned_file(directory, relative)
            if owned.stat().st_size > 32*1024*1024:
                raise ValueError('calibration raw file exceeds the bound')
            manifest['rawSources'].append({'path': relative, 'sha256': sha256_file(owned)})
    if 'deterministicLifecycleProof' in manifest:
        for report in manifest['deterministicLifecycleProof']['reports']:
            manifest['rawSources'].append({'path': report['path'], 'sha256': report['sha256']})
    for subdirectory, files in (
            ('restart', ('experiment.json','accepted.json','events.log','request-observer-before.txt',
                         'request-observer-after.txt','execution-context.json','cleanup.json',
                         'cleanup-resets-observer-end.txt','cleanup-observer-end.txt','control-after-cleanup-sample.json')),
            ('cli', ('normalized-control.json','experiment.json','accepted.json','execution-context.json','cleanup.json'))):
        for name in files:
            relative = subdirectory + '/' + name
            if (directory/relative).exists():
                manifest['rawSources'].append({'path': relative, 'sha256': sha256_file(_owned_file(directory, relative))})
    return manifest


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("plan", "render", "collect", "verify-lifecycle", "copy-lifecycle", "verify-partial", "copy-partial"))
    parser.add_argument("--case", choices=(*CASES, "all"), required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--profile", type=Path, default=ROOT / "infrastructure/scenarios/coordinated-v2/acceptance.yaml")
    parser.add_argument("--legacy-mode", choices=("FIXED", "LEGACY_AIMD"), default="FIXED")
    parser.add_argument("--rate-revision", choices=("r2", "r3"), default="r2")
    parser.add_argument("--concurrency-revision", choices=("original", "r1", "r2"), default="original")
    parser.add_argument("--source-revision", choices=("original", "r1"), default="original")
    parser.add_argument("--conflict-revision", choices=("original", "r1"), default="original")
    parser.add_argument('--proof', type=Path)
    args = parser.parse_args(argv)
    try:
        if args.command in ('verify-partial', 'copy-partial'):
            if args.proof is None or args.case != 'partial-apply':
                raise ValueError('partial-apply component proof required')
            if args.command == 'copy-partial':
                if ROOT/'results' not in args.output.resolve().parents:
                    raise ValueError('case artifact directory must stay under workspace/results')
                result = copy_partial_evidence(args.proof, args.output)
            else:
                result = verify_partial_evidence(args.proof)
        elif args.command in ('verify-lifecycle', 'copy-lifecycle'):
            if args.proof is None or args.case != 'stop-restart':
                raise ValueError('stop-restart component proof required')
            if args.command == 'copy-lifecycle':
                if ROOT/'results' not in args.output.resolve().parents:
                    raise ValueError('case artifact directory must stay under workspace/results')
                result = copy_lifecycle_proof(args.proof, args.output)
            else:
                result = verify_lifecycle_proof(args.proof)
        elif args.command == "collect":
            result = collect(args.case, args.output)
        else:
            result = plan(args.case, args.output)
            import yaml
            profile = yaml.safe_load(args.profile.read_text(encoding="utf-8"))
            validate_profile(profile)
            if args.command == "plan":
                result['rateRevision'] = args.rate_revision
                result['concurrencyRevision'] = args.concurrency_revision
                result['sourceRevision'] = args.source_revision
                result['conflictRevision'] = args.conflict_revision
            if args.command == "render":
                if args.case == "all":
                    raise ValueError("render requires one case")
                if args.case == "legacy":
                    name = "smoke-fixed.yaml" if args.legacy_mode == "FIXED" else "smoke-adaptive-step.yaml"
                    profile = yaml.safe_load((ROOT / "infrastructure/scenarios" / name).read_text(encoding="utf-8"))
                profile["name"] = "coordinated-acceptance-" + args.case
                if args.case == "rate-up-down":
                    profile["recovery"]["control"]["mode"] = "COORDINATED_RATE_ONLY"
                    concurrency = profile["recovery"]["control"]["concurrency"]
                    concurrency["min"] = concurrency["max"] = concurrency["initial"]
                    throttle = profile['recovery']['control']['throttle']
                    beta, minimum = throttle['decreaseFactor'], throttle['minBytesPerSecond']
                    if not finite(beta) or not 0 < beta < 1:
                        raise ValueError('technical rate steps require a decrease factor between zero and one')
                    maximum = min(throttle['maxBytesPerSecond'], math.floor(minimum/beta),
                                  minimum+throttle['maxDecreaseStepBytesPerSecond'])
                    if throttle['initialBytesPerSecond'] != minimum or maximum <= minimum:
                        raise ValueError('technical rate steps require initial=min and an observable positive increase range')
                    throttle['maxBytesPerSecond'] = maximum
                    profile['name'] = 'coordinated-acceptance-rate-steps-' + args.rate_revision
                    if args.rate_revision == 'r3':
                        profile['load']['schedule'] = [
                            {'duration': '60s', 'requestsPerSecond': 100},
                            {'duration': '60s', 'requestsPerSecond': 1000},
                            {'duration': '60s', 'requestsPerSecond': 100}]
                        profile['resources'] = {'profile': 'normal', 'schedule': [
                            {'at': '70s', 'profile': 'v2-network-only'}, {'at': '120s', 'profile': 'normal'}]}
                if args.case in ('concurrency-up-down', 'draining') and args.concurrency_revision != 'original':
                    # Isolate C: both Rmax (probe admission) and Rmin (protective C down)
                    # hold without waiting for unrelated R transitions.
                    throttle = profile['recovery']['control']['throttle']
                    fixed_rate = 2*1024**2 if args.concurrency_revision == 'r2' else throttle['maxBytesPerSecond']
                    for key in ('initialBytesPerSecond', 'minBytesPerSecond', 'maxBytesPerSecond', 'fallbackBytesPerSecond'):
                        throttle[key] = fixed_rate
                    profile['name'] += '-steps-' + args.concurrency_revision
                    profile['load']['schedule'] = [
                        {'duration': '60s', 'requestsPerSecond': 100},
                        {'duration': '60s', 'requestsPerSecond': 1000},
                        {'duration': '60s', 'requestsPerSecond': 100}]
                    if args.concurrency_revision == 'r2':
                        concurrency = profile['recovery']['control']['concurrency']
                        concurrency['min'] = concurrency['initial']
                        profile['load']['mode'] = 'CONSTANT'
                        profile['load']['schedule'] = [{'duration': '180s', 'requestsPerSecond': 20}]
                if args.case in ('stale', 'source-lost') and args.source_revision == 'r1':
                    profile['name'] += '-source-r1'
                    profile['load']['mode'] = 'CONSTANT'
                    profile['load']['schedule'] = [{'duration': '180s', 'requestsPerSecond': 20}]
                if args.case == "conflict":
                    profile["slo"]["produceP99Ms"] = 1
                    if args.conflict_revision == 'r1':
                        profile['name'] += '-minimum-r1'
                        profile['load']['mode'] = 'CONSTANT'
                        profile['load']['schedule'] = [{'duration': '180s', 'requestsPerSecond': 20}]
                result = profile
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0
    except (OSError, ValueError, TypeError, KeyError) as error:
        print(json.dumps({"error": str(error)}))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
