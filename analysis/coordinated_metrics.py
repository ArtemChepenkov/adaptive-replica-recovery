"""Opt-in V2 analysis: Runner trace windows, source request cohorts, and CC action clocks.

These clock domains are never subtracted from one another. Trace-window p99 values
may include completions outside H; exact completion/cohort counts use source markers
and raw request records. Observed integrals with missing coverage are lower bounds,
not a claim of SLO compliance throughout the planned measurement horizon.
"""
import argparse
import bisect
from collections import Counter, defaultdict
import csv
import heapq
import json
import math
from pathlib import Path
import re

NANOS = 1_000_000_000
MAX_SOURCE_SEQUENCE = 100_000_000


def duration_seconds(value):
    match = re.fullmatch(r"PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+(?:\.\d+)?)S)?", value or "")
    if match is None or not any(match.groups()):
        raise ValueError("a normalized ISO duration is required")
    hours, minutes, seconds = (float(part or 0) for part in match.groups())
    return hours * 3600 + minutes * 60 + seconds


def finite(value, name, *, nullable=False, nonnegative=True):
    if value is None and nullable:
        return None
    if type(value) not in (int, float) or not math.isfinite(value) or nonnegative and value < 0:
        raise ValueError(f"{name} must be finite" + (" and nonnegative" if nonnegative else ""))
    return value


def integer(value, name, nullable=False):
    if value is None and nullable:
        return None
    if isinstance(value, str) and value.isdigit():
        value = int(value)
    if type(value) is not int or value < 0 or value > (1 << 63) - 1:
        raise ValueError(f"{name} must be a nonnegative integer")
    return value


def integrate_slo(rows, start_s, end_s, slo_ms, max_error_rate, max_sample_age_s):
    """Left-held completion-window trace, with explicit age and separate latency coverage.

    A high known error rate establishes a violation without p99. An empty window
    cannot establish healthy latency. `violation_seconds` is the known lower bound;
    `missing_seconds` is time with no determinate SLO classification.
    """
    for value, name in [(start_s, "start_s"), (end_s, "end_s")]:
        finite(value, name, nonnegative=False)
    finite(slo_ms, "slo_ms")
    finite(max_error_rate, "max_error_rate")
    finite(max_sample_age_s, "max_sample_age_s")
    if end_s <= start_s or max_sample_age_s <= 0 or max_error_rate > 1:
        raise ValueError("ordered horizon, positive max age and error rate in [0,1] required")
    unique = {}
    previous = -math.inf
    for row in rows:
        elapsed = finite(row["elapsed_s"], "elapsed_s", nonnegative=False)
        if elapsed < previous:
            raise ValueError("trace samples must have increasing elapsed time")
        if elapsed in unique and unique[elapsed] != row:
            raise ValueError("conflicting duplicate trace elapsed time")
        unique[elapsed], previous = dict(row), elapsed
    rows = list(unique.values())
    observed = sample_coverage = latency_coverage = error_coverage = violation = healthy = area = 0.0
    maximum_exceedance = None
    for i, row in enumerate(rows):
        elapsed = row["elapsed_s"]
        interval_end = min(end_s, elapsed + max_sample_age_s,
                           rows[i + 1]["elapsed_s"] if i + 1 < len(rows) else end_s)
        if "valid_until_s" in row:
            interval_end = min(interval_end, finite(row["valid_until_s"], "valid_until_s", nonnegative=False))
        interval = max(0, interval_end - max(start_s, elapsed))
        p99 = finite(row.get("p99_ms"), "p99_ms", nullable=True)
        errors = finite(row.get("error_rate"), "error_rate", nullable=True)
        if errors is not None and errors > 1:
            raise ValueError("error_rate must be in [0,1]")
        count = integer(row.get("completed_count"), "completed_count", nullable=True)
        if count == 0:
            p99, errors = None, None
        if interval == 0:
            continue
        sample_coverage += interval
        if p99 is not None:
            latency_coverage += interval
            exceedance = max(0, p99 - slo_ms)
            area += exceedance * interval
            maximum_exceedance = exceedance if maximum_exceedance is None else max(maximum_exceedance, exceedance)
        if errors is not None:
            error_coverage += interval
        breached = p99 is not None and p99 > slo_ms or errors is not None and errors > max_error_rate
        if breached:
            observed += interval
            violation += interval
        elif p99 is not None and errors is not None:
            observed += interval
            healthy += interval
    horizon = end_s - start_s
    return {"violation_seconds": violation, "latency_area_ms_s": area if latency_coverage else None,
            "observed_seconds": observed, "missing_seconds": max(0, horizon - observed),
            "sample_coverage_seconds": sample_coverage, "missing_sample_seconds": max(0, horizon - sample_coverage),
            "latency_coverage_seconds": latency_coverage, "missing_latency_seconds": max(0, horizon - latency_coverage),
            "error_coverage_seconds": error_coverage, "missing_error_seconds": max(0, horizon - error_coverage),
            "known_healthy_seconds": healthy, "max_latency_exceedance_ms": maximum_exceedance,
            "complete": observed >= horizon, "latency_area_complete": latency_coverage >= horizon,
            "aggregation": "MAX_AGE_BOUNDED_LEFT_HOLD_COMPLETION_WINDOWS_NOT_REQUEST_PERCENTILES"}


def normalized_request(row):
    result = dict(row)
    for field in ("schemaVersion", "sequence", "plannedElapsedNanos", "completedElapsedNanos", "latencyMicros", "bytes"):
        result[field] = integer(row[field], field)
    result["submittedElapsedNanos"] = integer(row.get("submittedElapsedNanos") or None, "submittedElapsedNanos", nullable=True)
    # Zero is a real source timestamp, not an absent submission.
    if row.get("submittedElapsedNanos") in (0, "0"):
        result["submittedElapsedNanos"] = 0
    if result["schemaVersion"] != 2 or any(not isinstance(row.get(field), str) or not row[field].strip()
            for field in ("loadSessionId", "sourceInstanceId")):
        raise ValueError("raw requests require schema2 and source/session identity")
    if result["outcome"] not in {"SUCCESS", "ERROR", "UNKNOWN"}:
        raise ValueError("invalid request outcome")
    success = row.get("success")
    if success in ("true", "false"):
        success = success == "true"
    if type(success) is not bool or success != (result["outcome"] == "SUCCESS"):
        raise ValueError("request success flag conflicts with outcome")
    result["success"] = success
    result["errorClass"] = row.get("errorClass") or None
    if result["errorClass"] is not None and not isinstance(result["errorClass"], str):
        raise ValueError("request errorClass must be a string or null")
    planned, submitted, completed = (result[field] for field in ("plannedElapsedNanos", "submittedElapsedNanos", "completedElapsedNanos"))
    if completed < planned or submitted is not None and not planned <= submitted <= completed \
            or result["outcome"] != "UNKNOWN" and submitted is None:
        raise ValueError("request elapsed times or successful submission are inconsistent")
    if result["latencyMicros"] != (completed - planned) // 1000:
        raise ValueError("raw latency conflicts with source elapsed request timestamps")
    return result


def integrate_risk(rows, fault_s, end_s, max_sample_age_s):
    """Risk starts at the confirmed fault; pre-fault safe state cannot cover the injected fault."""
    if end_s <= fault_s or max_sample_age_s <= 0:
        raise ValueError("ordered risk horizon and positive max age required")
    rows = [row for row in rows if row["elapsed_s"] >= fault_s]
    critical_integral = known_critical = known_risk = 0.0
    previous, safe_start, safe_through = -math.inf, None, None
    for i, row in enumerate(rows):
        elapsed = finite(row["elapsed_s"], "risk elapsed_s")
        if elapsed <= previous:
            raise ValueError("risk samples must strictly increase")
        previous = elapsed
        interval_end = min(end_s, elapsed + max_sample_age_s, row.get("valid_until_s", end_s),
                           rows[i + 1]["elapsed_s"] if i + 1 < len(rows) else end_s)
        interval = max(0, interval_end - elapsed)
        critical = integer(row.get("critical_partitions"), "critical_partitions", nullable=True)
        safe = row.get("safe_state")
        if safe is not None and type(safe) is not bool:
            raise ValueError("safe_state must be boolean or null")
        if critical is not None:
            critical_integral += critical * interval
            known_critical += interval
        if critical is not None and safe is not None:
            known_risk += interval
        if interval > 0 and safe is True:
            if safe_start is None or safe_through is None or elapsed > safe_through:
                safe_start = elapsed
            safe_through = interval_end
        else:
            safe_start = safe_through = None
    horizon = end_s - fault_s
    return {"critical_partition_seconds": critical_integral if known_critical else None,
            "observed_risk_seconds": known_risk, "missing_risk_seconds": max(0, horizon - known_risk),
            "complete": known_risk >= horizon,
            "time_to_final_observed_safe_suffix_seconds": safe_start - fault_s
                if safe_start is not None and safe_through is not None and safe_through >= end_s else None,
            "aggregation": "POST_FAULT_MAX_AGE_BOUNDED_RISK_TRACE"}


def request_outcomes(requests, h_start, h_end, planned_totals):
    """Exact source-nanosecond [H_START,H_END) completions and planned sequence cohort.

    Marker plannedBefore values delimit a contiguous sequence range. H_END freezes
    scheduling before reporting actuallySubmitted, so its submitted sequence prefix
    identifies scheduling gaps without materializing every absent sequence number.
    Numeric boundaries, if supplied, are source elapsed nanoseconds, never seconds/UTC.
    """
    totals = planned_totals or {}
    start_marker = h_start if isinstance(h_start, dict) else totals.get("hStartMarker")
    end_marker = h_end if isinstance(h_end, dict) else totals.get("hEndMarker")
    start = integer(start_marker["sourceElapsedNanos"] if start_marker else h_start, "h_start")
    end = integer(end_marker["sourceElapsedNanos"] if end_marker else h_end, "h_end")
    if end <= start:
        raise ValueError("source H boundaries must be strictly ordered")
    identity = None
    if start_marker and end_marker:
        if any(type(value.get("schemaVersion")) is not int or value["schemaVersion"] != 2 for value in (start_marker, end_marker)):
            raise ValueError("source marker schemaVersion 2 required")
        if any(not isinstance(value.get(field), str) or not value[field].strip()
               for value in (start_marker, end_marker) for field in ("loadSessionId", "sourceInstanceId")):
            raise ValueError("source marker identities must be nonblank")
        identity = (start_marker["loadSessionId"], start_marker["sourceInstanceId"])
        if identity != (end_marker["loadSessionId"], end_marker["sourceInstanceId"]):
            raise ValueError("source/session reset within H prevents one exact source cohort")
        if start_marker.get("kind") != "H_START" or end_marker.get("kind") != "H_END":
            raise ValueError("source markers must identify H_START and H_END")
        first = integer(start_marker["plannedBefore"], "start plannedBefore")
        last = integer(end_marker["plannedBefore"], "end plannedBefore")
        submitted_prefix = integer(end_marker["actuallySubmitted"], "actuallySubmitted")
        if integer(start_marker["actuallySubmitted"], "start actuallySubmitted") > submitted_prefix:
            raise ValueError("source submitted prefix must not regress")
    else:
        first = integer(totals["firstSequenceInclusive"], "firstSequenceInclusive")
        last = integer(totals["lastSequenceExclusive"], "lastSequenceExclusive")
        submitted_prefix = integer(totals.get("submittedPrefixCount"), "submittedPrefixCount", nullable=True)
    if last < first:
        raise ValueError("planned sequence boundaries must be ordered")
    planned = last - first
    if "plannedCount" in totals and integer(totals["plannedCount"], "plannedCount") != planned:
        raise ValueError("planned count conflicts with source sequence range")
    supplied_ranges = totals.get("unsubmittedSequenceRanges")
    range_starts = []
    if supplied_ranges is not None:
        previous_end = first
        for item in supplied_ranges:
            low, high = integer(item["startInclusive"], "range start"), integer(item["endExclusive"], "range end")
            if not first <= low < high <= last or low < previous_end:
                raise ValueError("unsubmitted sequence ranges must be ordered disjoint cohort subsets")
            previous_end = high
            range_starts.append(low)
    if submitted_prefix is not None and submitted_prefix > MAX_SOURCE_SEQUENCE:
        raise ValueError("REQUEST_ANALYSIS_LIMIT: source submitted prefix exceeds 100m")
    seen = bytearray((submitted_prefix + 7) // 8) if submitted_prefix is not None else bytearray()
    observed_submitted = completed = successful = failures = timeouts = cohort_success = cohort_failure = 0
    latency_top = []
    # Exact nearest-rank p99 needs at most the largest ~1% of the known upper bound.
    # This avoids retaining all request dictionaries or all latency values.
    latency_limit = (submitted_prefix if submitted_prefix is not None else MAX_SOURCE_SEQUENCE) // 100 + 1
    for original in requests:
        row = normalized_request(original)
        source = (row["loadSessionId"], row["sourceInstanceId"])
        identity = source if identity is None else identity
        if identity != source:
            raise ValueError("raw request source/session does not match H markers")
        key = row["sequence"]
        if key >= MAX_SOURCE_SEQUENCE:
            raise ValueError("REQUEST_ANALYSIS_LIMIT: source sequence exceeds 100m")
        byte, bit = divmod(key, 8)
        if byte >= len(seen):
            seen.extend(b"\0" * (byte + 1 - len(seen)))
        if seen[byte] & (1 << bit):
            raise ValueError("REQUEST_DUPLICATE_SEQUENCE: duplicate raw request sequence")
        seen[byte] |= 1 << bit
        in_cohort = first <= key < last
        if in_cohort != (start <= row["plannedElapsedNanos"] < end):
            raise ValueError("raw planned timestamp conflicts with marker sequence cohort")
        if submitted_prefix is not None and key >= submitted_prefix and row["submittedElapsedNanos"] is not None:
            raise ValueError("raw submission conflicts with H_END frozen submitted prefix")
        if submitted_prefix is not None and key < submitted_prefix and row["submittedElapsedNanos"] is None:
            raise ValueError("missing raw submission conflicts with H_END submitted prefix")
        range_index = bisect.bisect_right(range_starts, key) - 1
        if range_index >= 0 and key < supplied_ranges[range_index]["endExclusive"] and row["submittedElapsedNanos"] is not None:
            raise ValueError("raw submission conflicts with declared unsubmitted sequence range")
        observed_submitted += row["submittedElapsedNanos"] is not None
        if in_cohort:
            cohort_success += row["outcome"] == "SUCCESS"
            cohort_failure += row["outcome"] == "ERROR"
        if row["outcome"] != "UNKNOWN" and row["submittedElapsedNanos"] is not None and start <= row["completedElapsedNanos"] < end:
            completed += 1
            successful += row["success"]
            failures += not row["success"]
            timeouts += row["outcome"] == "ERROR" and "TimeoutException" in (row["errorClass"] or "")
            if row["success"]:
                if len(latency_top) < latency_limit:
                    heapq.heappush(latency_top, row["latencyMicros"])
                elif row["latencyMicros"] > latency_top[0]:
                    heapq.heapreplace(latency_top, row["latencyMicros"])
    unresolved = planned - cohort_success - cohort_failure
    unsent_start = max(first, submitted_prefix) if submitted_prefix is not None else None
    unsent = max(0, last - unsent_start) if unsent_start is not None else None
    ranges = [] if unsent == 0 else ([{"startInclusive": unsent_start, "endExclusive": last}] if unsent is not None else None)
    if supplied_ranges is not None:
        if ranges is not None and ranges != supplied_ranges:
            raise ValueError("unsubmitted sequence ranges conflict with frozen submitted prefix")
        ranges = supplied_ranges
        unsent = sum(item["endExclusive"] - item["startInclusive"] for item in ranges)
    drain_complete = totals.get("drainComplete") is True
    p99 = sorted(latency_top)[-(successful // 100 + 1)] / 1000 if successful else None
    missing_raw = max(0, submitted_prefix - observed_submitted) if submitted_prefix is not None else None
    flags = []
    if missing_raw:
        flags.append("RAW_SUBMITTED_RECORDS_MISSING")
    if missing_raw is None:
        flags.append("RAW_SUBMITTED_PREFIX_UNKNOWN")
    if not drain_complete:
        flags.append("DRAIN_NOT_CONFIRMED_COMPLETE")
    raw_complete = missing_raw == 0
    return {"available": True, "drainComplete": drain_complete, "boundaryUncertain": False, "qualityFlags": flags,
            "rawRecordsComplete": raw_complete, "missingSubmittedRawRecords": missing_raw,
            "sourceHorizonSeconds": (end - start) / NANOS,
            "clockDomain": f"source:{identity[0]}/{identity[1]}" if identity else "source:UNSPECIFIED",
            "hStartElapsedNanos": start, "hEndElapsedNanos": end,
            "completedInH": {"completed": completed, "successful": successful, "errors": failures, "timeouts": timeouts,
                "errorRate": failures / completed if completed and raw_complete else None,
                "successfulRps": successful / ((end - start) / NANOS) if raw_complete else None,
                "p99Ms": p99 if raw_complete else None,
                "p99Aggregation": "EXACT_RAW_NEAREST_RANK",
                "countBasis": "COMPLETE_SOURCE_SUBMITTED_PREFIX" if raw_complete else "OBSERVED_LOWER_BOUND_PARTIAL_ARCHIVE"},
            "plannedInH": {"planned": planned, "submitted": planned - unsent if unsent is not None else None,
                "successful": cohort_success, "errors": cohort_failure,
                "unresolvedAtSnapshot": unresolved, "unknownAfterDrain": unresolved if drain_complete else None,
                "unknownSubmittedAfterDrain": max(0, unresolved - unsent) if drain_complete and unsent is not None else None,
                "problemOutcomeRate": (cohort_failure + unresolved) / planned if planned and drain_complete else None,
                "notSubmitted": unsent, "unsubmittedSequenceRanges": ranges,
                "firstSequenceInclusive": first, "lastSequenceExclusive": last, "drainComplete": drain_complete}}


def reaction_delays(events):
    """Stage delays only within an explicitly identical clock domain.

    CONFIRMED and policy USEFUL are not physical effect evidence. A physical stage
    needs an independent measured-progress change or new-task-start observation.
    """
    stages, effects = defaultdict(dict), defaultdict(list)

    def add(execution, generation, stage, domain, elapsed, event=None):
        if execution is None or generation is None or elapsed is None:
            return
        key = (execution, integer(generation, "actionGeneration"))
        value = {"clockDomain": domain, "elapsedNanos": integer(elapsed, "stage elapsedNanos")}
        if stage in stages[key] and stages[key][stage] != value:
            raise ValueError("conflicting reaction stage for one action generation")
        if stage == "physical_effect" and not (event and event.get("measured") is True
                and event.get("evidenceKind") in {"MEASURED_PROGRESS_CHANGE", "NEW_TASK_START", "OBSERVED_ADMISSION_INCREASE"}):
            return
        if stage == "physical_effect":
            value["evidenceKind"] = event["evidenceKind"]
        stages[key][stage] = value

    for event in events:
        action = event.get("action")
        if action:
            execution, generation = action.get("executionId"), action.get("actionGeneration")
            for field, stage in [("decidedElapsedNanos", "decision"), ("applyStartedElapsedNanos", "apply_started"),
                                 ("confirmedElapsedNanos", "confirmed")]:
                add(execution, generation, stage, f"cc:{execution}", action.get(field))
            barrier = action.get("barrier")
            if barrier:
                add(execution, generation, "barrier", f"source:{barrier['loadSessionId']}/{barrier['sourceInstanceId']}",
                    barrier["plannedAfterElapsedNanos"])
        elif event.get("stage"):
            add(event.get("executionId"), event.get("actionGeneration"), event["stage"], event.get("clockDomain"),
                event.get("elapsedNanos"), event)
        elif event.get("eventType") == "EFFECT":
            effect = event["effect"]
            key = (event.get("executionId"), effect.get("actionGeneration"))
            effects[key].append(effect["outcome"])
            if effect["outcome"] == "BARRIER_CAPTURED":
                add(*key, "barrier_receipt", f"cc:{key[0]}", effect.get("observedElapsedNanos"))

    def delay(values, left, right):
        if left not in values or right not in values:
            return {"seconds": None, "clockDomain": None, "status": "UNKNOWN"}
        before, after = values[left], values[right]
        if not before["clockDomain"] or before["clockDomain"] != after["clockDomain"]:
            return {"seconds": None, "clockDomain": None, "status": "CLOCK_DOMAINS_DIFFER"}
        if after["elapsedNanos"] < before["elapsedNanos"]:
            raise ValueError("reaction stages regress within one clock domain")
        return {"seconds": (after["elapsedNanos"] - before["elapsedNanos"]) / NANOS,
                "clockDomain": before["clockDomain"], "status": "OBSERVED"}

    return [{"executionId": execution, "actionGeneration": generation,
             "decisionToApplyStart": delay(values, "decision", "apply_started"),
             "decisionToConfirmed": delay(values, "decision", "confirmed"),
             "confirmedToBarrier": delay(values, "confirmed", "barrier"),
             "confirmedToBarrierReceipt": delay(values, "confirmed", "barrier_receipt"),
             "decisionToPhysicalEffect": delay(values, "decision", "physical_effect"),
             "physicalEffect": {"status": "OBSERVED" if "physical_effect" in values else "UNKNOWN",
                                "clockDomain": values.get("physical_effect", {}).get("clockDomain"),
                                "evidenceKind": values.get("physical_effect", {}).get("evidenceKind"),
                                "attribution": "OBSERVED_CHANGE_NOT_CAUSAL_PROOF" if "physical_effect" in values else "UNKNOWN"},
             "policyOutcomes": effects.get((execution, generation), [])}
            for (execution, generation), values in sorted(((key, stages.get(key, {})) for key in stages.keys() | effects.keys()),
                                                          key=lambda item: (str(item[0][0]), str(item[0][1])))]


def read_object(path):
    return json.loads(Path(path).read_text(encoding="utf-8-sig"))


def read_jsonl(path):
    return [json.loads(line) for line in Path(path).read_text(encoding="utf-8-sig").splitlines() if line.strip()]


CONFIG_WRITE_COUNTERS = ('invocationAttempts', 'resourceOperations', 'configOperations',
                         'synchronousFailures', 'asyncCompletedBatches', 'asyncFailedBatches')


def api_write_telemetry(samples, *, events=(), expected_execution_id=None,
                        final_readout=None, expected_runner_experiment_id=None):
    """Per-execution cumulative Admin API readouts, never action counts or wire RPCs.

    A final count requires the last sample to contain STOPPED with settled batch
    outcomes, or the separately identity-bound post-cleanup final artifact. That
    artifact has no measurement timestamp and never extends H or SLO coverage.
    Earlier/missing-tail snapshots remain lower bounds. Missing head polls do not
    lose cumulative attempts: a fresh backend owns the whole execution counter.
    """
    identities = set()

    def identity(value):
        if not isinstance(value, str) or not value.strip():
            raise ValueError('config API telemetry requires a nonempty execution identity')
        identities.add(value)
        if len(identities) > 1:
            raise ValueError('mixed execution identities in config API telemetry')

    if expected_execution_id is not None:
        identity(expected_execution_id)
    for event in events:
        for value in (event.get('executionId'), (event.get('action') or {}).get('executionId')):
            if value is not None:
                identity(value)
    readouts, previous_elapsed = [], -1
    for index, point in enumerate(samples):
        elapsed = point.get('runnerElapsedNanos')
        if type(elapsed) is not int or elapsed < 0 or elapsed <= previous_elapsed:
            raise ValueError('config API samples require strictly increasing Runner elapsed time')
        previous_elapsed = elapsed
        readouts.append((index, elapsed, point.get('controlStatus'), 'METRICS_V2_SAMPLE'))
    if final_readout is not None:
        if (not isinstance(final_readout, dict) or type(final_readout.get('schemaVersion')) is not int
                or final_readout['schemaVersion'] != 1
                or final_readout.get('interpretation') != 'POST_CLEANUP_CONTROL_DIAGNOSTIC_NOT_MEASUREMENT_SAMPLE'):
            raise ValueError('final control artifact schema/interpretation is invalid')
        if (not isinstance(expected_runner_experiment_id, str) or not expected_runner_experiment_id.strip()
                or final_readout.get('runnerExperimentId') != expected_runner_experiment_id):
            raise ValueError('final control artifact Runner experiment identity differs')
        status = final_readout.get('controlStatus')
        if (not isinstance(status, dict) or type(status.get('schemaVersion')) is not int or status['schemaVersion'] != 2
                or status.get('phase') != 'STOPPED' or status.get('applied') is not None):
            raise ValueError('final control artifact must contain an unapplied schema2 STOPPED status')
        identity(final_readout.get('executionId'))
        readouts.append((None, None, status, 'FINAL_CONTROL_STATUS_ARTIFACT'))
    previous, observed, stopped_attempts, last_phase = None, [], None, None
    for index, elapsed, status, source in readouts:
        if status is None:
            last_phase = None
            continue
        if not isinstance(status, dict):
            raise ValueError('config API control status must be an object')
        identity(status.get('executionId'))
        last_phase = status.get('phase')
        raw = status.get('configWrites')
        if raw is None:
            continue
        if not isinstance(raw, dict) or any(type(raw.get(key)) is not int or not 0 <= raw[key] <= (1 << 63)-1
                                            for key in CONFIG_WRITE_COUNTERS):
            raise ValueError('config API counters require complete nonnegative integer values')
        counters = {key:raw[key] for key in CONFIG_WRITE_COUNTERS}
        attempts, resources, operations, synchronous, completed, failed = (counters[key] for key in CONFIG_WRITE_COUNTERS)
        if (resources < attempts or operations < resources or attempts == 0 and resources != 0
                or attempts == 0 and operations != 0 or synchronous+completed+failed > attempts):
            raise ValueError('config API counter fields are inconsistent')
        if source == 'FINAL_CONTROL_STATUS_ARTIFACT' and synchronous+completed+failed != attempts:
            raise ValueError('final control artifact has unsettled config API outcomes')
        if previous is not None and any(counters[key] < previous[key] for key in CONFIG_WRITE_COUNTERS):
            raise ValueError('config API counters regressed within one execution')
        if previous is not None:
            delta_attempts = attempts-previous['invocationAttempts']
            delta_resources = resources-previous['resourceOperations']
            delta_operations = operations-previous['configOperations']
            if (delta_resources < delta_attempts or delta_operations < delta_resources
                    or delta_attempts == 0 and (delta_resources != 0 or delta_operations != 0)):
                raise ValueError('config API counter increments are inconsistent')
        if stopped_attempts is not None and attempts != stopped_attempts:
            raise ValueError('config API invocation count grew after STOPPED')
        if last_phase == 'STOPPED':
            stopped_attempts = attempts
        previous = counters
        observed.append((index, elapsed, last_phase, counters, source))
    result = dict(scope='API_INVOCATIONS_NOT_WIRE_RPC', apiMethod='Admin.incrementalAlterConfigs',
                  executionId=next(iter(identities)) if identities else None,
                  value=None, finalCount=None, counters=None, countIsLowerBound=None,
                  status='NOT_INSTRUMENTED', reasons=['CONFIG_API_TELEMETRY_ABSENT'],
                  lastObservationRunnerElapsedNanos=None, lastObservedPhase=last_phase, lastReadoutSource=None,
                  batchOutcomesPending=None,
                  readoutCoverage=dict(totalSamples=len(samples),
                      instrumentedSamples=sum(row[-1] == 'METRICS_V2_SAMPLE' for row in observed), tailObserved=False,
                      finalArtifactPresent=final_readout is not None,
                      finalArtifactInstrumented=bool(observed and observed[-1][-1] == 'FINAL_CONTROL_STATUS_ARTIFACT')),
                  interpretation='Cumulative API attempts include initial/retry/restore calls; internal AdminClient wire retries are not counted; async completion is not independent physical confirmation')
    if not observed:
        return result
    index, elapsed, phase, counters, source = observed[-1]
    tail = source == 'FINAL_CONTROL_STATUS_ARTIFACT' or index == len(samples)-1 and final_readout is None
    pending = counters['invocationAttempts']-sum(counters[key] for key in ('synchronousFailures','asyncCompletedBatches','asyncFailedBatches'))
    reasons = []
    if not tail:
        reasons.append('TELEMETRY_TAIL_MISSING')
    if phase != 'STOPPED':
        reasons.append('TERMINAL_STOP_NOT_OBSERVED')
    if pending:
        reasons.append('BATCH_OUTCOMES_PENDING')
    final = not reasons
    result.update(value=counters['invocationAttempts'], finalCount=counters['invocationAttempts'] if final else None,
                  counters=counters, countIsLowerBound=not final,
                  status='MEASURED_FINAL' if final else 'OBSERVED_PARTIAL', reasons=reasons,
                  lastObservationRunnerElapsedNanos=elapsed, lastObservedPhase=phase, lastReadoutSource=source,
                  batchOutcomesPending=pending)
    result['readoutCoverage']['tailObserved'] = tail
    return result


def pending_measurements(api_telemetry=None):
    """Explicit acquisition/definition prerequisites, never inferred from action counts."""
    result = {
        'apiWriteCount': dict(value=None, status='NOT_INSTRUMENTED',
            reason='No per-execution config API telemetry; logical commands are not API invocations'),
        'noiseReactionCount': dict(value=None, status='AWAITING_TASK17_DEFINITION',
            implementation='analysis.diagnostic_metrics.stationary_reactions',
            interpretation='Declared healthy stationary interval reactions, not causal false-positive proof'),
        'overshoot': dict(value=None, status='AWAITING_TASK17_DEFINITION',
            implementation='analysis.diagnostic_metrics.response_metrics'),
        'stableReturnSeconds': dict(value=None, status='AWAITING_TASK17_DEFINITION',
            implementation='analysis.diagnostic_metrics.response_metrics'),
        'overheadSeconds': dict(value=None, status='AWAITING_TASK16_CONTROL',
            reason='Legacy placeholder; overhead is a unit-labelled vector, not an opaque seconds scalar',
            replacement='overheadVector'),
        'overheadVector': dict(value=None, status='AWAITING_TASK16_CONTROL',
            implementation='analysis.diagnostic_metrics.paired_overhead',
            units=['ms', 'messages/s', 'core*s'],
            reason='Requires matched no-recovery observer-off/on runs with full metric coverage')}
    if api_telemetry is not None:
        result['apiWriteCount'] = {key:api_telemetry[key] for key in
            ('value', 'status', 'scope', 'executionId', 'finalCount', 'countIsLowerBound', 'reasons', 'readoutCoverage', 'lastReadoutSource')}
    return result


def analyze_run(directory, *, requests_path=None):
    """Read one explicit schema2 Runner result without applying V1 UTC/order filters."""
    directory = Path(directory)
    experiment = read_object(directory / "experiment.json")
    spec = experiment["spec"]
    if spec.get("schemaVersion") != 2:
        raise ValueError("coordinated analysis requires an explicit schemaVersion 2 experiment")
    measurement = read_object(directory / "measurement-summary.json")
    timeline = measurement.get("timeline")
    horizon = measurement["horizonSeconds"]
    start = timeline["faultConfirmed"]["elapsedNanos"] / NANOS if timeline and timeline.get("faultConfirmed") else 0
    covered_end = start + measurement["coveredDurationSeconds"]
    samples = read_jsonl(directory / "metrics-v2.jsonl") if (directory / "metrics-v2.jsonl").is_file() else []
    observation = spec["recovery"]["control"]["observation"]
    age = observation.get("maxSnapshotAge", observation.get("maxDataAge"))
    if age is None:
        raise ValueError("normalized observation maxSnapshotAge/maxDataAge is required")
    rows = trace_rows(samples, covered_end, duration_seconds(age))
    trace = integrate_slo(rows, start, start + horizon, spec["slo"]["produceP99Ms"], spec["slo"]["maxErrorRate"], duration_seconds(age))
    risk = integrate_risk(rows, start, start + horizon, duration_seconds(age))
    markers = read_jsonl(directory / "measurement-markers.jsonl") if (directory / "measurement-markers.jsonl").is_file() else []
    source_markers = {}
    boundary_uncertain = False
    for entry in markers:
        marker = entry["sourceMarker"]
        kind = marker["kind"]
        if kind in source_markers and source_markers[kind] != marker:
            raise ValueError("conflicting duplicate source horizon marker")
        source_markers[kind] = marker
        if kind in {"H_START", "H_END"} and entry.get("rttNanos", 0) > 0:
            boundary_uncertain = True
    requests_path = Path(requests_path) if requests_path else directory / "requests.csv"
    totals = read_object(directory / "planned-totals.json") if (directory / "planned-totals.json").is_file() else {"drainComplete": False}
    completion = directory / "source-completion.json"
    if completion.is_file():
        completed_source = read_object(completion)
        if completed_source.get("schemaVersion") != 2:
            raise ValueError("source completion requires schemaVersion 2")
        identities = {(value["loadSessionId"], value["sourceInstanceId"]) for value in source_markers.values()}
        if identities and identities != {(completed_source.get("loadSessionId"), completed_source.get("sourceInstanceId"))}:
            raise ValueError("source completion identity does not match archived markers")
        totals["drainComplete"] = completed_source.get("drainComplete") is True
    raw = {"available": False, "drainComplete": totals.get("drainComplete") is True,
           "boundaryUncertain": boundary_uncertain, "qualityFlags": ["RAW_REQUESTS_OR_SOURCE_BOUNDARIES_MISSING"],
           "rawRecordsComplete": False, "sourceHorizonSeconds": None, "completedInH": None, "plannedInH": None}
    quality = list(measurement.get("qualityFlags", []))
    if requests_path.is_file() and {"H_START", "H_END"}.issubset(source_markers):
        with requests_path.open(encoding="utf-8-sig", newline="") as stream:
            try:
                raw = request_outcomes(csv.DictReader(stream), source_markers["H_START"], source_markers["H_END"], totals)
            except (ValueError, KeyError) as invalid:
                raw["qualityFlags"] = [str(invalid)]
        raw["boundaryUncertain"] = boundary_uncertain
    else:
        quality.append("RAW_REQUESTS_OR_SOURCE_BOUNDARIES_MISSING")
    actions = read_jsonl(directory / "actions.jsonl") if (directory / "actions.jsonl").is_file() else []
    actions = unique_events(actions)
    final_control_path = directory / 'control-status-final.json'
    final_control = read_object(final_control_path) if final_control_path.is_file() else None
    api_telemetry = api_write_telemetry(samples, events=actions, final_readout=final_control,
                                      expected_runner_experiment_id=experiment['id'])
    reaction_events = actions + physical_events(samples)
    campaign = read_object(directory / "campaign.json") if (directory / "campaign.json").is_file() else {}
    return {"schemaVersion": 2, "analysisAvailable": True, "synthetic": campaign.get("synthetic") is True,
            "experimentId": experiment["id"], "directory": str(directory),
            "finalState": experiment["state"], "reason": experiment["reason"], "method": spec["recovery"]["control"]["mode"],
            "scenario": campaign.get("scenario", spec.get("name")), "scope": campaign.get("scope"),
            "riskOrderingEnabled": spec["recovery"].get("riskOrderingEnabled", False), "measurement": measurement,
            "trace": trace, "risk": risk, "requests": raw, "reactionDelays": reaction_delays(reaction_events),
            "policyEffectCounts": dict(Counter(event["effect"]["outcome"] for event in actions if event.get("eventType") == "EFFECT")),
            "actionCounts": action_counts(actions), "controlTrace": control_trace(samples),
            "apiWriteCount": api_telemetry['value'], "apiWriteTelemetry": api_telemetry,
            "noiseReactionCount": None, "overheadSeconds": None,
            "stableReturnSeconds": None, "stableReturnDefinition": "NOT_FROZEN_TASK17",
            "pendingMeasurements": pending_measurements(api_telemetry),
            "physicalEffectDefinition": "INDEPENDENT_PROGRESS_OR_ADMISSION_CHANGE_NOT_KAFKA_ACK",
            "qualityFlags": quality, "primaryRequestMetricsSource": "RAW_SOURCE_COMPLETIONS_AND_PLANNED_SEQUENCE_COHORT",
            "windowTraceSemantics": "COMPLETION_WINDOWS_MAY_STRADDLE_H; NOT_REQUEST_PERCENTILES"}


def trace_rows(samples, covered_end, max_age):
    """Use recorded source receipt age and repeated snapshot identity, not refreshed Runner poll timestamps."""
    rows = []
    previous_elapsed, last_key, first_seen = -1, None, None
    for point in samples:
        elapsed = integer(point["runnerElapsedNanos"], "runnerElapsedNanos")
        if point.get("schemaVersion") != 2 or elapsed <= previous_elapsed:
            raise ValueError("V2 metric samples must have strictly increasing Runner elapsed time")
        previous_elapsed = elapsed
        now = elapsed / NANOS
        observation, age = point.get("observation"), point.get("sourceAgeNanos")
        if (observation is None) != (age is None):
            raise ValueError("source observation and receipt age must be present together")
        until = min(covered_end, now + max_age)
        p99, errors = point["row"].get("produceP99Ms"), point["row"].get("errorRate")
        count = None
        if observation is not None:
            age = integer(age, "sourceAgeNanos") / NANOS
            key = (observation["loadSessionId"], observation["sourceInstanceId"], observation["snapshotSequence"])
            if key != last_key:
                last_key, first_seen = key, now
            until = min(until, now + max(0, max_age - age), first_seen + max_age)
            count = integer(observation["slo"]["completed"], "slo completed")
            flags = observation.get("qualityFlags") or []
            if any(flag in {"OBSERVATION_BUFFER_OVERFLOW", "LATE_OBSERVATIONS"} for flag in flags):
                p99 = errors = None
        rows.append({"elapsed_s": now, "valid_until_s": until, "p99_ms": p99, "error_rate": errors,
            "completed_count": count, "critical_partitions": point["row"].get("criticalPartitions"),
            "safe_state": point["row"].get("safeState")})
    return rows


def unique_events(events):
    unique = {}
    for i, event in enumerate(events):
        action, effect = event.get("action"), event.get("effect")
        identity = event.get("eventId") or (f"{action['executionId']}:{action['actionGeneration']}:{action['status']}" if action
            else f"{event['executionId']}:effect:{effect['eventSequence']}" if effect else f"row:{i}")
        if identity in unique and unique[identity] != event:
            raise ValueError("conflicting duplicate action/effect event")
        unique[identity] = event
    return list(unique.values())


def action_counts(events):
    generations = defaultdict(set)
    for event in events:
        action = event.get("action")
        if action and action.get("coordinate") != "NONE":
            generations[(action["executionId"], action["actionGeneration"])].add(action["status"])
    return {"requestedActionsObserved": len(generations),
            "confirmedActions": sum("CONFIRMED" in statuses for statuses in generations.values()),
            "failedActions": sum(bool(statuses & {"FAILED", "PARTIAL"}) for statuses in generations.values()),
            "supersededActions": sum("SUPERSEDED" in statuses for statuses in generations.values())}


def control_trace(samples):
    rows = []
    for point in samples:
        status = point.get("controlStatus")
        if status is None:
            continue
        requested, applied = status.get("requested") or {}, status.get("applied") or {}
        rows.append({"elapsed_s": point["runnerElapsedNanos"] / NANOS,
            "requestedRateBytesPerSecond": requested.get("rateBytesPerSecond"), "appliedRateBytesPerSecond": applied.get("rateBytesPerSecond"),
            "requestedConcurrency": requested.get("concurrency"), "appliedConcurrency": applied.get("concurrency"),
            "activeMovements": status.get("activeMovements"), "pendingMovements": status.get("pendingMovements"),
            "phase": status.get("phase"), "progress": status.get("progress"), "observationBarrier": status.get("observationBarrier"),
            "configWrites": status.get("configWrites")})
    return rows


def physical_events(samples):
    """First independent observed change per confirmed generation; attribution remains poll-bounded."""
    observed = set()
    events = []
    for previous, current in zip(samples, samples[1:]):
        before, after = previous.get("controlStatus"), current.get("controlStatus")
        if not before or not after or before["executionId"] != after["executionId"]:
            continue
        action = after.get("lastAction")
        if not action or action.get("status") != "CONFIRMED":
            continue
        key = (after["executionId"], action["actionGeneration"])
        if key in observed:
            continue
        kind = None
        if type(before.get("activeMovements")) is int and type(after.get("activeMovements")) is int \
                and after["activeMovements"] > before["activeMovements"]:
            kind = "OBSERVED_ADMISSION_INCREASE"
        p, q = before.get("progress") or {}, after.get("progress") or {}
        if p.get("measured") is True and q.get("measured") is True and isinstance(q.get("taskGroupId"), str) \
                and q["taskGroupId"].strip() and p.get("taskGroupId") == q.get("taskGroupId") \
                and p.get("netBytesPerSecond") is not None and q.get("netBytesPerSecond") is not None \
                and p["netBytesPerSecond"] != q["netBytesPerSecond"] \
                and q.get("sampledElapsedNanos", -1) > p.get("sampledElapsedNanos", -1):
            kind = "MEASURED_PROGRESS_CHANGE"
        if kind:
            observed.add(key)
            events.append({"executionId": key[0], "actionGeneration": key[1], "stage": "physical_effect",
                "clockDomain": "runner:OBSERVATION", "elapsedNanos": current["runnerElapsedNanos"],
                "measured": True, "evidenceKind": kind, "observationSemantics": "FIRST_OBSERVED_CHANGE_NOT_CAUSAL_PROOF"})
    return events


V2_TABLE_FIELDS = ("experimentId", "scope", "scenario", "method", "finalState", "reason", "analysisAvailable", "horizonSeconds", "coveredSeconds",
    "missingLifecycleSeconds", "observedSloSeconds", "missingSloSeconds", "knownViolationSeconds", "knownLatencyAreaMsSeconds",
    "latencyAreaComplete", "rawAvailable", "rawRecordsComplete", "drainComplete", "boundaryUncertain", "sourceHorizonSeconds",
    "completedInH", "successfulInH", "errorsInH", "completionCountErrorRate", "successfulRps", "rawSuccessfulP99Ms",
    "plannedInH", "submittedInH", "cohortSuccessful", "cohortErrors", "unknownAfterDrain", "notSubmitted",
    "cohortProblemOutcomeRate", "requestedActionsObserved", "confirmedActions", "failedActions", "supersededActions",
    "apiWriteCount", "apiWriteCountStatus", "apiWriteFinalCount", "apiWriteCountIsLowerBound", "apiWriteExecutionId",
    "apiWriteResourceOperations", "apiWriteConfigOperations", "apiWriteScope", "apiWriteReadoutSource",
    "noiseReactionCount", "stableReturnSeconds", "overheadSeconds")


def metrics_table(document):
    if document.get("schemaVersion") != 2:
        raise ValueError("V2 metrics table requires an explicit schema2 dataset")
    rows = []
    for run in document["runs"]:
        trace, measurement = run["trace"], run["measurement"]
        raw = run.get("requests") or {}
        api = run.get('apiWriteTelemetry') or {}
        api_counters = api.get('counters') or {}
        completed, planned = raw.get("completedInH") or {}, raw.get("plannedInH") or {}
        row = {key: run.get(key) for key in ("experimentId", "scope", "scenario", "method", "finalState", "reason", "analysisAvailable",
                                           "apiWriteCount", "noiseReactionCount", "stableReturnSeconds", "overheadSeconds")}
        row.update(horizonSeconds=measurement["horizonSeconds"], coveredSeconds=measurement["coveredDurationSeconds"],
            apiWriteCountStatus=api.get('status', 'NOT_INSTRUMENTED' if run.get('analysisAvailable') else 'ANALYSIS_UNAVAILABLE'),
            apiWriteFinalCount=api.get('finalCount'), apiWriteCountIsLowerBound=api.get('countIsLowerBound'),
            apiWriteExecutionId=api.get('executionId'), apiWriteScope=api.get('scope'),
            apiWriteReadoutSource=api.get('lastReadoutSource'),
            apiWriteResourceOperations=api_counters.get('resourceOperations'), apiWriteConfigOperations=api_counters.get('configOperations'),
            missingLifecycleSeconds=measurement["missingDurationSeconds"], observedSloSeconds=trace["observed_seconds"],
            missingSloSeconds=trace["missing_seconds"], knownViolationSeconds=trace["violation_seconds"],
            knownLatencyAreaMsSeconds=trace["latency_area_ms_s"], latencyAreaComplete=trace["latency_area_complete"],
            rawAvailable=raw.get("available", False), rawRecordsComplete=raw.get("rawRecordsComplete", False),
            drainComplete=raw.get("drainComplete"), boundaryUncertain=raw.get("boundaryUncertain"),
            sourceHorizonSeconds=raw.get("sourceHorizonSeconds"), completedInH=completed.get("completed"),
            successfulInH=completed.get("successful"), errorsInH=completed.get("errors"), completionCountErrorRate=completed.get("errorRate"),
            successfulRps=completed.get("successfulRps"), rawSuccessfulP99Ms=completed.get("p99Ms"), plannedInH=planned.get("planned"),
            submittedInH=planned.get("submitted"), cohortSuccessful=planned.get("successful"), cohortErrors=planned.get("errors"),
            unknownAfterDrain=planned.get("unknownAfterDrain"), notSubmitted=planned.get("notSubmitted"),
            cohortProblemOutcomeRate=planned.get("problemOutcomeRate"), **run["actionCounts"])
        rows.append(row)
    return rows


def collect_runs(root, *, load_root=None, scope=None):
    reports = []
    for path in sorted(Path(root).rglob("experiment.json")):
        if read_object(path).get("spec", {}).get("schemaVersion") != 2:
            continue
        requests = None
        if load_root and (path.parent / "control-source.json").is_file():
            session = read_object(path.parent / "control-source.json")["loadSessionId"]
            if Path(session).name != session:
                raise ValueError("source session must be a path-safe directory identity")
            requests = Path(load_root) / session / "requests.csv"
        try:
            report = analyze_run(path.parent, requests_path=requests)
        except (OSError, ValueError, KeyError, TypeError) as invalid:
            report = unavailable_run(path.parent, invalid)
        if scope is None or report["scope"] == scope:
            reports.append(report)
    return {"schemaVersion": 2, "runs": reports, "selection": "ALL_V2_OUTCOMES_INCLUDING_FAILURE_AND_TIMEOUT"}


def unavailable_run(directory, error):
    experiment = read_object(directory / "experiment.json")
    spec = experiment["spec"]
    campaign = read_object(directory / "campaign.json") if (directory / "campaign.json").is_file() else {}
    try:
        horizon = duration_seconds(spec["measurement"]["horizon"])
    except (ValueError, KeyError):
        horizon = None
    return {"schemaVersion": 2, "analysisAvailable": False, "experimentId": experiment["id"], "directory": str(directory),
            "finalState": experiment["state"], "reason": experiment["reason"],
            "method": spec["recovery"]["control"]["mode"], "scenario": campaign.get("scenario", spec.get("name")),
            "scope": campaign.get("scope"), "requests": {"available": False, "rawRecordsComplete": False},
            "measurement": {"horizonSeconds": horizon, "coveredDurationSeconds": None, "missingDurationSeconds": None},
            "trace": {"observed_seconds": None, "missing_seconds": None, "violation_seconds": None,
                      "latency_area_ms_s": None, "latency_area_complete": False},
            "actionCounts": {key: None for key in action_counts([])}, "controlTrace": [],
            "qualityFlags": ["RESULT_ANALYSIS_UNAVAILABLE", str(error)]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--load-root", type=Path)
    args = parser.parse_args()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(collect_runs(args.root, load_root=args.load_root), indent=2, allow_nan=False) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
