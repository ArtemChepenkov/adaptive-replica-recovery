package ru.nsu.replicarecovery.runner.results;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import ru.nsu.replicarecovery.runner.domain.ExperimentOutcome;
import ru.nsu.replicarecovery.runner.domain.ExperimentRecord;
import ru.nsu.replicarecovery.runner.lab.CleanupResult;
import ru.nsu.replicarecovery.runner.lifecycle.MeasurementTimeline;

/** Trace-window aggregates over Runner elapsed time; UTC and cleanup never extend the measured horizon. */
public final class MonotonicSummaryCalculator {
  public record Result(ExperimentSummary summary, MeasurementSummaryV2 measurement) { }

  public Result calculate(ExperimentRecord record, List<V2MetricSample> points, Instant finishedAt,
      ExperimentOutcome outcome, String reason, CleanupResult cleanup) {
    return calculate(record, points, finishedAt, outcome, reason, cleanup, null);
  }

  public Result calculate(ExperimentRecord record, List<V2MetricSample> points, Instant finishedAt,
      ExperimentOutcome outcome, String reason, CleanupResult cleanup, RequestOutcomeSummaryV2 requestOutcomes) {
    if (record == null || record.spec().schemaVersion() != 2 || points == null || finishedAt == null
        || outcome == null || reason == null || reason.isBlank() || cleanup == null || !cleanup.attempted()) {
      throw new IllegalArgumentException("V2 record, points, actual finish, outcome and attempted cleanup required");
    }
    var timeline = record.timeline();
    if (timeline != null && (timeline.observedNow() == null
        || !record.spec().measurement().horizon().equals(timeline.horizon()))) {
      throw new IllegalArgumentException("monotonic timeline must contain the configured horizon and observed clock");
    }
    long horizon = record.spec().measurement().horizon().toNanos();
    // A final post-cleanup snapshot is not a measurement-stop boundary on its own.
    long covered = timeline == null || timeline.measurementStopped() == null ? 0 : timeline.coveredDuration().toNanos();
    long start = timeline == null || timeline.faultConfirmed() == null ? 0 : timeline.faultConfirmed().elapsedNanos();
    long end = Math.addExact(start, covered);
    double horizonSeconds = seconds(horizon);
    Double duration = timeline == null ? null : seconds(timeline.observedNow().elapsedNanos());
    Double recovery = timeline == null || timeline.controlPhasesActivated() != null
        || record.spec().measurement().noRecoveryControl() || timeline.recoveryStarted() == null
        || timeline.recoveryFinished() == null ? null
        : seconds(timeline.recoveryFinished().elapsedNanos() - timeline.recoveryStarted().elapsedNanos());
    double observed = 0, knownSlo = 0, latencyCovered = 0, riskCovered = 0, errorIntegral = 0, violation = 0, area = 0;
    long maxAge = record.spec().recovery().control().observation().maxSnapshotAge().toNanos();
    String lastSourceKey = null;
    long sourceFirstSeen = -1;
    double throttleIntegral = 0, throttleSeconds = 0, criticalIntegral = 0;
    Double p99 = null, safe = null;
    Long minThrottle = null, maxThrottle = null;
    boolean criticalMeasured = false, diagnostics = true;
    long previous = -1;
    for (var point : points) {
      if (point == null || point.runnerElapsedNanos() <= previous) {
        throw new IllegalArgumentException("V2 metric elapsed times must strictly increase");
      }
      previous = point.runnerElapsedNanos();
    }
    for (int i = 0; i < points.size(); i++) {
      var point = points.get(i);
      long intervalStart = Math.max(start, point.runnerElapsedNanos());
      long intervalEnd = Math.min(end, i + 1 < points.size() ? points.get(i + 1).runnerElapsedNanos() : end);
      long remainingAge = Math.max(0, maxAge - (point.sourceAgeNanos() == null ? 0 : point.sourceAgeNanos()));
      intervalEnd = Math.min(intervalEnd, addAge(point.runnerElapsedNanos(), remainingAge));
      if (point.observation() != null) {
        var source = point.observation();
        String key = source.loadSessionId() + ":" + source.sourceInstanceId() + ":" + source.snapshotSequence();
        if (!key.equals(lastSourceKey)) { lastSourceKey = key; sourceFirstSeen = point.runnerElapsedNanos(); }
        intervalEnd = Math.min(intervalEnd, addAge(sourceFirstSeen, maxAge));
      }
      if (timeline == null || timeline.faultConfirmed() == null || intervalEnd <= intervalStart) continue;
      var row = point.row();
      double interval = seconds(intervalEnd - intervalStart);
      observed += interval;
      errorIntegral += row.errorRate() * interval;
      boolean dataLost = point.observation() != null && point.observation().qualityFlags().stream()
          .anyMatch(flag -> flag.equals("OBSERVATION_BUFFER_OVERFLOW") || flag.equals("LATE_OBSERVATIONS"));
      boolean latencyKnown = row.produceP99Ms() != null && !dataLost;
      boolean errorsKnown = !dataLost && (point.observation() == null || point.observation().slo().completed() > 0);
      boolean errorViolation = errorsKnown && row.errorRate() > record.spec().slo().maxErrorRate();
      if (latencyKnown && errorsKnown || errorViolation) knownSlo += interval;
      if (latencyKnown) {
        latencyCovered += interval;
        p99 = p99 == null ? row.produceP99Ms() : Math.max(p99, row.produceP99Ms());
        area += Math.max(0, row.produceP99Ms() - record.spec().slo().produceP99Ms()) * interval;
      }
      if (latencyKnown && row.produceP99Ms() > record.spec().slo().produceP99Ms() || errorViolation) violation += interval;
      if (row.criticalPartitions() != null) {
        criticalMeasured = true;
        criticalIntegral += row.criticalPartitions() * interval;
      }
      if (row.criticalPartitions() != null && row.safeState() != null) riskCovered += interval;
      if (!Boolean.TRUE.equals(row.safeState())) safe = null;
      else if (safe == null) safe = seconds(intervalStart - start);
      if (timeline.recoveryStarted() != null && point.controlStatus() != null && point.controlStatus().applied() != null) {
        long throttleStart = Math.max(intervalStart, timeline.recoveryStarted().elapsedNanos());
        long throttleEnd = timeline.recoveryFinished() == null ? intervalEnd
            : Math.min(intervalEnd, timeline.recoveryFinished().elapsedNanos());
        if (throttleEnd > throttleStart) {
          double activeInterval = seconds(throttleEnd - throttleStart);
          long applied = point.controlStatus().applied().rateBytesPerSecond();
          throttleIntegral += applied * activeInterval;
          throttleSeconds += activeInterval;
          minThrottle = minThrottle == null ? applied : Math.min(minThrottle, applied);
          maxThrottle = maxThrottle == null ? applied : Math.max(maxThrottle, applied);
        }
      }
      diagnostics &= row.brokerCpuPercent() != null && row.brokerNetworkOutBytesPerSecond() != null
          && row.brokerDiskWriteBytesPerSecond() != null && (row.monitoring() == null || row.monitoring().available());
    }
    for (double value : new double[] {observed, latencyCovered, riskCovered, errorIntegral, violation, area,
        throttleIntegral, throttleSeconds, criticalIntegral}) {
      if (!Double.isFinite(value)) throw new IllegalArgumentException("V2 trace integrals must be finite");
    }
    if (covered < horizon || observed < horizonSeconds) safe = null;
    ExperimentOutcome finalOutcome = cleanup.success() ? outcome : ExperimentOutcome.FAILED;
    String finalReason = !cleanup.success() && outcome != ExperimentOutcome.FAILED ? "CLEANUP_FAILED" : reason;
    if (finalOutcome == ExperimentOutcome.COMPLETED && covered < horizon) {
      finalOutcome = ExperimentOutcome.FAILED;
      finalReason = "MEASUREMENT_INCOMPLETE";
    }
    Instant measurementEnd = timeline == null || timeline.measurementStopped() == null
        ? record.measurementEndedAt() : timeline.measurementStopped().utc();
    var summary = new ExperimentSummary(1, record.id(), finalOutcome.finalState(), finalReason, cleanup, false,
        record.createdAt(), finishedAt, measurementEnd, duration == null ? 0 : duration, recovery, safe,
        criticalMeasured ? criticalIntegral : null, Math.max(0, horizonSeconds - riskCovered),
        criticalMeasured && riskCovered >= horizonSeconds, p99, observed == 0 ? null : errorIntegral / observed,
        violation, area, minThrottle, maxThrottle, throttleSeconds == 0 ? null : throttleIntegral / throttleSeconds,
        observed, Math.max(0, horizonSeconds - latencyCovered), observed >= horizonSeconds && diagnostics,
        "MAX_OBSERVED_WINDOW_P99", "TIME_WEIGHTED_OBSERVED_WINDOW_ERROR_RATE",
        "MONOTONIC_LEFT_HOLD_CLIPPED_TO_H_STOP_AND_MAX_SAMPLE_AGE");
    List<String> flags = new ArrayList<>();
    if (timeline == null) {
      flags.add("TIMELINE_MISSING");
      flags.add("TOTAL_DURATION_UNKNOWN");
    }
    if (timeline == null || timeline.faultConfirmed() == null) flags.add("FAULT_MARK_MISSING");
    if (timeline == null || timeline.measurementStopped() == null) flags.add("STOP_MARK_MISSING");
    if (covered < horizon) flags.add("MISSING_MEASUREMENT_TAIL");
    if (observed < horizonSeconds) flags.add("MISSING_TRACE_SAMPLES");
    if (latencyCovered < horizonSeconds) flags.add("MISSING_LATENCY_TRACE");
    var measurement = new MeasurementSummaryV2(2, record.id(), horizonSeconds, seconds(covered),
        seconds(horizon - covered), observed, Math.max(0, horizonSeconds - observed), covered == horizon,
        knownSlo >= horizonSeconds, duration, timeline,
        "TRACE_WINDOWS_NOT_REQUEST_COHORTS", "SOURCE_MARKER_REQUEST_COUNTS", flags,
        knownSlo == 0 ? null : violation, latencyCovered == 0 ? null : area, knownSlo,
        Math.max(0, horizonSeconds - latencyCovered), requestOutcomes);
    return new Result(summary, measurement);
  }

  private static double seconds(long nanos) { return nanos / 1_000_000_000.0; }
  private static long addAge(long elapsed, long age) { return elapsed > Long.MAX_VALUE - age ? Long.MAX_VALUE : elapsed + age; }
}
