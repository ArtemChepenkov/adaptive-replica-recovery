package ru.nsu.replicarecovery.load.metrics;

import java.time.Instant;

/** Latency includes scheduling delay, from the planned send time to completion. */
public record RequestObservation(
    Instant completedAt,
    long sequence,
    long latencyMicros,
    boolean success,
    String errorClass,
    int bytes,
    Long plannedElapsedNanos,
    Long submittedElapsedNanos,
    Long completedElapsedNanos,
    String loadSessionId,
    String sourceInstanceId,
    Outcome outcome) {
  public enum Outcome { SUCCESS, ERROR, UNKNOWN }

  public RequestObservation(Instant completedAt, long sequence, long latencyMicros,
      boolean success, String errorClass, int bytes) {
    this(completedAt, sequence, latencyMicros, success, errorClass, bytes,
        null, null, null, null, null, success ? Outcome.SUCCESS : Outcome.ERROR);
  }

  public RequestObservation {
    if (completedAt == null || sequence < 0 || latencyMicros < 0 || bytes < 0) {
      throw new IllegalArgumentException("timestamp and non-negative observation values are required");
    }
    if (outcome == null || success != (outcome == Outcome.SUCCESS)) {
      throw new IllegalArgumentException("outcome must agree with the successful completion flag");
    }
    boolean timingPresent = plannedElapsedNanos != null || submittedElapsedNanos != null
        || completedElapsedNanos != null || loadSessionId != null || sourceInstanceId != null;
    if (timingPresent && (loadSessionId == null || loadSessionId.isBlank()
        || sourceInstanceId == null || sourceInstanceId.isBlank()
        || plannedElapsedNanos == null || completedElapsedNanos == null
        || plannedElapsedNanos < 0 || completedElapsedNanos < plannedElapsedNanos
        || (submittedElapsedNanos != null && (submittedElapsedNanos < plannedElapsedNanos
            || submittedElapsedNanos > completedElapsedNanos)))) {
      throw new IllegalArgumentException("version-two observations require a session and ordered elapsed timestamps");
    }
  }

  public int schemaVersion() { return loadSessionId == null ? 1 : 2; }
}
