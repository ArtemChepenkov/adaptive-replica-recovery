package ru.nsu.replicarecovery.model;

import java.time.Instant;

/** Source-local planned-time boundary captured after a confirmed control action. */
public record ObservationBarrier(
    String loadSessionId,
    String sourceInstanceId,
    long actionGeneration,
    long plannedAfterElapsedNanos,
    Instant capturedAt) {
  public ObservationBarrier {
    if (loadSessionId == null || loadSessionId.isBlank()
        || sourceInstanceId == null || sourceInstanceId.isBlank()) {
      throw new IllegalArgumentException("barrier session and source must not be blank");
    }
    if (actionGeneration < 0 || plannedAfterElapsedNanos < 0 || capturedAt == null) {
      throw new IllegalArgumentException("barrier generation, elapsed time and capturedAt are required");
    }
  }
}
