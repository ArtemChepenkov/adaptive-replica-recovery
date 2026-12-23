package ru.nsu.replicarecovery.model;

import java.time.Instant;

/** A captured boundary in the source's clock domain; Runner transport bounds are recorded separately. */
public record SourceMarkerV2(int schemaVersion, String loadSessionId, String sourceInstanceId, String markerId,
                             Kind kind, long sourceElapsedNanos, Instant capturedAt,
                             long plannedBefore, long actuallySubmitted) {
  public enum Kind { PHASE_ACTIVATION, H_START, H_END }

  public SourceMarkerV2 {
    if (schemaVersion != 2 || loadSessionId == null || loadSessionId.isBlank() || sourceInstanceId == null
        || sourceInstanceId.isBlank() || markerId == null || markerId.isBlank() || markerId.length() > 128
        || kind == null || capturedAt == null || sourceElapsedNanos < 0 || plannedBefore < 0 || actuallySubmitted < 0) {
      throw new IllegalArgumentException("source marker requires schema2, identities, captured clocks and non-negative counters");
    }
  }
}
