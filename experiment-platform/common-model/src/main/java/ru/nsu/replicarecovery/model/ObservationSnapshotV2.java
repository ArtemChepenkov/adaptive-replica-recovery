package ru.nsu.replicarecovery.model;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/** Immutable observations; freshness and statistical adequacy are evaluated by the consumer. */
public record ObservationSnapshotV2(
    int schemaVersion,
    String loadSessionId,
    String sourceInstanceId,
    long snapshotSequence,
    Instant generatedAt,
    long sourceElapsedNanos,
    String controlHash,
    ControlSettingsSnapshot controlSettings,
    Aggregates slo,
    List<Epoch> epochs,
    Rates rates,
    Pending pending,
    ObservationBarrier barrier,
    Aggregates postBarrierSlo,
    List<Epoch> postBarrierEpochs,
    Map<String, Double> producerDiagnostics,
    List<String> qualityFlags) {
  public ObservationSnapshotV2(int schemaVersion, String loadSessionId, String sourceInstanceId,
      long snapshotSequence, Instant generatedAt, long sourceElapsedNanos, String controlHash,
      ControlSettingsSnapshot controlSettings, Aggregates slo, List<Epoch> epochs, Rates rates,
      Pending pending, ObservationBarrier barrier, Aggregates postBarrierSlo,
      List<Epoch> postBarrierEpochs, Map<String, Double> producerDiagnostics) {
    this(schemaVersion, loadSessionId, sourceInstanceId, snapshotSequence, generatedAt, sourceElapsedNanos,
        controlHash, controlSettings, slo, epochs, rates, pending, barrier, postBarrierSlo,
        postBarrierEpochs, producerDiagnostics, List.of());
  }

  public ObservationSnapshotV2 {
    require(schemaVersion == 2, "observation schemaVersion must be 2");
    require(nonBlank(loadSessionId) && nonBlank(sourceInstanceId), "session and source must not be blank");
    require(snapshotSequence >= 0 && sourceElapsedNanos >= 0 && generatedAt != null,
        "snapshotSequence, sourceElapsedNanos and generatedAt are required");
    require(controlHash != null && controlHash.matches("[0-9a-f]{64}"),
        "controlHash must contain 64 lowercase hexadecimal characters");
    require(controlSettings != null && controlSettings.slo() != null
        && controlSettings.recovery() != null && controlSettings.recovery().control() != null,
        "controlSettings must contain slo and recovery.control");
    require(slo != null && rates != null && pending != null, "slo, rates and pending are required");
    epochs = epochTail(epochs, sourceElapsedNanos, "epochs");
    postBarrierEpochs = epochTail(postBarrierEpochs, sourceElapsedNanos, "postBarrierEpochs");
    require(slo.completed() <= rates.completed() && slo.successful() <= rates.successful()
        && slo.errors() <= rates.completed() - rates.successful(),
        "slo counters must not exceed cumulative rates counters");
    require(pending.oldestAgeNanos() == null || pending.oldestAgeNanos() <= sourceElapsedNanos,
        "pending age must not exceed source elapsed time");
    if (barrier == null) {
      require(postBarrierSlo == null && postBarrierEpochs.isEmpty(),
          "post-barrier observations require a barrier");
    } else {
      require(barrier.loadSessionId().equals(loadSessionId)
          && barrier.sourceInstanceId().equals(sourceInstanceId)
          && barrier.plannedAfterElapsedNanos() <= sourceElapsedNanos,
          "barrier must belong to the snapshot session and source time");
      require(postBarrierSlo != null, "postBarrierSlo is required after a barrier");
      require(postBarrierSlo.completed() <= slo.completed()
          && postBarrierSlo.successful() <= slo.successful()
          && postBarrierSlo.errors() <= slo.errors(),
          "postBarrierSlo must be a subset of the global slo window");
    }
    producerDiagnostics = producerDiagnostics == null ? Map.of() : Map.copyOf(producerDiagnostics);
    producerDiagnostics.forEach((key, value) -> require(nonBlank(key)
        && value != null && Double.isFinite(value) && value >= 0,
        "producerDiagnostics must contain named finite non-negative values"));
    qualityFlags = qualityFlags == null ? List.of() : List.copyOf(qualityFlags);
    require(qualityFlags.stream().allMatch(ObservationSnapshotV2::nonBlank),
        "qualityFlags must contain non-blank names");
  }

  public record Aggregates(
      long completed,
      long successful,
      long errors,
      Double p50Ms,
      Double p95Ms,
      Double p99Ms,
      Double meanSuccessfulMs,
      Map<String, Long> errorsByType) {
    public Aggregates {
      require(completed >= 0 && successful >= 0 && successful <= completed
          && errors == completed - successful,
          "successful + errors must equal non-negative completed");
      require(finiteNonNegative(p50Ms) && finiteNonNegative(p95Ms) && finiteNonNegative(p99Ms)
          && finiteNonNegative(meanSuccessfulMs), "latencies must be finite and non-negative or null");
      require(successful != 0 || (p50Ms == null && p95Ms == null && p99Ms == null && meanSuccessfulMs == null),
          "latencies must be null without successful completions");
      require(ordered(p50Ms, p95Ms) && ordered(p95Ms, p99Ms) && ordered(p50Ms, p99Ms),
          "percentiles must be ordered");
      errorsByType = errorsByType == null ? Map.of() : Map.copyOf(errorsByType);
      long classified = 0;
      for (var entry : errorsByType.entrySet()) {
        require(nonBlank(entry.getKey()) && entry.getValue() != null && entry.getValue() >= 0,
            "errorsByType must contain named non-negative counts");
        require(entry.getValue() <= errors - classified, "errorsByType must not exceed errors");
        classified += entry.getValue();
      }
    }
  }

  public record Epoch(
      long sequence,
      long startElapsedNanos,
      long endElapsedNanos,
      Aggregates aggregates,
      long newlyOverdue) {
    public Epoch {
      require(sequence >= 0 && startElapsedNanos >= 0 && endElapsedNanos > startElapsedNanos,
          "epoch must have a non-negative sequence and ordered elapsed boundaries");
      require(aggregates != null && newlyOverdue >= 0, "epoch aggregates and non-negative newlyOverdue are required");
    }
  }

  public record Rates(
      long planned,
      long actuallySubmitted,
      long completed,
      long successful,
      double offeredRps,
      double submittedRps,
      double completedRps,
      double successfulRps) {
    public Rates {
      require(planned >= actuallySubmitted && actuallySubmitted >= completed
          && completed >= successful && successful >= 0,
          "counters must satisfy planned >= actuallySubmitted >= completed >= successful >= 0");
      require(finiteNonNegative(offeredRps) && finiteNonNegative(submittedRps)
          && finiteNonNegative(completedRps) && finiteNonNegative(successfulRps),
          "rates must be finite and non-negative");
    }
  }

  public record Pending(long count, Long oldestAgeNanos) {
    public Pending {
      require(count >= 0, "pending count must be non-negative");
      require(count == 0 ? oldestAgeNanos == null : oldestAgeNanos != null && oldestAgeNanos >= 0,
          "pending oldestAgeNanos must be null only when count is zero");
    }
  }

  private static List<Epoch> epochTail(List<Epoch> tail, long sourceElapsedNanos, String name) {
    require(tail != null, name + " must not be null");
    List<Epoch> copy = List.copyOf(tail);
    long previousSequence = -1;
    long previousEnd = 0;
    for (Epoch epoch : copy) {
      require(epoch.sequence() > previousSequence && epoch.startElapsedNanos() >= previousEnd
          && epoch.endElapsedNanos() <= sourceElapsedNanos,
          name + " must have increasing sequences and non-overlapping source intervals");
      previousSequence = epoch.sequence();
      previousEnd = epoch.endElapsedNanos();
    }
    return copy;
  }

  private static boolean nonBlank(String value) {
    return value != null && !value.isBlank();
  }

  private static boolean finiteNonNegative(Double value) {
    return value == null || Double.isFinite(value) && value >= 0;
  }

  private static boolean ordered(Double left, Double right) {
    return left == null || right == null || left <= right;
  }

  private static void require(boolean condition, String message) {
    if (!condition) throw new IllegalArgumentException(message);
  }
}
