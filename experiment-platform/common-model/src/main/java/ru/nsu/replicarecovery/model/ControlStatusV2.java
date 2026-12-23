package ru.nsu.replicarecovery.model;

import java.util.List;
import java.util.Map;

/** Requested limits, confirmed settings and observed task admission are distinct facts. */
public record ControlStatusV2(
    int schemaVersion,
    String executionId,
    Phase phase,
    AdmissionState admissionState,
    Limits requested,
    Limits applied,
    int activeMovements,
    int pendingMovements,
    Action lastAction,
    Progress progress,
    List<String> qualityFlags,
    List<String> warnings,
    ObservationBarrier observationBarrier,
    String lastDecisionReason,
    List<Effect> effects,
    ConfigWrites configWrites) {
  public ControlStatusV2(int schemaVersion, String executionId, Phase phase,
      AdmissionState admissionState, Limits requested, Limits applied, int activeMovements,
      int pendingMovements, Action lastAction, Progress progress, List<String> qualityFlags,
      List<String> warnings, ObservationBarrier observationBarrier, String lastDecisionReason, List<Effect> effects) {
    this(schemaVersion, executionId, phase, admissionState, requested, applied, activeMovements,
        pendingMovements, lastAction, progress, qualityFlags, warnings, observationBarrier, lastDecisionReason, effects, null);
  }

  public ControlStatusV2(int schemaVersion, String executionId, Phase phase,
      AdmissionState admissionState, Limits requested, Limits applied, int activeMovements,
      int pendingMovements, Action lastAction, Progress progress, List<String> qualityFlags,
      List<String> warnings) {
    this(schemaVersion, executionId, phase, admissionState, requested, applied, activeMovements,
        pendingMovements, lastAction, progress, qualityFlags, warnings,
        lastAction == null ? null : lastAction.barrier());
  }

  public ControlStatusV2(int schemaVersion, String executionId, Phase phase,
      AdmissionState admissionState, Limits requested, Limits applied, int activeMovements,
      int pendingMovements, Action lastAction, Progress progress, List<String> qualityFlags,
      List<String> warnings, ObservationBarrier observationBarrier) {
    this(schemaVersion, executionId, phase, admissionState, requested, applied, activeMovements,
        pendingMovements, lastAction, progress, qualityFlags, warnings, observationBarrier, null, List.of());
  }

  public ControlStatusV2 {
    require(schemaVersion == 2, "control status schemaVersion must be 2");
    require(nonBlank(executionId) && phase != null && admissionState != null && requested != null,
        "executionId, phase, admissionState and requested limits are required");
    require(activeMovements >= 0 && pendingMovements >= 0, "movement counts must be non-negative");
    if (lastAction != null) {
      require(executionId.equals(lastAction.executionId()), "lastAction executionId must match status");
      boolean partialRate = lastAction.status() == ActionStatus.PARTIAL
          && (lastAction.coordinate() == Coordinate.RATE || lastAction.coordinate() == Coordinate.FALLBACK);
      require(!partialRate || applied == null, "applied must be unknown for a partially applied rate");
    }
    qualityFlags = List.copyOf(qualityFlags);
    warnings = List.copyOf(warnings);
    require(lastDecisionReason == null || nonBlank(lastDecisionReason),
        "lastDecisionReason must be non-blank or null");
    effects = effects == null ? List.of() : List.copyOf(effects);
    require(effects.size() <= 64, "effects tail must contain at most 64 events");
    long previous = -1;
    for (Effect effect : effects) {
      require(effect.eventSequence() > previous, "effects must have strictly increasing eventSequence");
      previous = effect.eventSequence();
    }
  }

  /** Per-execution Admin API attempts, not wire requests or independently verified application. */
  public record ConfigWrites(Long invocationAttempts, Long resourceOperations, Long configOperations,
                             Long synchronousFailures, Long asyncCompletedBatches, Long asyncFailedBatches) {
    public ConfigWrites {
      require(invocationAttempts != null && resourceOperations != null && configOperations != null
          && synchronousFailures != null && asyncCompletedBatches != null && asyncFailedBatches != null,
          "present config write telemetry must contain every counter");
      require(invocationAttempts >= 0 && resourceOperations >= invocationAttempts && configOperations >= resourceOperations,
          "config write operation counts must cover nonempty invocations");
      require(invocationAttempts != 0 || resourceOperations == 0 && configOperations == 0,
          "zero config write attempts cannot contain resource operations");
      require(synchronousFailures >= 0 && asyncCompletedBatches >= 0 && asyncFailedBatches >= 0
          && synchronousFailures <= invocationAttempts && asyncCompletedBatches <= invocationAttempts - synchronousFailures
          && asyncFailedBatches <= invocationAttempts - synchronousFailures - asyncCompletedBatches,
          "config write outcomes must not exceed invocation attempts");
    }
  }

  public enum Phase {
    OBSERVING, STARTUP, TRACKING, BACKING_OFF, EVALUATING_ACTION, CONSTRAINT_CONFLICT,
    METRICS_STALE, CONTROL_ERROR, STOPPING, STOPPED
  }

  public enum AdmissionState { WITHIN_LIMIT, DRAINING_TO_LIMIT }

  public enum ActionStatus { REQUESTED, APPLYING, CONFIRMED, PARTIAL, FAILED, SUPERSEDED }

  public enum Coordinate { NONE, RATE, CONCURRENCY, FALLBACK, STOP }

  /** An evaluated effect is an observation, including decisions which request no new actuation. */
  public record Effect(long eventSequence, Coordinate coordinate, Long actionGeneration,
      String outcome, long observedElapsedNanos, Double baselineMedian, String taskGroupId) {
    public Effect {
      require(eventSequence >= 0 && observedElapsedNanos >= 0,
          "effect eventSequence and observedElapsedNanos must be non-negative");
      require(coordinate != null && nonBlank(outcome), "effect coordinate and outcome are required");
      require(actionGeneration == null || actionGeneration >= 0,
          "effect actionGeneration must be non-negative or null");
      require(baselineMedian == null || Double.isFinite(baselineMedian),
          "effect baselineMedian must be finite or null");
      require(taskGroupId == null || nonBlank(taskGroupId), "effect taskGroupId must be non-blank or null");
    }
  }

  public record Limits(long rateBytesPerSecond, int concurrency) {
    public Limits {
      require(rateBytesPerSecond > 0 && concurrency > 0, "rate and concurrency limits must be positive");
    }
  }

  public record Progress(
      Long remainingBytes,
      Double netBytesPerSecond,
      boolean measured,
      long sampledElapsedNanos,
      String taskGroupId) {
    public Progress {
      require(remainingBytes == null || remainingBytes >= 0, "remainingBytes must be non-negative or null");
      require(netBytesPerSecond == null || Double.isFinite(netBytesPerSecond),
          "netBytesPerSecond must be finite or null");
      require(sampledElapsedNanos >= 0 && nonBlank(taskGroupId),
          "sampledElapsedNanos and taskGroupId are required");
    }
  }

  public record Action(
      String executionId,
      long decisionNumber,
      long actionGeneration,
      Coordinate coordinate,
      Limits before,
      Limits target,
      String reason,
      ActionStatus status,
      long decidedElapsedNanos,
      Long applyStartedElapsedNanos,
      Long confirmedElapsedNanos,
      ObservationBarrier barrier,
      Map<Integer, String> brokerStatuses) {
    public Action {
      require(nonBlank(executionId) && nonBlank(reason), "action executionId and reason must not be blank");
      require(decisionNumber >= 0 && actionGeneration >= 0 && decidedElapsedNanos >= 0,
          "action counters and elapsed time must be non-negative");
      require(coordinate != null && target != null && status != null, "action coordinate, target and status are required");
      require(applyStartedElapsedNanos == null || applyStartedElapsedNanos >= decidedElapsedNanos,
          "applyStartedElapsedNanos must not precede the decision");
      require(confirmedElapsedNanos == null || applyStartedElapsedNanos != null
          && confirmedElapsedNanos >= applyStartedElapsedNanos,
          "confirmedElapsedNanos requires ordered applyStartedElapsedNanos");
      require(status != ActionStatus.CONFIRMED || confirmedElapsedNanos != null,
          "CONFIRMED action requires confirmedElapsedNanos and applyStartedElapsedNanos");
      require(barrier == null || barrier.actionGeneration() == actionGeneration,
          "action barrier generation must match actionGeneration");
      brokerStatuses = Map.copyOf(brokerStatuses);
      brokerStatuses.forEach((broker, value) -> require(broker != null && broker >= 0 && nonBlank(value),
          "brokerStatuses must contain broker IDs and non-blank statuses"));
    }
  }

  private static boolean nonBlank(String value) {
    return value != null && !value.isBlank();
  }

  private static void require(boolean condition, String message) {
    if (!condition) throw new IllegalArgumentException(message);
  }
}
