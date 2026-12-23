package ru.nsu.replicarecovery.runner.results;

import java.util.List;

/** Count denominators refer to source-local measurement markers, never to averaged window rates. */
public record RequestOutcomeSummaryV2(boolean available, boolean drainComplete, boolean boundaryUncertain, boolean rawRecordsComplete,
    Double sourceHorizonSeconds, CompletedInH completedInH, PlannedInH plannedInH, List<String> qualityFlags) {
  public RequestOutcomeSummaryV2 { qualityFlags = List.copyOf(qualityFlags); }
  public record CompletedInH(long completed, long successful, long errors, Double errorRate,
      Double successfulRps, Double p99Ms, String p99Aggregation) { }
  public record PlannedInH(long planned, long submitted, long successful, long errors,
      Long unknownAfterDrain, long notSubmitted, long unresolvedAtSnapshot, Double problemOutcomeRate) { }
  public static RequestOutcomeSummaryV2 unavailable(String reason) {
    return new RequestOutcomeSummaryV2(false, false, true, false, null, null, null, List.of(reason));
  }
}
