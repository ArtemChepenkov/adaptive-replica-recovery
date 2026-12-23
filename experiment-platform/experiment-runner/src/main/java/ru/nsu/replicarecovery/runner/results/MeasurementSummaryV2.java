package ru.nsu.replicarecovery.runner.results;

import java.util.List;
import ru.nsu.replicarecovery.runner.lifecycle.MeasurementTimeline;

/** Coverage of the fixed horizon is separate from coverage supplied by usable trace samples. */
public record MeasurementSummaryV2(int schemaVersion, String experimentId, double horizonSeconds,
    double coveredDurationSeconds, double missingDurationSeconds, double sampleCoverageSeconds,
    double missingSampleSeconds, boolean lifecycleComplete, boolean sloDataComplete,
    Double totalDurationSeconds, MeasurementTimeline.Snapshot timeline,
    String aggregation, String requestCohortAggregation, List<String> qualityFlags,
    Double violationSeconds, Double latencyAreaMsSeconds, double knownSloSeconds, double missingLatencySeconds,
    RequestOutcomeSummaryV2 requestOutcomes) {
  public MeasurementSummaryV2(int schemaVersion, String experimentId, double horizonSeconds,
      double coveredDurationSeconds, double missingDurationSeconds, double sampleCoverageSeconds,
      double missingSampleSeconds, boolean lifecycleComplete, boolean sloDataComplete,
      Double totalDurationSeconds, MeasurementTimeline.Snapshot timeline,
      String aggregation, String requestCohortAggregation, List<String> qualityFlags) {
    this(schemaVersion, experimentId, horizonSeconds, coveredDurationSeconds, missingDurationSeconds,
        sampleCoverageSeconds, missingSampleSeconds, lifecycleComplete, sloDataComplete, totalDurationSeconds,
        timeline, aggregation, requestCohortAggregation, qualityFlags, null, null, 0, horizonSeconds, null);
  }
  public MeasurementSummaryV2 { qualityFlags = List.copyOf(qualityFlags); }
}
