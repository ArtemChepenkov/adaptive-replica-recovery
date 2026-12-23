package ru.nsu.replicarecovery.runner.results;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import ru.nsu.replicarecovery.model.ExperimentSpec;
import ru.nsu.replicarecovery.model.ExperimentState;
import ru.nsu.replicarecovery.model.ControlStatusV2;
import ru.nsu.replicarecovery.model.ObservationSnapshotV2;
import ru.nsu.replicarecovery.runner.domain.ExperimentOutcome;
import ru.nsu.replicarecovery.runner.domain.ExperimentRecord;
import ru.nsu.replicarecovery.runner.lab.CleanupResult;
import ru.nsu.replicarecovery.runner.lifecycle.MeasurementTimeline;

public interface ExperimentResultStore {
  ExperimentRecord create(String id, ExperimentSpec spec);
  default ExperimentRecord create(ExperimentSpec spec) {
    return create(UUID.randomUUID().toString(), spec);
  }
  ExperimentRecord get(String id);
  List<ExperimentRecord> list();
  ExperimentRecord transition(String id, ExperimentState next);
  ExperimentRecord planOutcome(String id, ExperimentOutcome outcome, String reason);
  ExperimentRecord recordTimings(String id, Instant faultAt, Instant recoveryStartedAt);
  ExperimentRecord recordRecoveryFinished(String id, Instant finishedAt);
  void appendMetric(String id, ExperimentMetricRow row);
  default void recordMeasurementTimeline(String id, MeasurementTimeline.Snapshot timeline) {
    throw new UnsupportedOperationException("V2 measurement timeline persistence is not supported");
  }
  default void appendMeasurementMarker(String id, Map<String, ?> exchange) {
    throw new UnsupportedOperationException("V2 measurement marker persistence is not supported");
  }
  default void appendMetricV2(String id, ExperimentMetricRow row, long runnerElapsedNanos) {
    appendMetricV2(id, row, runnerElapsedNanos, null);
  }
  default void appendMetricV2(String id, ExperimentMetricRow row, long runnerElapsedNanos, ControlStatusV2 controlStatus) {
    throw new UnsupportedOperationException("V2 metric persistence is not supported");
  }
  default void appendMetricV2(String id, ExperimentMetricRow row, long elapsed, ControlStatusV2 status,
      ObservationSnapshotV2 observation, Long sourceAgeNanos) {
    appendMetricV2(id, row, elapsed, status);
  }
  default List<V2MetricSample> metricsV2(String id) { return List.of(); }
  default MeasurementSummaryV2 measurementSummary(String id) { return null; }
  void appendDecision(String id, Map<String, ?> decision);
  default void recordControlSource(String id, ObservationSnapshotV2 source, Map<String, String> softwareRevisions) {
    throw new UnsupportedOperationException("V2 control source persistence is not supported");
  }
  default void appendAction(String id, ControlStatusV2.Action action) {
    throw new UnsupportedOperationException("V2 action persistence is not supported");
  }
  default void appendObservation(String id, ObservationSnapshotV2 observation) {
    throw new UnsupportedOperationException("V2 observation persistence is not supported");
  }
  default void appendEffect(String id, String executionId, ControlStatusV2.Effect effect) {
    throw new UnsupportedOperationException("V2 effect persistence is not supported");
  }
  default void recordFinalControlStatus(String id, String expectedExecutionId, ControlStatusV2 status) {
    throw new UnsupportedOperationException("V2 final control status persistence is not supported");
  }
  void appendEvent(String id, String source, String severity, String message);
  List<ExperimentMetricRow> metrics(String id);
  List<Map<String, Object>> events(String id);
  List<Map<String, Object>> decisions(String id);
  ExperimentSummary summary(String id);
  ExperimentSummary finish(String id, CleanupResult cleanup);
}
