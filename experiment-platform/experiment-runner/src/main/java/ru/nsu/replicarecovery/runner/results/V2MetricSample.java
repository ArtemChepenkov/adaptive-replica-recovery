package ru.nsu.replicarecovery.runner.results;

import ru.nsu.replicarecovery.model.ControlStatusV2;
import ru.nsu.replicarecovery.model.ObservationSnapshotV2;

/** Raw UTC values and signed/unknown control facts retain their independent Runner monotonic sample time. */
public record V2MetricSample(int schemaVersion, long runnerElapsedNanos, ExperimentMetricRow row,
    ControlStatusV2 controlStatus, ObservationSnapshotV2 observation, Long sourceAgeNanos) {
  public V2MetricSample(int schemaVersion, long runnerElapsedNanos, ExperimentMetricRow row, ControlStatusV2 status) {
    this(schemaVersion, runnerElapsedNanos, row, status, null, null);
  }
  public V2MetricSample {
    if (schemaVersion != 2 || runnerElapsedNanos < 0 || row == null
        || (observation == null) != (sourceAgeNanos == null) || sourceAgeNanos != null && sourceAgeNanos < 0) {
      throw new IllegalArgumentException("V2 metric requires schema2, non-negative elapsed time and a raw row");
    }
  }
}
