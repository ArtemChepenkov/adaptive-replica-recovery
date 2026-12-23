package ru.nsu.replicarecovery.runner.client;

import ru.nsu.replicarecovery.model.ExperimentSpec;
import ru.nsu.replicarecovery.model.LoadMetricsSnapshot;
import ru.nsu.replicarecovery.model.ObservationSnapshotV2;
import ru.nsu.replicarecovery.model.SourceMarkerV2;

public interface LoadGeneratorClient {
  LoadStatus start(ExperimentSpec spec);
  LoadMetricsSnapshot metrics();
  default ObservationSnapshotV2 observationsV2() {
    throw new IllegalArgumentException("Load Generator must provide metrics schemaVersion 2");
  }
  LoadStatus status();
  LoadStatus stop();
  default SourceMarkerV2 activatePhases(String activationId) {
    throw new UnsupportedOperationException("source phase activation requires schemaVersion 2");
  }
  default SourceMarkerV2 captureMeasurementMarker(String markerId, SourceMarkerV2.Kind kind) {
    throw new UnsupportedOperationException("source measurement markers require schemaVersion 2");
  }

  record LoadStatus(String state, String runId, boolean cleanupComplete,
      long outstandingRequests, String error) { }
}
