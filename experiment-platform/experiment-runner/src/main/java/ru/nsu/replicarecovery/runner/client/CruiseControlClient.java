package ru.nsu.replicarecovery.runner.client;

import ru.nsu.replicarecovery.model.ExperimentSpec;

public interface CruiseControlClient {
  String startRecovery(ExperimentSpec spec);
  default String startRecovery(ExperimentSpec spec, Runnable beforeOperationRequest) {
    beforeOperationRequest.run();
    return startRecovery(spec);
  }
  default void verifyNoRecoveryControl() {
    throw new UnsupportedOperationException("no-recovery control requires verified disabled self-healing and idle executor");
  }
  RecoveryControlStatus status();
  default RecoveryControlStatus observeBeforeRecovery(ExperimentSpec spec) { return null; }
  void stopRecovery();
  default void restoreRecoverySettings() { }
}
