package ru.nsu.replicarecovery.runner.client;

import ru.nsu.replicarecovery.model.ExperimentSpec;

public interface CruiseControlClient {
  String startRecovery(ExperimentSpec spec);
  RecoveryControlStatus status();
  default RecoveryControlStatus observeBeforeRecovery(ExperimentSpec spec) { return null; }
  void stopRecovery();
  default void restoreRecoverySettings() { }
}
