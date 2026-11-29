package ru.nsu.replicarecovery.load.web;

import ru.nsu.replicarecovery.load.core.LoadCommand;
import ru.nsu.replicarecovery.model.ExperimentSpecValidator;
import ru.nsu.replicarecovery.model.LoadSpec;
import ru.nsu.replicarecovery.model.MeasurementSpec;
import ru.nsu.replicarecovery.model.RecoverySpec;
import ru.nsu.replicarecovery.model.SloSpec;

public record LoadStartRequest(LoadSpec load, SloSpec slo, RecoverySpec recovery, long seed,
    MeasurementSpec measurement) {
  public LoadStartRequest(LoadSpec load, SloSpec slo, RecoverySpec recovery, long seed) {
    this(load, slo, recovery, seed, null);
  }

  public void validate() {
    ExperimentSpecValidator.validateLoad(load);
    ExperimentSpecValidator.validateSlo(slo);
    ExperimentSpecValidator.validateRecovery(recovery);
    new LoadCommand(load, seed);
    if (recovery.control() != null) {
      (measurement == null ? MeasurementSpec.pilotDefaults() : measurement).validate();
    } else if (measurement != null) {
      throw new IllegalArgumentException("measurement requires recovery.control");
    }
    if (recovery.control() == null && recovery.metricsWindow().toMillis() <= 0) {
      throw new IllegalArgumentException("metricsWindow must be at least one millisecond");
    }
  }
}
