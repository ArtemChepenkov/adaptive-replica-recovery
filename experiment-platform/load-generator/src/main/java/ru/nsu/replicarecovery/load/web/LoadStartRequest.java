package ru.nsu.replicarecovery.load.web;

import ru.nsu.replicarecovery.load.core.LoadCommand;
import ru.nsu.replicarecovery.model.ExperimentSpecValidator;
import ru.nsu.replicarecovery.model.LoadSpec;
import ru.nsu.replicarecovery.model.MeasurementSpec;
import ru.nsu.replicarecovery.model.RecoverySpec;
import ru.nsu.replicarecovery.model.SloSpec;
import java.time.Duration;

public record LoadStartRequest(LoadSpec load, SloSpec slo, RecoverySpec recovery, long seed,
    MeasurementSpec measurement, Duration maxRunDuration) {
  public LoadStartRequest(LoadSpec load, SloSpec slo, RecoverySpec recovery, long seed, MeasurementSpec measurement) {
    this(load, slo, recovery, seed, measurement, null);
  }
  public LoadStartRequest(LoadSpec load, SloSpec slo, RecoverySpec recovery, long seed) {
    this(load, slo, recovery, seed, null, null);
  }

  public void validate() {
    ExperimentSpecValidator.validateLoad(load);
    ExperimentSpecValidator.validateSlo(slo);
    ExperimentSpecValidator.validateRecovery(recovery);
    new LoadCommand(load, seed);
    if (recovery.control() != null) {
      (measurement == null ? MeasurementSpec.pilotDefaults() : measurement).validate();
      if (maxRunDuration != null) {
        if (maxRunDuration.isZero() || maxRunDuration.isNegative()) throw new IllegalArgumentException("maxRunDuration must be positive");
        try { maxRunDuration.toNanos(); }
        catch (ArithmeticException exception) { throw new IllegalArgumentException("maxRunDuration exceeds monotonic range", exception); }
      }
    } else if (measurement != null) {
      throw new IllegalArgumentException("measurement requires recovery.control");
    }
    if (recovery.control() == null && maxRunDuration != null) throw new IllegalArgumentException("maxRunDuration requires schemaVersion 2");
    if (recovery.control() == null && recovery.metricsWindow().toMillis() <= 0) {
      throw new IllegalArgumentException("metricsWindow must be at least one millisecond");
    }
  }
}
