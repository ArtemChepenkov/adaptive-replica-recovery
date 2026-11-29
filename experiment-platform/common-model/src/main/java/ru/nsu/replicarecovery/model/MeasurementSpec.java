package ru.nsu.replicarecovery.model;

import java.time.Duration;

/** Version-two measurement horizon; recovery completion does not shorten this interval. */
public record MeasurementSpec(
    Duration horizon,
    Duration cohortDrainTimeout,
    PhaseAnchor phaseAnchor,
    boolean noRecoveryControl) {
  public enum PhaseAnchor { RECOVERY_STARTED }

  public static MeasurementSpec pilotDefaults() {
    return new MeasurementSpec(Duration.ofMinutes(15), Duration.ofSeconds(30), PhaseAnchor.RECOVERY_STARTED, false);
  }

  public void validate() {
    RecoveryControlSpec.positiveDuration(horizon, "measurement.horizon");
    RecoveryControlSpec.positiveDuration(cohortDrainTimeout, "measurement.cohortDrainTimeout");
    if (cohortDrainTimeout.compareTo(Duration.ofSeconds(30)) > 0) {
      throw new IllegalArgumentException("measurement.cohortDrainTimeout must not exceed the 30 second producer delivery timeout");
    }
    if (phaseAnchor == null) {
      throw new IllegalArgumentException("measurement.phaseAnchor is required");
    }
  }
}
