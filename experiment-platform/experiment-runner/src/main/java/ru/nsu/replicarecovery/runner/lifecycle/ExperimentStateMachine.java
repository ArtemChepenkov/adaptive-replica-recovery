package ru.nsu.replicarecovery.runner.lifecycle;

import java.util.Map;
import java.util.Set;
import ru.nsu.replicarecovery.model.ExperimentState;
import static ru.nsu.replicarecovery.model.ExperimentState.*;

public final class ExperimentStateMachine {
  public enum MeasurementStage { PREPARING, WARMING_UP, FAULT_CONFIRMED, RECOVERY_REQUESTED, MEASURING, H_END, COHORT_DRAIN, CLEANUP, TERMINAL }
  public MeasurementStage measurementTransition(MeasurementStage from, MeasurementStage to) {
    boolean allowed = from == null ? to == MeasurementStage.PREPARING : switch (from) {
      case PREPARING -> to == MeasurementStage.WARMING_UP || to == MeasurementStage.CLEANUP;
      case WARMING_UP -> to == MeasurementStage.FAULT_CONFIRMED || to == MeasurementStage.CLEANUP;
      case FAULT_CONFIRMED -> to == MeasurementStage.RECOVERY_REQUESTED || to == MeasurementStage.MEASURING
          || to == MeasurementStage.H_END || to == MeasurementStage.CLEANUP;
      case RECOVERY_REQUESTED -> to == MeasurementStage.MEASURING || to == MeasurementStage.H_END || to == MeasurementStage.CLEANUP;
      case MEASURING -> to == MeasurementStage.H_END || to == MeasurementStage.CLEANUP;
      case H_END -> to == MeasurementStage.COHORT_DRAIN || to == MeasurementStage.CLEANUP;
      case COHORT_DRAIN -> to == MeasurementStage.CLEANUP;
      case CLEANUP -> to == MeasurementStage.TERMINAL;
      case TERMINAL -> false;
    };
    if (!allowed) throw new IllegalArgumentException("Invalid V2 measurement stage: " + from + " -> " + to);
    return to;
  }
  private static final Map<ExperimentState, Set<ExperimentState>> TRANSITIONS = Map.of(
      CREATED, Set.of(VALIDATING, STOPPING, CLEANING_UP),
      VALIDATING, Set.of(PREPARING, STOPPING, CLEANING_UP),
      PREPARING, Set.of(WARMING_UP, STOPPING, CLEANING_UP),
      WARMING_UP, Set.of(RUNNING, STOPPING, CLEANING_UP),
      RUNNING, Set.of(STOPPING, CLEANING_UP),
      STOPPING, Set.of(CLEANING_UP),
      CLEANING_UP, Set.of(COMPLETED, FAILED, CANCELLED));

  public ExperimentState transition(ExperimentState from, ExperimentState to) {
    if (from == null || to == null || !TRANSITIONS.getOrDefault(from, Set.of()).contains(to)) {
      throw new IllegalArgumentException("Invalid experiment transition: " + from + " -> " + to);
    }
    return to;
  }
}
