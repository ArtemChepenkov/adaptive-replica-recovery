package ru.nsu.replicarecovery.model;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import org.junit.jupiter.api.Test;

class RecoveryControlSpecTest {
  private static final long MIB = 1024L * 1024;
  private final RecoveryControlSpec defaults =
      RecoveryControlSpec.pilotDefaults(RecoveryControlSpec.Mode.COORDINATED);

  @Test
  void materializesTheFrozenInitialPilotProfile() {
    assertThat(defaults.throttle()).isEqualTo(new RecoveryControlSpec.Throttle(
        MIB, MIB, 4 * MIB, MIB, MIB, 2, .7, 2 * MIB, 2 * MIB));
    assertThat(defaults.concurrency()).isEqualTo(new RecoveryControlSpec.Concurrency(
        2, 1, 6, 1, Duration.ofSeconds(15), Duration.ofSeconds(15), 3, .1, .2, .9, 2));
    assertThat(defaults.observation()).isEqualTo(new RecoveryControlSpec.Observation(
        Duration.ofSeconds(2), Duration.ofSeconds(2), Duration.ofSeconds(15),
        100, 20, Duration.ofSeconds(6), 64, 8));
    assertThat(defaults.reaction()).isEqualTo(new RecoveryControlSpec.Reaction(
        .85, 2, Duration.ofSeconds(4), Duration.ofSeconds(20), 1.25, 2, 3, 20, 3,
        Duration.ofSeconds(4), Duration.ofSeconds(4), true, true));
    assertThat(defaults.progress()).isEqualTo(new RecoveryControlSpec.Progress(MIB, Duration.ofSeconds(20)));
    assertThatCode(() -> defaults.validate(6)).doesNotThrowAnyException();
  }

  @Test
  void initialConcurrencyCannotExceedHardLimit() {
    assertThatThrownBy(() -> defaults.validate(1))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("recovery.control.concurrency");
  }

  @Test
  void rejectsMissingGroupsAndMode() {
    assertThatThrownBy(() -> new RecoveryControlSpec(null, defaults.throttle(), defaults.concurrency(),
        defaults.observation(), defaults.reaction(), defaults.progress()).validate(6))
        .hasMessageContaining("recovery.control.mode");
    assertThatThrownBy(() -> new RecoveryControlSpec(defaults.mode(), null, defaults.concurrency(),
        defaults.observation(), defaults.reaction(), defaults.progress()).validate(6))
        .hasMessageContaining("recovery.control.throttle");
  }

  @Test
  void rejectsZeroMinimumAndUnorderedThrottleBounds() {
    assertThatThrownBy(() -> withThrottle(new RecoveryControlSpec.Throttle(
        MIB, 0, 4 * MIB, MIB, MIB, 2, .7, MIB, MIB)).validate(6))
        .hasMessageContaining("recovery.control.throttle.minBytesPerSecond");
    assertThatThrownBy(() -> withThrottle(new RecoveryControlSpec.Throttle(
        5 * MIB, MIB, 4 * MIB, MIB, MIB, 2, .7, MIB, MIB)).validate(6))
        .hasMessageContaining("recovery.control.throttle.initialBytesPerSecond");
    assertThatThrownBy(() -> withThrottle(new RecoveryControlSpec.Throttle(
        MIB, MIB, 4 * MIB, 5 * MIB, MIB, 2, .7, MIB, MIB)).validate(6))
        .hasMessageContaining("recovery.control.throttle.fallbackBytesPerSecond");
  }

  @Test
  void rejectsNonFiniteFactorsAndUnboundedProbeRatios() {
    for (double value : new double[] {Double.NaN, Double.POSITIVE_INFINITY, 0, 1}) {
      assertThatThrownBy(() -> withThrottle(new RecoveryControlSpec.Throttle(
          MIB, MIB, 4 * MIB, MIB, MIB, 2, value, MIB, MIB)).validate(6))
          .hasMessageContaining("recovery.control.throttle.decreaseFactor");
    }
    assertThatThrownBy(() -> withConcurrency(new RecoveryControlSpec.Concurrency(
        2, 1, 6, 1, Duration.ofSeconds(15), Duration.ofSeconds(15),
        3, .1, Double.POSITIVE_INFINITY, .9, 2)).validate(6))
        .hasMessageContaining("recovery.control.concurrency.maxOfferedRpsChangeRatio");
  }

  @Test
  void rateOnlyHasFixedConcurrencyIncludingTheStaleFallback() {
    var fixed = RecoveryControlSpec.pilotDefaults(RecoveryControlSpec.Mode.COORDINATED_RATE_ONLY);
    assertThat(fixed.concurrency().min()).isEqualTo(fixed.concurrency().initial());
    assertThat(fixed.concurrency().max()).isEqualTo(fixed.concurrency().initial());
    assertThatCode(() -> fixed.validate(6)).doesNotThrowAnyException();
    assertThatThrownBy(() -> new RecoveryControlSpec(fixed.mode(), fixed.throttle(), defaults.concurrency(),
        fixed.observation(), fixed.reaction(), fixed.progress()).validate(6))
        .hasMessageContaining("recovery.control.concurrency");
  }

  @Test
  void rejectsProbeWithoutEnoughSamplesAndNonUnitConcurrencyStep() {
    assertThatThrownBy(() -> withConcurrency(new RecoveryControlSpec.Concurrency(
        2, 1, 6, 1, Duration.ofSeconds(15), Duration.ofSeconds(15), 2, .1, .2, .9, 2)).validate(6))
        .hasMessageContaining("recovery.control.concurrency.minProgressSamples");
    assertThatThrownBy(() -> withConcurrency(new RecoveryControlSpec.Concurrency(
        2, 1, 6, 2, Duration.ofSeconds(15), Duration.ofSeconds(15), 3, .1, .2, .9, 2)).validate(6))
        .hasMessageContaining("recovery.control.concurrency.step");
  }

  @Test
  void rejectsInvalidObservationDurationsAndInsufficientRetention() {
    assertThatThrownBy(() -> withObservation(new RecoveryControlSpec.Observation(
        Duration.ZERO, Duration.ofSeconds(2), Duration.ofSeconds(15), 100, 20,
        Duration.ofSeconds(6), 64, 8)).validate(6))
        .hasMessageContaining("recovery.control.observation.fastPeriod");
    assertThatThrownBy(() -> withObservation(new RecoveryControlSpec.Observation(
        Duration.ofSeconds(2), Duration.ofSeconds(2), Duration.ofSeconds(15), 100, 20,
        Duration.ofSeconds(6), 7, 8)).validate(6))
        .hasMessageContaining("recovery.control.observation.maxRetainedEpochs");
    assertThatThrownBy(() -> withObservation(new RecoveryControlSpec.Observation(
        Duration.ofSeconds(Long.MAX_VALUE), Duration.ofSeconds(2), Duration.ofSeconds(15), 100, 20,
        Duration.ofSeconds(6), 64, 8)).validate(6))
        .hasMessageContaining("recovery.control.observation.fastPeriod");
  }

  @Test
  void rejectsEwmaWithoutDistinctTimeScales() {
    var r = defaults.reaction();
    var equalEwma = new RecoveryControlSpec.Reaction(r.healthyRatio(), r.healthyEpochs(),
        r.longEwma(), r.longEwma(), r.trendRatio(), r.trendEpochs(), r.earlyErrorCount(),
        r.minErrorEpochCompletions(), r.newlyOverdueCount(), r.settleTime(), r.minIncreaseInterval(), true, true);
    assertThatThrownBy(() -> new RecoveryControlSpec(defaults.mode(), defaults.throttle(),
        defaults.concurrency(), defaults.observation(), equalEwma, defaults.progress()).validate(6))
        .hasMessageContaining("recovery.control.reaction.shortEwma");
  }

  @Test
  void validatesMeasurementHorizonAndBoundedDrain() {
    var measurement = MeasurementSpec.pilotDefaults();
    assertThat(measurement.horizon()).isEqualTo(Duration.ofMinutes(15));
    assertThat(measurement.cohortDrainTimeout()).isEqualTo(Duration.ofSeconds(30));
    assertThat(measurement.phaseAnchor()).isEqualTo(MeasurementSpec.PhaseAnchor.RECOVERY_STARTED);
    assertThatCode(measurement::validate).doesNotThrowAnyException();
    assertThatThrownBy(() -> new MeasurementSpec(Duration.ZERO, Duration.ofSeconds(30),
        MeasurementSpec.PhaseAnchor.RECOVERY_STARTED, false).validate())
        .hasMessageContaining("measurement.horizon");
    assertThatThrownBy(() -> new MeasurementSpec(Duration.ofMinutes(15), Duration.ofSeconds(31),
        MeasurementSpec.PhaseAnchor.RECOVERY_STARTED, false).validate())
        .hasMessageContaining("measurement.cohortDrainTimeout");
  }

  private RecoveryControlSpec withThrottle(RecoveryControlSpec.Throttle throttle) {
    return new RecoveryControlSpec(defaults.mode(), throttle, defaults.concurrency(),
        defaults.observation(), defaults.reaction(), defaults.progress());
  }

  private RecoveryControlSpec withConcurrency(RecoveryControlSpec.Concurrency concurrency) {
    return new RecoveryControlSpec(defaults.mode(), defaults.throttle(), concurrency,
        defaults.observation(), defaults.reaction(), defaults.progress());
  }

  private RecoveryControlSpec withObservation(RecoveryControlSpec.Observation observation) {
    return new RecoveryControlSpec(defaults.mode(), defaults.throttle(), defaults.concurrency(),
        observation, defaults.reaction(), defaults.progress());
  }
}
