package ru.nsu.replicarecovery.model;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

class ExperimentSpecValidatorTest {
  private final ExperimentSpecValidator validator = new ExperimentSpecValidator();

  @Test
  void acceptsValidSpec() {
    assertThatCode(() -> validator.validate(Fixtures.validSpec())).doesNotThrowAnyException();
  }

  @Test
  void rejectsUnknownSchemaVersion() {
    ExperimentSpec spec = Fixtures.validSpecWithSchemaVersion(3);

    assertThatThrownBy(() -> validator.validate(spec))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Unsupported schemaVersion: 3");
  }

  @Test
  void schemaTwoRequiresExplicitControlAndMeasurement() {
    assertThatThrownBy(() -> validator.validate(Fixtures.validSpecWithSchemaVersion(2)))
        .hasMessageContaining("recovery.control");
    var legacy = Fixtures.validSpec();
    var recovery = controlledRecovery(RecoveryControlSpec.pilotDefaults(RecoveryControlSpec.Mode.COORDINATED), null);
    var noMeasurement = new ExperimentSpec(2, legacy.name(), legacy.timeout(), legacy.seed(),
        legacy.slo(), legacy.load(), recovery, legacy.resources(), legacy.fault());
    assertThatThrownBy(() -> validator.validate(noMeasurement)).hasMessageContaining("measurement");
  }

  @Test
  void schemaOneRejectsNewControlInsteadOfSilentlyChangingItsAlgorithm() {
    var legacy = Fixtures.validSpec();
    var recovery = controlledRecovery(RecoveryControlSpec.pilotDefaults(RecoveryControlSpec.Mode.COORDINATED), null);
    var incompatible = new ExperimentSpec(1, legacy.name(), legacy.timeout(), legacy.seed(),
        legacy.slo(), legacy.load(), recovery, legacy.resources(), legacy.fault());
    assertThatThrownBy(() -> validator.validate(incompatible)).hasMessageContaining("recovery.control");
    var incompatibleMeasurement = new ExperimentSpec(1, legacy.name(), legacy.timeout(), legacy.seed(),
        legacy.slo(), legacy.load(), legacy.recovery(), legacy.resources(), legacy.fault(), MeasurementSpec.pilotDefaults());
    assertThatThrownBy(() -> validator.validate(incompatibleMeasurement)).hasMessageContaining("measurement");
  }

  @Test
  void schemaTwoUsesAuthoritativeByteSettingsInsteadOfLegacyRatePlaceholders() {
    var legacy = Fixtures.validSpec();
    var recovery = controlledRecovery(RecoveryControlSpec.pilotDefaults(RecoveryControlSpec.Mode.COORDINATED), null);
    var spec = new ExperimentSpec(2, legacy.name(), legacy.timeout(), legacy.seed(), legacy.slo(),
        legacy.load(), recovery, legacy.resources(), legacy.fault(), MeasurementSpec.pilotDefaults());
    assertThatCode(() -> validator.validate(spec)).doesNotThrowAnyException();
  }

  @Test
  void schemaTwoHonorsTheConfiguredGlobalHardCap() {
    var execution = new RecoveryExecutionSpec(RecoveryExecutionSpec.Operation.REBALANCE,
        null, null, 2, 1, null, null, null);
    var recovery = controlledRecovery(RecoveryControlSpec.pilotDefaults(RecoveryControlSpec.Mode.COORDINATED), execution);
    assertThatThrownBy(() -> ExperimentSpecValidator.validateRecovery(recovery))
        .hasMessageContaining("recovery.control.concurrency");
  }

  @Test
  void rejectsThrottleOutsideBounds() {
    ExperimentSpec spec = Fixtures.validSpecWithInitialThrottleMiBps(101);

    assertThatThrownBy(() -> validator.validate(spec))
        .hasMessage(
            "initialThrottleMiBps must be between minThrottleMiBps and maxThrottleMiBps");
  }

  @Test
  void rejectsBlankName() {
    ExperimentSpec valid = Fixtures.validSpec();
    ExperimentSpec spec = Fixtures.spec(
        1, " ", valid.timeout(), valid.slo(), valid.load(), valid.recovery(),
        valid.resources(), valid.fault());

    assertThatThrownBy(() -> validator.validate(spec)).hasMessage("name must not be blank");
  }

  @Test
  void rejectsInvalidLoadSegment() {
    ExperimentSpec valid = Fixtures.validSpec();
    LoadSpec load = new LoadSpec(
        LoadMode.CONSTANT, 0, List.of(new LoadSegment(Duration.ZERO, 0)));
    ExperimentSpec spec = Fixtures.spec(
        1, valid.name(), valid.timeout(), valid.slo(), load, valid.recovery(),
        valid.resources(), valid.fault());

    assertThatThrownBy(() -> validator.validate(spec))
        .hasMessage("messageSizeBytes must be positive");
  }

  @Test
  void rejectsNonFiniteSloThresholds() {
    assertThatThrownBy(() -> ExperimentSpecValidator.validateSlo(
        new SloSpec(Double.POSITIVE_INFINITY, 0.01, Duration.ofMinutes(1), 100)))
        .hasMessageContaining("produceP99Ms");
    assertThatThrownBy(() -> ExperimentSpecValidator.validateSlo(
        new SloSpec(100, 0.01, Duration.ofMinutes(1), Double.POSITIVE_INFINITY)))
        .hasMessageContaining("maxViolationAreaMsSeconds");
  }

  @Test
  void rejectsInvalidSlo() {
    ExperimentSpec valid = Fixtures.validSpec();
    SloSpec slo = new SloSpec(0, 1.1, Duration.ZERO, -1);
    ExperimentSpec spec = Fixtures.spec(
        1, valid.name(), valid.timeout(), slo, valid.load(), valid.recovery(),
        valid.resources(), valid.fault());

    assertThatThrownBy(() -> validator.validate(spec))
        .hasMessage("produceP99Ms must be positive");
  }

  @Test
  void rejectsUnorderedResourceSchedule() {
    ExperimentSpec valid = Fixtures.validSpec();
    ResourceSpec resources = new ResourceSpec(
        "normal",
        List.of(
            new ResourceProfileChange(Duration.ofSeconds(20), "limited"),
            new ResourceProfileChange(Duration.ofSeconds(10), "normal")));
    ExperimentSpec spec = Fixtures.spec(
        1, valid.name(), valid.timeout(), valid.slo(), valid.load(), valid.recovery(),
        resources, valid.fault());

    assertThatThrownBy(() -> validator.validate(spec))
        .hasMessage("resource schedule must be ordered by non-negative offset");
  }

  @Test
  void rejectsSafeFallbackOutsideThrottleBounds() {
    ExperimentSpec valid = Fixtures.validSpec();
    RecoverySpec recovery = new RecoverySpec(
        "AIMD", true, true, 20, 1, 100, 5, 20, 0.7,
        Duration.ofSeconds(10), Duration.ofSeconds(60), Duration.ofSeconds(30),
        101, 0.85, 2, 100, Duration.ofSeconds(20), 5, 1, 3, 3, 3);
    ExperimentSpec spec = Fixtures.spec(
        1, valid.name(), valid.timeout(), valid.slo(), valid.load(), recovery,
        valid.resources(), valid.fault());

    assertThatThrownBy(() -> validator.validate(spec))
        .hasMessage("safeFallbackThrottleMiBps must be between minThrottleMiBps and maxThrottleMiBps");
  }

  private static RecoverySpec controlledRecovery(RecoveryControlSpec control, RecoveryExecutionSpec execution) {
    return new RecoverySpec(null, false, true, 0, 0, 0, 0, 0, 0,
        null, null, null, 0, 0, 0, 0, null, 0, 0, 0, 3, 3, execution, control);
  }
}

