package ru.nsu.replicarecovery.runner.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import ru.nsu.replicarecovery.model.RecoveryControlSpec;

class CoordinatedSpecLoaderTest {
  private final ExperimentSpecLoader loader = new ExperimentSpecLoader();

  @Test void normalizesPilotSettingsWithoutEnablingLegacyAimd() {
    var spec = loader.load(yaml());
    assertThat(spec.schemaVersion()).isEqualTo(2);
    assertThat(spec.recovery().control())
        .isEqualTo(RecoveryControlSpec.pilotDefaults(RecoveryControlSpec.Mode.COORDINATED));
    assertThat(spec.recovery().adaptiveThrottleEnabled()).isFalse();
    assertThat(spec.recovery().riskOrderingEnabled()).isFalse();
    assertThat(spec.measurement().horizon()).isEqualTo(Duration.ofMinutes(15));
    assertThat(spec.measurement().cohortDrainTimeout()).isEqualTo(Duration.ofSeconds(30));
  }

  @ParameterizedTest @EnumSource(RecoveryControlSpec.Mode.class)
  void acceptsEachExplicitMode(RecoveryControlSpec.Mode mode) {
    var spec = loader.load(yaml().replace("mode: COORDINATED", "mode: " + mode));
    assertThat(spec.recovery().control().mode()).isEqualTo(mode);
    assertThat(spec.recovery().adaptiveThrottleEnabled())
        .isEqualTo(mode == RecoveryControlSpec.Mode.LEGACY_AIMD);
  }

  @Test void rateOnlyDefaultsFollowItsExplicitFixedConcurrency() {
    var control = loader.load(yaml().replace("mode: COORDINATED", "mode: COORDINATED_RATE_ONLY")
        .replace("concurrency: {}", "concurrency: { initial: 4 }")).recovery().control();
    assertThat(control.concurrency().initial()).isEqualTo(4);
    assertThat(control.concurrency().min()).isEqualTo(4);
    assertThat(control.concurrency().max()).isEqualTo(4);
    assertThatThrownBy(() -> loader.load(yaml()
        .replace("mode: COORDINATED", "mode: COORDINATED_RATE_ONLY")
        .replace("concurrency: {}", "concurrency: { initial: 4, min: 1 }")))
        .hasMessageContaining("recovery.control.concurrency");
  }

  @Test void byteRateIsNotRoundedIntoTheAuthoritativeControl() {
    var spec = loader.load(yaml().replace("throttle: {}",
        "throttle: { initialBytesPerSecond: 1500000 }"));
    assertThat(spec.recovery().control().throttle().initialBytesPerSecond()).isEqualTo(1500000);
  }

  @Test void rejectsAnExplicitContradictoryLegacyField() {
    assertThatThrownBy(() -> loader.load(yaml().replace("riskOrderingEnabled: false",
        "riskOrderingEnabled: false\n  initialThrottleMiBps: 4")))
        .hasMessageContaining("recovery.initialThrottleMiBps");
  }

  @Test void acceptsAnEquivalentIntegerLegacyValueWithoutCoercingStringsOrFractions() {
    var input = yaml().replace("riskOrderingEnabled: false",
        "riskOrderingEnabled: false\n  initialThrottleMiBps: 1");
    assertThat(loader.load(input).recovery().initialThrottleMiBps()).isEqualTo(1);
    for (String invalid : new String[] {"\"1\"", "1.0"}) {
      assertThatThrownBy(() -> loader.load(input.replace("initialThrottleMiBps: 1",
          "initialThrottleMiBps: " + invalid))).hasMessageContaining("recovery.initialThrottleMiBps");
    }
  }

  @Test void normalizedConfigurationCanBeReadAgain() throws Exception {
    var spec = loader.load(yaml());
    var json = new ObjectMapper().findAndRegisterModules()
        .disable(SerializationFeature.WRITE_DURATIONS_AS_TIMESTAMPS);
    assertThat(loader.load(json.writeValueAsString(spec))).isEqualTo(spec);
  }

  @Test void completeNormalizedFixtureRemainsStable() throws Exception {
    try (var input = getClass().getResourceAsStream("/coordinated-v2/normalized.json")) {
      assertThat(input).isNotNull();
      String document = new String(input.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
      var json = new ObjectMapper().findAndRegisterModules()
          .disable(SerializationFeature.WRITE_DURATIONS_AS_TIMESTAMPS);
      var expected = json.readTree(document);
      ((com.fasterxml.jackson.databind.node.ObjectNode) expected.path("load"))
          .put("clientId", "replica-recovery-v2");
      ((com.fasterxml.jackson.databind.node.ObjectNode) expected.path("load")).putNull("topic");
      ((com.fasterxml.jackson.databind.node.ObjectNode) expected.path("load")).putNull("targetPartitions");
      assertThat(json.readTree(json.writeValueAsString(loader.load(document))))
          .isEqualTo(expected);
    }
  }

  @Test void legacyModeRetainsItsOldTimingDefaults() {
    var recovery = loader.load(yaml().replace("mode: COORDINATED", "mode: LEGACY_AIMD")).recovery();
    assertThat(recovery.controlInterval()).isEqualTo(Duration.ofSeconds(10));
    assertThat(recovery.metricsWindow()).isEqualTo(Duration.ofSeconds(60));
    assertThat(recovery.cooldown()).isEqualTo(Duration.ofSeconds(20));
    assertThat(recovery.control().observation().fastPeriod()).isEqualTo(recovery.controlInterval());
    assertThat(recovery.control().observation().sloWindow()).isEqualTo(recovery.metricsWindow());
    assertThat(recovery.control().reaction().minIncreaseInterval()).isEqualTo(recovery.cooldown());
  }

  @Test void legacyModeDoesNotIgnoreItsExplicitRateParameters() {
    var recovery = loader.load(yaml().replace("mode: COORDINATED", "mode: LEGACY_AIMD")
        .replace("throttle: {}", "throttle: { decreaseFactor: 0.5, additiveStepBytesPerSecond: 2097152, "
            + "maxIncreaseStepBytesPerSecond: 3145728, maxDecreaseStepBytesPerSecond: 3145728 }")).recovery();
    assertThat(recovery.multiplicativeDecrease()).isEqualTo(.5);
    assertThat(recovery.additiveStepMiBps()).isEqualTo(2);
    assertThat(recovery.maxChangeMiBps()).isEqualTo(3);
    assertThat(recovery.controlInterval()).isEqualTo(Duration.ofSeconds(10));
  }

  @Test void legacyProgressFloorFitsAnExplicitHigherRateRange() {
    var recovery = loader.load(yaml().replace("mode: COORDINATED", "mode: LEGACY_AIMD")
        .replace("throttle: {}", "throttle: { initialBytesPerSecond: 8388608, "
            + "minBytesPerSecond: 6291456, maxBytesPerSecond: 10485760, "
            + "fallbackBytesPerSecond: 6291456 }")).recovery();
    assertThat(recovery.progressFloorMiBps())
        .isBetween(recovery.minThrottleMiBps(), recovery.maxThrottleMiBps());
  }

  @Test void legacyHistoricalProfileRetainsItsProgressFloorAndRoundTrips() throws Exception {
    var input = historicalLegacyYaml();
    var spec = loader.load(input);
    var recovery = spec.recovery();
    assertThat(recovery.additiveStepMiBps()).isEqualTo(1);
    assertThat(recovery.maxChangeMiBps()).isEqualTo(2);
    assertThat(recovery.metricsWindow()).isEqualTo(Duration.ofSeconds(15));
    assertThat(recovery.controlInterval()).isEqualTo(Duration.ofSeconds(10));
    assertThat(recovery.cooldown()).isEqualTo(Duration.ofSeconds(20));
    assertThat(recovery.progressFloorMiBps()).isEqualTo(1);
    assertThat(recovery.minProgressMiBps()).isEqualTo(1);
    assertThat(recovery.noProgressWindows()).isEqualTo(10);
    var json = new ObjectMapper().findAndRegisterModules()
        .disable(SerializationFeature.WRITE_DURATIONS_AS_TIMESTAMPS);
    assertThat(loader.load(json.writeValueAsString(spec))).isEqualTo(spec);
    assertThat(loader.load(input.replace("riskOrderingEnabled: false",
        "riskOrderingEnabled: false\n  progressFloorMiBps: 1"))).isEqualTo(spec);
    assertThatThrownBy(() -> loader.load(input.replace("riskOrderingEnabled: false",
        "riskOrderingEnabled: false\n  progressFloorMiBps: 4")))
        .hasMessageContaining("recovery.progressFloorMiBps");
  }

  @Test void legacyProgressFloorRoundsBytesAndClampsToItsRateBounds() {
    var rounded = loader.load(historicalLegacyYaml().replace("minBytesPerSecond: 1048576, stalledFor: 100s",
        "minBytesPerSecond: 1048577, stalledFor: 100s")).recovery();
    assertThat(rounded.control().progress().minBytesPerSecond()).isEqualTo(1048577);
    assertThat(rounded.minProgressMiBps()).isEqualTo(2);
    assertThat(rounded.progressFloorMiBps()).isEqualTo(2);
    var bounded = loader.load(historicalLegacyYaml().replace("minBytesPerSecond: 1048576, stalledFor: 100s",
        "minBytesPerSecond: 8388608, stalledFor: 100s")).recovery();
    assertThat(bounded.minProgressMiBps()).isEqualTo(8);
    assertThat(bounded.progressFloorMiBps()).isEqualTo(4);
    var coordinated = loader.load(yaml().replace("progress: {}", "progress: { minBytesPerSecond: 2097152 }")).recovery();
    assertThat(coordinated.progressFloorMiBps()).isEqualTo(1);
  }

  private static String historicalLegacyYaml() {
    return yaml().replace("mode: COORDINATED", "mode: LEGACY_AIMD")
        .replace("throttle: {}", "throttle: { initialBytesPerSecond: 1048576, minBytesPerSecond: 1048576, "
            + "maxBytesPerSecond: 4194304, fallbackBytesPerSecond: 1048576, additiveStepBytesPerSecond: 1048576, "
            + "maxIncreaseStepBytesPerSecond: 2097152, maxDecreaseStepBytesPerSecond: 2097152 }")
        .replace("observation: {}", "observation: { fastPeriod: 10s, sloWindow: 15s }")
        .replace("reaction: {}", "reaction: { minIncreaseInterval: 20s }")
        .replace("progress: {}", "progress: { minBytesPerSecond: 1048576, stalledFor: 100s }");
  }

  @Test void schemaOneStillHasNoV2Defaults() {
    var spec = loader.load(ExperimentSpecLoaderTest.shortYaml());
    assertThat(spec.recovery().control()).isNull();
    assertThat(spec.measurement()).isNull();
    assertThat(spec.recovery().metricsWindow()).isEqualTo(Duration.ofSeconds(60));
    assertThatThrownBy(() -> loader.load(ExperimentSpecLoaderTest.shortYaml()
        .replace("throttlePolicy: AIMD", "throttlePolicy: AIMD\n  control: {}")))
        .hasMessageContaining("recovery.control");
  }

  @ParameterizedTest
  @ValueSource(strings = {"throttle", "concurrency", "observation", "reaction", "progress"})
  void requiresEachControlGroup(String group) {
    assertThatThrownBy(() -> loader.load(yaml().replace("    " + group + ": {}\n", "")))
        .hasMessageContaining("recovery.control." + group);
  }

  @ParameterizedTest
  @ValueSource(strings = {"0", "-1", "2.5", "\"2\"", "null"})
  void rejectsInvalidConcurrency(String value) {
    assertThatThrownBy(() -> loader.load(yaml().replace("concurrency: {}",
        "concurrency: { initial: " + value + " }"))).isInstanceOf(IllegalArgumentException.class);
  }

  @ParameterizedTest
  @ValueSource(strings = {".nan", ".inf", "-.inf", "1", "0", "-0.1"})
  void rejectsNonFiniteOrOutOfRangeDecrease(String value) {
    assertThatThrownBy(() -> loader.load(yaml().replace("throttle: {}",
        "throttle: { decreaseFactor: " + value + " }"))).isInstanceOf(IllegalArgumentException.class);
  }

  @Test void validatesBoundsTimesAndMeasuredHorizon() {
    assertThatThrownBy(() -> loader.load(yaml().replace("maxClusterMovements: 6", "maxClusterMovements: 1")))
        .hasMessageContaining("recovery.control.concurrency");
    assertThatThrownBy(() -> loader.load(yaml().replace("observation: {}",
        "observation: { fastPeriod: 0s }"))).hasMessageContaining("fastPeriod");
    assertThatThrownBy(() -> loader.load(yaml().replace("reaction: {}",
        "reaction: { shortEwma: 20s, longEwma: 20s }"))).hasMessageContaining("reaction");
    assertThatThrownBy(() -> loader.load(yaml().replace("measurement: {}",
        "measurement: { cohortDrainTimeout: 31s }"))).hasMessageContaining("cohortDrainTimeout");
    assertThatThrownBy(() -> loader.load(yaml().replace("measurement: {}",
        "measurement: { horizon: 0s }"))).hasMessageContaining("measurement.horizon");
  }

  @Test void unknownKeysExplicitNullAndUnsupportedSchemaAreNotDefaults() {
    assertThatThrownBy(() -> loader.load(yaml().replace("reaction: {}",
        "reaction: { invented: 1 }"))).hasMessageContaining("invented");
    assertThatThrownBy(() -> loader.load(yaml().replace("reaction: {}", "reaction: null")))
        .hasMessageContaining("recovery.control.reaction");
    assertThatThrownBy(() -> loader.load(yaml().replace("schemaVersion: 2", "schemaVersion: 3")))
        .hasMessageContaining("schemaVersion");
    assertThatThrownBy(() -> loader.load(yaml().replace("measurement: {}\n", "")))
        .hasMessageContaining("measurement");
  }

  static String yaml() {
    return """
        schemaVersion: 2
        name: coordinated-pilot
        timeout: 30m
        slo:
          produceP99Ms: 2500
          maxErrorRate: 0.03
        load:
          mode: CONSTANT
          messageSizeBytes: 1024
          schedule:
            - duration: 20m
              requestsPerSecond: 100
        recovery:
          riskOrderingEnabled: false
          control:
            mode: COORDINATED
            throttle: {}
            concurrency: {}
            observation: {}
            reaction: {}
            progress: {}
          execution:
            maxClusterMovements: 6
        measurement: {}
        resources:
          profile: normal
        fault:
          action: STOP_BROKER
          target: broker-6
          at: 2m
        """;
  }
}
