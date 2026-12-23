package ru.nsu.replicarecovery.model;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.HexFormat;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;

class ObservationProtocolTest {
  private final ObjectMapper json = new ObjectMapper().registerModule(new JavaTimeModule())
      .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
      .disable(SerializationFeature.WRITE_DURATIONS_AS_TIMESTAMPS);

  @Test
  void apiTelemetryRoundTripsAndOldStatusKeepsUnknownRatherThanZero() throws Exception {
    var limits = new ControlStatusV2.Limits(1_048_576, 2);
    var counters = new ControlStatusV2.ConfigWrites(4L, 20L, 40L, 1L, 1L, 1L);
    var status = new ControlStatusV2(2, "execution-api", ControlStatusV2.Phase.TRACKING,
        ControlStatusV2.AdmissionState.WITHIN_LIMIT, limits, limits, 2, 4, null, null,
        List.of(), List.of(), null, null, List.of(), counters);
    assertThat(json.readValue(json.writeValueAsBytes(status), ControlStatusV2.class).configWrites()).isEqualTo(counters);
    var document = (com.fasterxml.jackson.databind.node.ObjectNode) json.valueToTree(status);
    document.remove("configWrites");
    assertThat(json.treeToValue(document, ControlStatusV2.class).configWrites()).isNull();
    assertThat(new ControlStatusV2(2, "old", ControlStatusV2.Phase.TRACKING,
        ControlStatusV2.AdmissionState.WITHIN_LIMIT, limits, limits, 2, 4, null, null,
        List.of(), List.of(), null, null, List.of()).configWrites()).isNull();
  }

  @Test
  void apiTelemetryRejectsImpossibleCounters() {
    assertThatThrownBy(() -> new ControlStatusV2.ConfigWrites(-1L, 0L, 0L, 0L, 0L, 0L))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new ControlStatusV2.ConfigWrites(1L, 0L, 1L, 0L, 0L, 0L))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new ControlStatusV2.ConfigWrites(1L, 1L, 1L, 1L, 1L, 0L))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new ControlStatusV2.ConfigWrites(0L, 1L, 1L, 0L, 0L, 0L))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new ControlStatusV2.ConfigWrites(Long.MAX_VALUE, Long.MAX_VALUE, Long.MAX_VALUE,
        Long.MAX_VALUE, Long.MAX_VALUE, 0L))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void incompleteApiTelemetryCannotMasqueradeAsMeasuredZero() throws Exception {
    var limits = new ControlStatusV2.Limits(1_048_576, 2);
    var status = new ControlStatusV2(2, "execution-api", ControlStatusV2.Phase.TRACKING,
        ControlStatusV2.AdmissionState.WITHIN_LIMIT, limits, limits, 2, 4, null, null,
        List.of(), List.of(), null, null, List.of());
    var document = (com.fasterxml.jackson.databind.node.ObjectNode) json.valueToTree(status);
    document.set("configWrites", json.createObjectNode());
    assertThatThrownBy(() -> json.treeToValue(document, ControlStatusV2.class))
        .hasRootCauseInstanceOf(IllegalArgumentException.class);
    document.set("configWrites", json.valueToTree(new ControlStatusV2.ConfigWrites(0L, 0L, 0L, 0L, 0L, 0L)));
    assertThat(json.treeToValue(document, ControlStatusV2.class).configWrites().invocationAttempts()).isZero();
    ((com.fasterxml.jackson.databind.node.ObjectNode) document.get("configWrites")).remove("asyncFailedBatches");
    assertThatThrownBy(() -> json.treeToValue(document, ControlStatusV2.class))
        .hasRootCauseInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void roundTripsSharedFixtureWithoutChangingCountersOrBarrier() throws Exception {
    var snapshot = fixture();
    assertThat(snapshot.schemaVersion()).isEqualTo(2);
    assertThat(snapshot.slo().completed()).isEqualTo(100);
    assertThat(snapshot.slo().successful()).isEqualTo(97);
    assertThat(snapshot.slo().errors()).isEqualTo(3);
    assertThat(snapshot.barrier().actionGeneration()).isEqualTo(7);
    assertThat(snapshot.postBarrierSlo().completed()).isEqualTo(45);
    assertThat(snapshot.epochs()).hasSize(2);
    assertThat(snapshot.controlSettings().recovery().control().mode())
        .isEqualTo(RecoveryControlSpec.Mode.COORDINATED);
    assertThat(json.readValue(json.writeValueAsBytes(snapshot), ObservationSnapshotV2.class))
        .isEqualTo(snapshot);
    assertThat(json.readValue(json.writeValueAsBytes(snapshot), ObservationSnapshotV2.class)
        .snapshotSequence()).isEqualTo(snapshot.snapshotSequence());
  }

  @Test
  void matchesIndependentlyGeneratedCanonicalControlHash() throws Exception {
    var snapshot = fixture();
    JsonNode controlSettings = json.valueToTree(snapshot.controlSettings());
    var document = new TreeMap<String, Object>();
    document.put("control", sorted(controlSettings.get("recovery").get("control")));
    document.put("slo", sorted(controlSettings.get("slo")));
    byte[] canonical = json.writeValueAsBytes(document);
    try (var input = getClass().getResourceAsStream("/coordinated-v2/control-canonical.json")) {
      assertThat(input).isNotNull();
      assertThat(new String(canonical, StandardCharsets.UTF_8))
          .isEqualTo(new String(input.readAllBytes(), StandardCharsets.UTF_8));
    }
    assertThat(HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(canonical)))
        .isEqualTo("9f07b50e6b5defd5e886e72e11927391979b6b33ad4e882f1643c7eebccdd586")
        .isEqualTo(snapshot.controlHash());
  }

  @Test
  void allErrorsAndEmptyWindowsKeepPercentilesUnknown() throws Exception {
    var allErrors = new ObservationSnapshotV2.Aggregates(10, 0, 10, null, null, null, null,
        Map.of("TimeoutException", 10L));
    var empty = new ObservationSnapshotV2.Aggregates(0, 0, 0, null, null, null, null, Map.of());
    assertThat(json.readTree(json.writeValueAsBytes(allErrors)).get("p99Ms").isNull()).isTrue();
    assertThat(json.readValue(json.writeValueAsBytes(allErrors), ObservationSnapshotV2.Aggregates.class))
        .isEqualTo(allErrors);
    assertThat(empty.p99Ms()).isNull();
    assertThat(empty.meanSuccessfulMs()).isNull();
  }

  @Test
  void defensivelyCopiesListsAndMaps() throws Exception {
    var base = fixture();
    var epochs = new ArrayList<>(base.epochs());
    var diagnostics = new HashMap<>(Map.of("producerThrottleTimeAvgMs", 1.0));
    var copy = copy(base, epochs, base.barrier(), diagnostics);
    epochs.clear();
    diagnostics.clear();
    assertThat(copy.epochs()).hasSize(2);
    assertThat(copy.producerDiagnostics()).containsEntry("producerThrottleTimeAvgMs", 1.0);
    assertThatThrownBy(() -> copy.epochs().clear()).isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> copy.slo().errorsByType().clear())
        .isInstanceOf(UnsupportedOperationException.class);
  }

  @Test
  void rejectsImpossibleCountersPercentilesAndNonFiniteDiagnostics() throws Exception {
    assertThatThrownBy(() -> new ObservationSnapshotV2.Aggregates(10, 9, 2,
        1.0, 2.0, 3.0, 2.0, Map.of())).hasMessageContaining("completed");
    assertThatThrownBy(() -> new ObservationSnapshotV2.Aggregates(1, 0, 1,
        null, null, 0.0, null, Map.of())).hasMessageContaining("successful");
    assertThatThrownBy(() -> new ObservationSnapshotV2.Aggregates(1, 1, 0,
        3.0, 2.0, 1.0, 2.0, Map.of())).hasMessageContaining("percentiles");
    var base = fixture();
    assertThatThrownBy(() -> copy(base, base.epochs(), base.barrier(), Map.of("cpu", Double.NaN)))
        .hasMessageContaining("producerDiagnostics");
    assertThatThrownBy(() -> new ObservationSnapshotV2.Rates(10, 11, 0, 0, 1, 1, 0, 0))
        .hasMessageContaining("planned");
  }

  @Test
  void rejectsDuplicateOverlappingEpochsAndForeignBarrier() throws Exception {
    var base = fixture();
    assertThatThrownBy(() -> copy(base, List.of(base.epochs().get(0), base.epochs().get(0)),
        base.barrier(), Map.of())).hasMessageContaining("epochs");
    var foreign = new ObservationBarrier("different-session", base.sourceInstanceId(), 7,
        12_000_000_000L, Instant.parse("2026-11-29T00:00:12Z"));
    assertThatThrownBy(() -> copy(base, base.epochs(), foreign, Map.of()))
        .hasMessageContaining("barrier");
  }

  @Test
  void windowErrorsCannotExceedCumulativeErrors() throws Exception {
    var base = fixture();
    var inconsistentWindow = new ObservationSnapshotV2.Aggregates(50, 0, 50,
        null, null, null, null, Map.of("TimeoutException", 50L));
    var cumulative = new ObservationSnapshotV2.Rates(100, 100, 100, 99, 5, 5, 5, 4.95);
    assertThatThrownBy(() -> new ObservationSnapshotV2(2, base.loadSessionId(),
        base.sourceInstanceId(), base.snapshotSequence(), base.generatedAt(), base.sourceElapsedNanos(),
        base.controlHash(), base.controlSettings(), inconsistentWindow, List.of(), cumulative,
        new ObservationSnapshotV2.Pending(0, null), null, null, List.of(), Map.of()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("cumulative");
  }

  @Test
  void preservesPartialActuationAndUnknownProgressOnTheWire() throws Exception {
    var before = new ControlStatusV2.Limits(1_048_576, 2);
    var target = new ControlStatusV2.Limits(2_097_152, 2);
    var action = new ControlStatusV2.Action("execution-1", 1, 7,
        ControlStatusV2.Coordinate.RATE, before, target, "NEW_HEALTHY_EPOCHS",
        ControlStatusV2.ActionStatus.PARTIAL, 100, 110L, null, null,
        Map.of(1, "CONFIRMED", 2, "UNKNOWN"));
    var status = new ControlStatusV2(2, "execution-1", ControlStatusV2.Phase.EVALUATING_ACTION,
        ControlStatusV2.AdmissionState.WITHIN_LIMIT, target, null, 2, 4, action,
        new ControlStatusV2.Progress(null, null, false, 120, "plan-1"),
        List.of("ACTION_PARTIALLY_APPLIED"), List.of("broker 2 requires read-back"));
    var restored = json.readValue(json.writeValueAsBytes(status), ControlStatusV2.class);
    assertThat(restored.applied()).isNull();
    assertThat(restored.lastAction().status()).isEqualTo(ControlStatusV2.ActionStatus.PARTIAL);
    assertThat(restored.lastAction().brokerStatuses()).containsEntry(2, "UNKNOWN");
    assertThat(restored.progress().netBytesPerSecond()).isNull();
    assertThat(restored.progress().measured()).isFalse();
  }

  @Test
  void rejectsFakeGlobalApplicationForPartiallyAppliedRate() {
    var limits = new ControlStatusV2.Limits(2_097_152, 2);
    var action = new ControlStatusV2.Action("execution-1", 1, 1,
        ControlStatusV2.Coordinate.RATE, new ControlStatusV2.Limits(1_048_576, 2), limits,
        "NEW_ERRORS", ControlStatusV2.ActionStatus.PARTIAL, 100, 110L, null, null,
        Map.of(1, "CONFIRMED", 2, "UNKNOWN"));
    assertThatThrownBy(() -> new ControlStatusV2(2, "execution-1",
        ControlStatusV2.Phase.EVALUATING_ACTION, ControlStatusV2.AdmissionState.WITHIN_LIMIT,
        limits, limits, 2, 4, action, null, List.of(), List.of()))
        .hasMessageContaining("applied");
  }

  @Test
  void allowsDrainingAlongsideBackoffAndMeasuredNegativeNetProgress() {
    var limits = new ControlStatusV2.Limits(1_048_576, 1);
    var status = new ControlStatusV2(2, "execution-1", ControlStatusV2.Phase.BACKING_OFF,
        ControlStatusV2.AdmissionState.DRAINING_TO_LIMIT, limits, limits, 3, 4, null,
        new ControlStatusV2.Progress(100L, -10.0, true, 120, "plan-1"), List.of(), List.of());
    assertThat(status.activeMovements()).isGreaterThan(status.applied().concurrency());
    assertThat(status.progress().netBytesPerSecond()).isEqualTo(-10.0);
  }

  @Test
  void rejectsConfirmationWithoutAnApplicationTimestamp() {
    var limits = new ControlStatusV2.Limits(1_048_576, 1);
    assertThatThrownBy(() -> new ControlStatusV2.Action("execution-1", 1, 1,
        ControlStatusV2.Coordinate.RATE, limits, limits, "HEALTHY",
        ControlStatusV2.ActionStatus.CONFIRMED, 100, null, 110L, null, Map.of()))
        .hasMessageContaining("applyStartedElapsedNanos");
  }

  @Test
  void retainsConfirmedObservationBarrierWhileANewerActionIsPending() throws Exception {
    var limits = new ControlStatusV2.Limits(1_048_576, 2);
    var barrier = fixture().barrier();
    var requested = new ControlStatusV2.Action("execution-1", 2, 8,
        ControlStatusV2.Coordinate.RATE, limits, new ControlStatusV2.Limits(2_097_152, 2),
        "NEW_HEALTHY_EPOCHS", ControlStatusV2.ActionStatus.REQUESTED,
        130, null, null, null, Map.of());
    var status = new ControlStatusV2(2, "execution-1", ControlStatusV2.Phase.TRACKING,
        ControlStatusV2.AdmissionState.WITHIN_LIMIT, requested.target(), limits, 2, 4,
        requested, null, List.of(), List.of(), barrier);
    var restored = json.readValue(json.writeValueAsBytes(status), ControlStatusV2.class);
    assertThat(restored.lastAction().actionGeneration()).isEqualTo(8);
    assertThat(restored.lastAction().barrier()).isNull();
    assertThat(restored.observationBarrier().actionGeneration()).isEqualTo(7);
  }

  @Test
  void oldStatusJsonAndConstructorsDefaultAdditiveEffectsToEmpty() throws Exception {
    var limits = new ControlStatusV2.Limits(1_048_576, 2);
    var old = new ControlStatusV2(2, "execution-1", ControlStatusV2.Phase.TRACKING,
        ControlStatusV2.AdmissionState.WITHIN_LIMIT, limits, limits, 2, 4,
        null, null, List.of(), List.of());
    var withBarrier = new ControlStatusV2(2, "execution-1", ControlStatusV2.Phase.TRACKING,
        ControlStatusV2.AdmissionState.WITHIN_LIMIT, limits, limits, 2, 4,
        null, null, List.of(), List.of(), null);
    var document = (com.fasterxml.jackson.databind.node.ObjectNode) json.valueToTree(old);
    document.remove("lastDecisionReason");
    document.remove("effects");
    var restored = json.treeToValue(document, ControlStatusV2.class);
    assertThat(restored).isEqualTo(old).isEqualTo(withBarrier);
    assertThat(restored.effects()).isEmpty();
    assertThat(restored.lastDecisionReason()).isNull();
    document.putNull("effects");
    assertThat(json.treeToValue(document, ControlStatusV2.class).effects()).isEmpty();
  }

  @Test
  void roundTripsNoneDecisionEffectWithoutInventingAnAction() throws Exception {
    var limits = new ControlStatusV2.Limits(1_048_576, 2);
    var effects = new ArrayList<>(List.of(new ControlStatusV2.Effect(1, ControlStatusV2.Coordinate.CONCURRENCY,
        null, "USEFUL", 100, -12.0, "tasks-1")));
    var status = new ControlStatusV2(2, "execution-1", ControlStatusV2.Phase.TRACKING,
        ControlStatusV2.AdmissionState.WITHIN_LIMIT, limits, limits, 2, 4, null, null,
        List.of(), List.of(), null, "PROBE_USEFUL", effects);
    effects.clear();
    var restored = json.readValue(json.writeValueAsBytes(status), ControlStatusV2.class);
    assertThat(restored.effects()).hasSize(1);
    assertThat(restored.effects().get(0).actionGeneration()).isNull();
    assertThat(restored.effects().get(0).baselineMedian()).isEqualTo(-12.0);
    assertThat(restored.lastAction()).isNull();
    assertThat(restored.lastDecisionReason()).isEqualTo("PROBE_USEFUL");
    assertThatThrownBy(() -> restored.effects().clear()).isInstanceOf(UnsupportedOperationException.class);
  }

  @Test
  void validatesBoundedOrderedEffectTailAndFiniteEvidence() {
    var limits = new ControlStatusV2.Limits(1_048_576, 2);
    var effects = new ArrayList<ControlStatusV2.Effect>();
    for (int i = 0; i < 65; i++) {
      effects.add(new ControlStatusV2.Effect(i, ControlStatusV2.Coordinate.NONE, null,
          "UNKNOWN", i, null, null));
    }
    assertThat(new ControlStatusV2(2, "execution-1", ControlStatusV2.Phase.TRACKING,
        ControlStatusV2.AdmissionState.WITHIN_LIMIT, limits, limits, 2, 4, null, null,
        List.of(), List.of(), null, null, effects.subList(0, 64)).effects()).hasSize(64);
    assertThatThrownBy(() -> new ControlStatusV2(2, "execution-1", ControlStatusV2.Phase.TRACKING,
        ControlStatusV2.AdmissionState.WITHIN_LIMIT, limits, limits, 2, 4, null, null,
        List.of(), List.of(), null, null, effects)).hasMessageContaining("64");
    assertThatThrownBy(() -> new ControlStatusV2(2, "execution-1", ControlStatusV2.Phase.TRACKING,
        ControlStatusV2.AdmissionState.WITHIN_LIMIT, limits, limits, 2, 4, null, null,
        List.of(), List.of(), null, null, List.of(effects.get(1), effects.get(0))))
        .hasMessageContaining("increasing");
    assertThatThrownBy(() -> new ControlStatusV2.Effect(1, ControlStatusV2.Coordinate.RATE, 1L,
        "OBSERVED", 100, Double.NaN, null)).hasMessageContaining("finite");
  }

  private ObservationSnapshotV2 fixture() throws Exception {
    try (var input = getClass().getResourceAsStream("/coordinated-v2/protocol.json")) {
      assertThat(input).isNotNull();
      return json.readValue(new String(input.readAllBytes(), StandardCharsets.UTF_8),
          ObservationSnapshotV2.class);
    }
  }

  private static Object sorted(JsonNode node) {
    if (node.isObject()) {
      var result = new TreeMap<String, Object>();
      node.fields().forEachRemaining(field -> result.put(field.getKey(), sorted(field.getValue())));
      return result;
    }
    if (node.isArray()) {
      var result = new ArrayList<>();
      node.forEach(value -> result.add(sorted(value)));
      return result;
    }
    return node;
  }

  private static ObservationSnapshotV2 copy(ObservationSnapshotV2 base,
      List<ObservationSnapshotV2.Epoch> epochs, ObservationBarrier barrier,
      Map<String, Double> diagnostics) {
    return new ObservationSnapshotV2(base.schemaVersion(), base.loadSessionId(),
        base.sourceInstanceId(), base.snapshotSequence(), base.generatedAt(), base.sourceElapsedNanos(),
        base.controlHash(), base.controlSettings(), base.slo(), epochs, base.rates(), base.pending(),
        barrier, base.postBarrierSlo(), base.postBarrierEpochs(), diagnostics);
  }
}
