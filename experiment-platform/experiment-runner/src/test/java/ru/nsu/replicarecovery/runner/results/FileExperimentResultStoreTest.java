package ru.nsu.replicarecovery.runner.results;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.nsu.replicarecovery.model.ExperimentSpec;
import ru.nsu.replicarecovery.model.ExperimentState;
import ru.nsu.replicarecovery.model.ControlStatusV2;
import ru.nsu.replicarecovery.runner.config.ExperimentSpecLoader;
import ru.nsu.replicarecovery.runner.domain.ExperimentOutcome;
import ru.nsu.replicarecovery.runner.lab.CleanupResult;
import ru.nsu.replicarecovery.runner.metrics.MonitoringSnapshot;

class FileExperimentResultStoreTest {
  @TempDir Path root;
  static final Instant START = Instant.parse("2026-10-28T10:00:00Z");
  final AtomicReference<Instant> now = new AtomicReference<>(START);
  final ObjectMapper json = new ObjectMapper().findAndRegisterModules();
  FileExperimentResultStore store;

  @BeforeEach
  void setUp() {
    Clock clock = mock(Clock.class);
    when(clock.instant()).thenAnswer(invocation -> now.get());
    store = new FileExperimentResultStore(root, clock);
  }

  @Test
  void v2JournalsDeduplicateAcrossRestartAndPersistNormalizedInput() throws Exception {
    var v2 = new ExperimentSpecLoader().load(new String(getClass().getResourceAsStream("/coordinated-v2/normalized.json")
        .readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
    var source = json.readValue(Files.readString(Path.of("../common-model/src/test/resources/coordinated-v2/protocol.json")),
        ru.nsu.replicarecovery.model.ObservationSnapshotV2.class);
    v2 = new ExperimentSpec(2, v2.name(), v2.timeout(), v2.seed(), source.controlSettings().slo(),
        v2.load(), source.controlSettings().recovery(), v2.resources(), v2.fault(), v2.measurement());
    store.create("v2", v2);
    store.recordControlSource("v2", source, Map.of("runner", "test-revision", "cruiseControl", "test-cc-revision"));
    store.appendObservation("v2", source);
    store = new FileExperimentResultStore(root, Clock.fixed(START, java.time.ZoneOffset.UTC));
    store.appendObservation("v2", source);
    assertThat(store.observations("v2")).hasSize(1);
    assertThat(json.readTree(root.resolve("v2/normalized-control.json").toFile()).path("controlHash").asText())
        .isEqualTo(source.controlHash());
    assertThatThrownBy(() -> store.recordControlSource("v2", source, Map.of("runner", "changed-revision")))
        .isInstanceOf(IllegalArgumentException.class);
    var limits = new ru.nsu.replicarecovery.model.ControlStatusV2.Limits(1_048_576, 2);
    var requested = new ru.nsu.replicarecovery.model.ControlStatusV2.Action("execution-1", 1, 1,
        ru.nsu.replicarecovery.model.ControlStatusV2.Coordinate.RATE, limits, limits, "TEST",
        ru.nsu.replicarecovery.model.ControlStatusV2.ActionStatus.REQUESTED, 1, null, null, null, Map.of());
    store.appendAction("v2", requested);
    store.appendAction("v2", requested);
    var confirmed = new ru.nsu.replicarecovery.model.ControlStatusV2.Action("execution-1", 1, 1,
        ru.nsu.replicarecovery.model.ControlStatusV2.Coordinate.RATE, limits, limits, "TEST",
        ru.nsu.replicarecovery.model.ControlStatusV2.ActionStatus.CONFIRMED, 1, 2L, 3L, null, Map.of());
    store.appendAction("v2", confirmed);
    assertThat(store.actions("v2")).hasSize(2);
    assertThat(store.actions("v2")).extracting(entry -> entry.get("actionId"))
        .containsOnly("execution-1:1");
    // Confirmation remains immutable; later barrier capture is its own observation/effect.
    var barrier = new ru.nsu.replicarecovery.model.ObservationBarrier(source.loadSessionId(),
        source.sourceInstanceId(), 1, 100, START);
    store.appendEffect("v2", "execution-1", new ControlStatusV2.Effect(1,
        ControlStatusV2.Coordinate.RATE, 1L, "BARRIER_CAPTURED", 100, null, null));
    var enriched = new ControlStatusV2.Action("execution-1", 1, 1, ControlStatusV2.Coordinate.RATE,
        limits, limits, "TEST", ControlStatusV2.ActionStatus.CONFIRMED, 1, 2L, 3L, barrier, Map.of());
    assertThatThrownBy(() -> store.appendAction("v2", enriched))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("conflicting duplicate");
    assertThat(store.actions("v2")).hasSize(3);
  }

  @Test
  void effectsRemainDistinctFromActionsAndDeduplicatePollingAcrossRestart() throws Exception {
    var v2 = new ExperimentSpecLoader().load(new String(getClass().getResourceAsStream("/coordinated-v2/normalized.json")
        .readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
    store.create("effects", v2);
    ExperimentResultStore api = store;
    var first = new ControlStatusV2.Effect(1, ControlStatusV2.Coordinate.CONCURRENCY,
        3L, "USEFUL", 10, 100.0, "tasks-1");
    var second = new ControlStatusV2.Effect(2, ControlStatusV2.Coordinate.RATE,
        null, "UNKNOWN", 20, null, null);
    api.appendEffect("effects", "execution-1", first);
    api.appendEffect("effects", "execution-1", second);
    store = new FileExperimentResultStore(root, Clock.fixed(START, java.time.ZoneOffset.UTC));
    api = store;
    api.appendEffect("effects", "execution-1", first);
    api.appendEffect("effects", "execution-1", second);
    assertThat(store.actions("effects")).hasSize(2);
    assertThat(store.actions("effects")).extracting(entry -> entry.get("eventType")).containsOnly("EFFECT");
    assertThat(store.actions("effects")).extracting(entry -> entry.get("eventId"))
        .containsExactly("execution-1:effect:1", "execution-1:effect:2");
    assertThat(store.actions("effects")).allSatisfy(entry -> assertThat(entry).doesNotContainKey("action"));
    assertThatThrownBy(() -> store.appendEffect("effects", "execution-1",
        new ControlStatusV2.Effect(2, ControlStatusV2.Coordinate.RATE, null, "DEGRADED", 20, null, null)))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("conflicting duplicate");
    assertThatThrownBy(() -> store.appendEffect("effects", "execution-1",
        new ControlStatusV2.Effect(0, ControlStatusV2.Coordinate.NONE, null, "UNKNOWN", 0, null, null)))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("must increase");
    store.appendEffect("effects", "execution-2", first);
    assertThat(store.actions("effects")).hasSize(3);
    store.create("legacy-effects", spec());
    assertThatThrownBy(() -> store.appendEffect("legacy-effects", "execution-1", first))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("schemaVersion 2");
  }

  @Test
  void legacyStoreDefaultsFailExplicitlyInsteadOfDiscardingV2Data() {
    var legacy = mock(ExperimentResultStore.class, org.mockito.Mockito.CALLS_REAL_METHODS);
    assertThatThrownBy(() -> legacy.recordControlSource("run", null, Map.of()))
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> legacy.appendObservation("run", null))
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> legacy.appendAction("run", null))
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> legacy.appendEffect("run", "execution", null))
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> legacy.recordMeasurementTimeline("run", null))
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> legacy.appendMeasurementMarker("run", Map.of()))
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> legacy.appendMetricV2("run", null, 0))
        .isInstanceOf(UnsupportedOperationException.class);
  }

  @Test
  void evictedEffectIdsRemainIdempotentAndCannotHideConflictsOrReorderEvents() throws Exception {
    var v2 = new ExperimentSpecLoader().load(new String(getClass().getResourceAsStream("/coordinated-v2/normalized.json")
        .readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
    store.create("long-effects", v2);
    var seeded = new StringBuilder();
    for (int i = 0; i < 4100; i++) {
      var effect = new ControlStatusV2.Effect(i, ControlStatusV2.Coordinate.RATE, null, "UNKNOWN", i, null, null);
      seeded.append(json.writeValueAsString(Map.of("eventType", "EFFECT", "executionId", "execution-1",
          "eventId", "execution-1:effect:" + i, "effect", effect))).append('\n');
    }
    Path journal = root.resolve("long-effects/actions.jsonl");
    Files.writeString(journal, seeded, java.nio.file.StandardOpenOption.APPEND);
    store = new FileExperimentResultStore(root, Clock.fixed(START, java.time.ZoneOffset.UTC));
    for (int repeat = 0; repeat < 2; repeat++) {
      for (int i = 4036; i < 4100; i++) {
        store.appendEffect("long-effects", "execution-1",
            new ControlStatusV2.Effect(i, ControlStatusV2.Coordinate.RATE, null, "UNKNOWN", i, null, null));
      }
    }
    store.appendEffect("long-effects", "execution-1",
        new ControlStatusV2.Effect(0, ControlStatusV2.Coordinate.RATE, null, "UNKNOWN", 0, null, null));
    assertThatThrownBy(() -> store.appendEffect("long-effects", "execution-1",
        new ControlStatusV2.Effect(1, ControlStatusV2.Coordinate.RATE, null, "DEGRADED", 1, null, null)))
        .hasMessageContaining("conflicting duplicate");
    store.appendEffect("long-effects", "execution-1",
        new ControlStatusV2.Effect(4100, ControlStatusV2.Coordinate.NONE, null, "USEFUL", 4100, -1.0, null));
    try (var lines = Files.lines(journal)) { assertThat(lines.count()).isEqualTo(4101); }
    assertThat(Files.readString(journal)).startsWith(seeded.toString());
  }

  @Test
  void readsLegacyExperimentSpecAndRoundTripsUnknownRecoveryMeasurements() throws Exception {
    store.create("legacy", spec());
    Path path = root.resolve("legacy/experiment.json");
    var tree = json.readTree(path.toFile());
    ((ObjectNode) tree).remove("timeline");
    ((ObjectNode) tree.at("/spec/recovery")).remove("execution");
    ((ObjectNode) tree.at("/spec/recovery")).remove("control");
    ((ObjectNode) tree.at("/spec")).remove("measurement");
    json.writeValue(path.toFile(), tree);
    assertThat(store.get("legacy").spec()).isEqualTo(spec());

    run("legacy");
    var row = new ExperimentMetricRow(START, 90.0, 0, 100, 99, 20,
        null, null, null, null, null, null, null, null);
    store.appendMetric("legacy", row);
    assertThat(store.metrics("legacy")).containsExactly(row);
  }

  @Test
  void writesFiveFilesNormalizedConfigAndFinalOutcomeAfterCleanup() throws Exception {
    store.create("smoke", spec());
    run("smoke");
    store.recordTimings("smoke", START, START);
    store.appendMetric("smoke", row(START, 120.0));
    now.set(START.plusSeconds(2));
    store.appendMetric("smoke", row(now.get(), 90.0));
    store.appendDecision("smoke", Map.of("reason", "SLO_P99_EXCEEDED"));
    store.appendEvent("smoke", "runner", "INFO", "message with\nnewline");
    now.set(START.plusSeconds(5));
    store.recordRecoveryFinished("smoke", now.get());
    store.transition("smoke", ExperimentState.STOPPING);
    store.transition("smoke", ExperimentState.CLEANING_UP);
    now.set(START.plusSeconds(15));
    var summary = store.finish("smoke", CleanupResult.ok());

    try (var files = Files.list(root.resolve("smoke"))) {
      assertThat(files.map(path -> path.getFileName().toString())).containsExactlyInAnyOrder(
          "experiment.json", "metrics.csv", "decisions.jsonl", "events.log", "summary.json");
    }
    assertThat(summary.finalState()).isEqualTo(ExperimentState.COMPLETED);
    assertThat(summary.filesComplete()).isTrue();
    assertThat(summary.sloViolationAreaMsSeconds()).isEqualTo(40);
    assertThat(summary.recoveryTimeSeconds()).isEqualTo(5);
    assertThat(summary.totalDurationSeconds()).isEqualTo(15);
    assertThat(store.get("smoke").terminal()).isTrue();
    assertThat(json.readTree(root.resolve("smoke/experiment.json").toFile())
        .path("spec").path("recovery").path("safeFallbackThrottleMiBps").asLong()).isEqualTo(20);
    assertThat(Files.readAllLines(root.resolve("smoke/decisions.jsonl"))).hasSize(1);
    for (String line : Files.readAllLines(root.resolve("smoke/events.log"))) {
      assertThat(json.readTree(line).path("timestamp").asText()).endsWith("Z");
    }
    assertThat(store.finish("smoke", CleanupResult.ok())).isEqualTo(summary);
    assertThatThrownBy(() -> store.appendMetric("smoke", row(now.get(), 1.0)))
        .isInstanceOf(IllegalStateException.class);
  }

  @Test
  void rejectsInvalidTransitionsUnattemptedCleanupAndOverwrite() {
    store.create("one", spec());
    assertThatThrownBy(() -> store.transition("one", ExperimentState.COMPLETED))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> store.transition("one", ExperimentState.CLEANING_UP))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> store.transition("one", ExperimentState.STOPPING))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> store.planOutcome("one", ExperimentOutcome.COMPLETED, "COMPLETED"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> store.finish("one", CleanupResult.ok()))
        .isInstanceOf(IllegalStateException.class);
    assertThatThrownBy(() -> store.create("one", spec())).isInstanceOf(RuntimeException.class);
    assertThatThrownBy(() -> store.create("../escape", spec())).isInstanceOf(IllegalArgumentException.class);
    store.planOutcome("one", ExperimentOutcome.CANCELLED, "USER_STOP");
    assertThat(store.get("one").state()).isEqualTo(ExperimentState.STOPPING);
    assertThat(store.get("one").plannedOutcome()).isEqualTo(ExperimentOutcome.CANCELLED);
    store.transition("one", ExperimentState.CLEANING_UP);
    assertThatThrownBy(() -> store.finish("one", new CleanupResult(false, false, List.of())))
        .isInstanceOf(IllegalArgumentException.class);
    assertThat(store.finish("one", CleanupResult.ok()).finalState()).isEqualTo(ExperimentState.CANCELLED);
  }

  @Test
  void failedCleanupCannotBecomeSuccessfulCompletion() {
    store.create("failed", spec());
    store.planOutcome("failed", ExperimentOutcome.FAILED, "RUNNER_RESTART");
    var summary = store.finish("failed", new CleanupResult(true, false, List.of("adapter unavailable")));
    assertThat(summary.finalState()).isEqualTo(ExperimentState.FAILED);
    assertThat(summary.reason()).isEqualTo("RUNNER_RESTART");
    assertThat(summary.cleanup().success()).isFalse();
  }

  @Test
  void cleanupFailureExplainsWhyANormalRunDidNotComplete() {
    store.create("cleanup-failed", spec());
    run("cleanup-failed");
    store.transition("cleanup-failed", ExperimentState.STOPPING);
    store.transition("cleanup-failed", ExperimentState.CLEANING_UP);
    var summary = store.finish("cleanup-failed", new CleanupResult(true, false, List.of("test failure")));
    assertThat(summary.finalState()).isEqualTo(ExperimentState.FAILED);
    assertThat(summary.reason()).isEqualTo("CLEANUP_FAILED");
    assertThat(store.get("cleanup-failed").reason()).isEqualTo("CLEANUP_FAILED");
  }

  @Test
  void concurrentAppendPreservesAllLinesAndJsonEscaping() throws Exception {
    store.create("parallel", spec());
    var workers = Executors.newFixedThreadPool(8);
    try {
      for (int index = 0; index < 200; index++) {
        int sequence = index;
        workers.submit(() -> {
          store.appendDecision("parallel", Map.of("sequence", sequence, "reason", "line\nquote\""));
          store.appendEvent("parallel", "test", "INFO", "event " + sequence);
          store.appendMetric("parallel", row(START.plusMillis(sequence), 10.0));
        });
      }
    } finally {
      workers.shutdown();
    }
    assertThat(workers.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
    List<String> lines = Files.readAllLines(root.resolve("parallel/decisions.jsonl"));
    assertThat(lines).hasSize(200);
    var sequences = new java.util.HashSet<Integer>();
    for (String line : lines) {
      var decision = json.readTree(line);
      sequences.add(decision.path("sequence").asInt());
      assertThat(decision.path("timestamp").asText()).endsWith("Z");
    }
    assertThat(sequences).hasSize(200);
    assertThat(Files.readAllLines(root.resolve("parallel/events.log"))).hasSize(201);
    var metrics = Files.readAllLines(root.resolve("parallel/metrics.csv"));
    assertThat(metrics).hasSize(201);
    assertThat(metrics).allSatisfy(line -> assertThat(line.split(",", -1)).hasSize(14));
  }

  @Test
  void persistedVersionCannotBeCoercedFromFloatOrString() throws Exception {
    store.create("schema", spec());
    Path snapshot = root.resolve("schema/experiment.json");
    var original = json.readTree(snapshot.toFile());
    for (var version : List.of(json.getNodeFactory().numberNode(1.5), json.getNodeFactory().textNode("1"))) {
      var changed = original.deepCopy();
      ((com.fasterxml.jackson.databind.node.ObjectNode) changed).set("schemaVersion", version);
      Files.writeString(snapshot, changed.toString());
      assertThatThrownBy(() -> store.get("schema")).isInstanceOf(RuntimeException.class);
    }
  }

  @Test
  void persistsPerBrokerMonitoringWithQuotedJsonAndPreservesUnknownSignals() throws Exception {
    store.create("monitoring", spec());
    var monitoring = new MonitoringSnapshot(START, false, Map.of(1, 12.0), Map.of(1, 1048576.0),
        Map.of(1, 128.0), Map.of(), null, 0.0, "NO_TASK_IN_PROGRESS",
        List.of("missing disk, source \"docker\"", "remote\nerror"));
    var sample = new ExperimentMetricRow(START, 90.0, 0, 100, 99, 20, 100L, 1L, 3,
        false, 12.0, 128.0, null, monitoring);
    store.appendMetric("monitoring", sample);
    assertThat(store.metrics("monitoring")).containsExactly(sample);
    assertThat(Files.readAllLines(root.resolve("monitoring/metrics.csv"))).hasSize(2);
    assertThat(store.metrics("monitoring").get(0).monitoring().underReplicatedPartitions()).isNull();
  }

  @Test
  void readsOldThirteenColumnMetricsWithoutInventingMonitoring() throws Exception {
    store.create("legacy", spec());
    String header = FileExperimentResultStore.HEADER.replace(",monitoringSnapshot", "");
    Files.writeString(root.resolve("legacy/metrics.csv"), header
        + START + ",90.0,0.0,100.0,99.0,20,100,1,3,false,10.0,128.0,256.0\n");
    var sample = store.metrics("legacy").get(0);
    assertThat(sample.produceP99Ms()).isEqualTo(90.0);
    assertThat(sample.monitoring()).isNull();
    assertThat(sample.brokerCpuPercent()).isEqualTo(10.0);
  }

  @Test
  void failedAtomicSummaryDoesNotWriteATerminalMarker() throws Exception {
    store.create("atomic", spec());
    store.planOutcome("atomic", ExperimentOutcome.FAILED, "TEST_FAILURE");
    Files.createDirectory(root.resolve("atomic/summary.json"));
    assertThatThrownBy(() -> store.finish("atomic", CleanupResult.ok()))
        .isInstanceOf(RuntimeException.class);
    assertThat(store.get("atomic").state()).isEqualTo(ExperimentState.CLEANING_UP);
    assertThat(Files.isDirectory(root.resolve("atomic/summary.json"))).isTrue();
    assertThat(root.resolve("atomic/summary.json.tmp")).doesNotExist();
  }

  static ExperimentSpec spec() {
    return new ExperimentSpecLoader().load("""
        schemaVersion: 1
        name: runner-smoke
        timeout: 30m
        slo: {produceP99Ms: 100, maxErrorRate: 0.01}
        load:
          mode: CONSTANT
          messageSizeBytes: 1024
          schedule: [{duration: 30s, requestsPerSecond: 100}]
        recovery: {throttlePolicy: AIMD, initialThrottleMiBps: 20, minThrottleMiBps: 1, maxThrottleMiBps: 100}
        resources: {profile: normal}
        fault: {action: STOP_BROKER, target: broker-2, at: 1s}
        """);
  }

  static ExperimentMetricRow row(Instant timestamp, Double latency) {
    return new ExperimentMetricRow(timestamp, latency, 0, 100, 99,
        20, 100, 1, 3, false, null, null, null);
  }

  void run(String id) {
    for (ExperimentState state : new ExperimentState[] {ExperimentState.VALIDATING,
        ExperimentState.PREPARING, ExperimentState.WARMING_UP, ExperimentState.RUNNING}) {
      store.transition(id, state);
    }
  }
}
