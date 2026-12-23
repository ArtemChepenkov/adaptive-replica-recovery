package ru.nsu.replicarecovery.runner.results;

import static org.assertj.core.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.nsu.replicarecovery.model.ControlStatusV2;
import ru.nsu.replicarecovery.model.ExperimentSpec;
import ru.nsu.replicarecovery.model.ExperimentState;
import ru.nsu.replicarecovery.model.MeasurementSpec;
import ru.nsu.replicarecovery.model.SourceMarkerV2;
import ru.nsu.replicarecovery.runner.config.ExperimentSpecLoader;
import ru.nsu.replicarecovery.runner.domain.ExperimentOutcome;
import ru.nsu.replicarecovery.runner.lab.CleanupResult;
import ru.nsu.replicarecovery.runner.lifecycle.MeasurementTimeline;

class V2MeasurementStoreTest {
  private static final Instant UTC = Instant.parse("2026-11-30T00:00:00Z");
  @TempDir Path root;
  private final ObjectMapper json = new ObjectMapper().findAndRegisterModules();

  @Test void closedPinnedSourceArchiveIsCopiedAndUsedForPrimaryRequestCounts() throws Exception {
    var store = store(new AtomicReference<>(UTC));
    var spec = spec();
    store.create("source-archive", spec);
    running(store, "source-archive");
    store.recordMeasurementTimeline("source-archive", timeline(120, 150, false));
    Path fixture = Path.of("../../docs/experiments/coordinated-v2/example-result");
    SourceMarkerV2 first = null;
    for (String line : Files.readAllLines(fixture.resolve("measurement-markers.jsonl"))) {
      var source = json.treeToValue(json.readTree(line).path("sourceMarker"), SourceMarkerV2.class);
      if (first == null) first = source;
      store.appendMeasurementMarker("source-archive", Map.of("eventId", "source-archive:" + source.kind(),
          "sourceMarker", source, "runnerBeforeElapsedNanos", 0L, "runnerAfterElapsedNanos", 10L,
          "rttNanos", 10L, "runnerBeforeUtc", UTC, "runnerAfterUtc", UTC));
    }
    Path sourceDirectory = root.resolve("load").resolve(first.loadSessionId());
    Files.createDirectories(sourceDirectory);
    Files.copy(fixture.resolve("requests.csv"), sourceDirectory.resolve("requests.csv"));
    var metadata = Map.of("schemaVersion", 2, "loadSessionId", first.loadSessionId(),
        "sourceInstanceId", first.sourceInstanceId(), "controlHash",
        ru.nsu.replicarecovery.runner.config.NormalizedControlConfig.controlHash(spec));
    json.writeValue(sourceDirectory.resolve("source.json").toFile(), metadata);
    var completion = new java.util.LinkedHashMap<String, Object>(metadata);
    completion.put("drainComplete", true);
    json.writeValue(sourceDirectory.resolve("completion.json").toFile(), completion);
    store.transition("source-archive", ExperimentState.STOPPING);
    store.transition("source-archive", ExperimentState.CLEANING_UP);
    store.finish("source-archive", CleanupResult.ok());
    var counts = store.measurementSummary("source-archive").requestOutcomes();
    assertThat(counts.available()).isTrue();
    assertThat(counts.completedInH().completed()).isEqualTo(2);
    assertThat(counts.plannedInH().planned()).isEqualTo(5);
    assertThat(counts.plannedInH().problemOutcomeRate()).isEqualTo(.6);
    assertThat(Files.readString(root.resolve("source-archive/requests.csv")))
        .isEqualTo(Files.readString(fixture.resolve("requests.csv")));
  }

  @Test void allErrorsAreKnownViolationsWithoutInventingLatencyAndTerminalQueriesRemainReadable() throws Exception {
    var store = store(new AtomicReference<>(UTC));
    store.create("all-errors", spec());
    running(store, "all-errors");
    store.recordMeasurementTimeline("all-errors", timeline(120, 150, false));
    store.appendMetricV2("all-errors", new ExperimentMetricRow(UTC, null, 1, 100, 0, 0,
        null, null, null, null, null, null, null, null), 0);
    store.transition("all-errors", ExperimentState.STOPPING);
    store.transition("all-errors", ExperimentState.CLEANING_UP);
    store.finish("all-errors", CleanupResult.ok());
    var measurement = store.measurementSummary("all-errors");
    assertThat(measurement.violationSeconds()).isEqualTo(6);
    assertThat(measurement.latencyAreaMsSeconds()).isNull();
    assertThat(measurement.knownSloSeconds()).isEqualTo(6);
    assertThat(measurement.missingLatencySeconds()).isEqualTo(120);
    assertThat(store.metricsV2("all-errors")).hasSize(1);
  }

  @Test void cachedSourceDoesNotRenewCoverageWhenRunnerPollsItAgain() throws Exception {
    var store = store(new AtomicReference<>(UTC));
    var spec = spec();
    store.create("cached-source", spec);
    running(store, "cached-source");
    store.recordMeasurementTimeline("cached-source", timeline(120, 150, false));
    var tree = (com.fasterxml.jackson.databind.node.ObjectNode) json.readTree(Files.readString(
        Path.of("../common-model/src/test/resources/coordinated-v2/protocol.json")));
    tree.set("controlSettings", json.valueToTree(new ru.nsu.replicarecovery.model.ControlSettingsSnapshot(spec.slo(), spec.recovery())));
    tree.put("controlHash", ru.nsu.replicarecovery.runner.config.NormalizedControlConfig.controlHash(spec));
    var source = json.treeToValue(tree, ru.nsu.replicarecovery.model.ObservationSnapshotV2.class);
    store.appendMetricV2("cached-source", row(UTC, 80.0), 0, null, source, 0L);
    store.appendMetricV2("cached-source", row(UTC, 80.0), nanos(4), null, source, 0L);
    store.transition("cached-source", ExperimentState.STOPPING);
    store.transition("cached-source", ExperimentState.CLEANING_UP);
    store.finish("cached-source", CleanupResult.ok());
    assertThat(store.measurementSummary("cached-source").sampleCoverageSeconds()).isEqualTo(6);
    assertThat(store.measurementSummary("cached-source").missingSampleSeconds()).isEqualTo(114);
  }

  @Test void rollbackPreservesActualUtcAndRecoveryCompletionDoesNotShortenH() throws Exception {
    var now = new AtomicReference<>(UTC);
    var store = store(now);
    store.create("rollback", spec());
    running(store, "rollback");
    var timeline = timeline(120, 150, true);
    now.set(UTC.minusSeconds(150));
    store.recordMeasurementTimeline("rollback", timeline);
    constantTrace(store, "rollback", 120, 120.0);
    store.appendMetricV2("rollback", row(UTC.minusSeconds(120), 80.0), nanos(120));
    store.transition("rollback", ExperimentState.STOPPING);
    store.transition("rollback", ExperimentState.CLEANING_UP);
    store.recordMeasurementTimeline("rollback", timeline);
    var result = store.finish("rollback", CleanupResult.ok());
    assertThat(result.recoveryTimeSeconds()).isEqualTo(60);
    assertThat(result.observedDurationSeconds()).isEqualTo(120);
    assertThat(result.totalDurationSeconds()).isEqualTo(150);
    assertThat(result.finishedAt()).isEqualTo(now.get());
    assertThat(store.get("rollback").timeline()).isEqualTo(timeline);
    assertThat(store.get("rollback").updatedAt()).isBefore(UTC);
    var measurement = json.readTree(root.resolve("rollback/measurement-summary.json").toFile());
    assertThat(measurement.path("coveredDurationSeconds").asDouble()).isEqualTo(120);
    assertThat(measurement.path("missingDurationSeconds").asDouble()).isZero();
    assertThat(Files.readString(root.resolve("rollback/metrics.csv"))).contains("2026-11-29T23:58:00Z");
  }

  @Test void partialCoverageDoesNotGrowDuringCleanupOrBecomeSuccessful() throws Exception {
    var now = new AtomicReference<>(UTC);
    var store = store(now);
    store.create("partial", spec());
    running(store, "partial");
    store.recordMeasurementTimeline("partial", timeline(40, 200, false));
    constantTrace(store, "partial", 40, 80.0);
    store.transition("partial", ExperimentState.STOPPING);
    store.transition("partial", ExperimentState.CLEANING_UP);
    var result = store.finish("partial", CleanupResult.ok());
    assertThat(result.finalState()).isEqualTo(ExperimentState.FAILED);
    assertThat(result.reason()).isEqualTo("MEASUREMENT_INCOMPLETE");
    assertThat(result.recoveryTimeSeconds()).isNull();
    assertThat(result.missingLatencySeconds()).isEqualTo(80);
    var measurement = json.readTree(root.resolve("partial/measurement-summary.json").toFile());
    assertThat(measurement.path("coveredDurationSeconds").asDouble()).isEqualTo(40);
    assertThat(measurement.path("missingDurationSeconds").asDouble()).isEqualTo(80);
    store.create("failed", spec());
    running(store, "failed");
    store.recordMeasurementTimeline("failed", timeline(40, 200, false));
    store.planOutcome("failed", ExperimentOutcome.FAILED, "LOAD_METRICS_UNAVAILABLE");
    assertThat(store.finish("failed", CleanupResult.ok()).reason()).isEqualTo("LOAD_METRICS_UNAVAILABLE");
  }

  @Test void noRecoveryControlHasNoRecoveryDurationAndEarlyFailureHasFullMissingH() throws Exception {
    var now = new AtomicReference<>(UTC);
    var store = store(now);
    store.create("control", spec());
    running(store, "control");
    var mark = mark(0);
    var timeline = new MeasurementTimeline.Snapshot(Duration.ofSeconds(120), mark, null, null, null,
        null, mark, mark(120), mark(150));
    store.recordMeasurementTimeline("control", timeline);
    store.appendMetricV2("control", row(UTC, 80.0), 0);
    store.transition("control", ExperimentState.STOPPING);
    store.transition("control", ExperimentState.CLEANING_UP);
    assertThat(store.finish("control", CleanupResult.ok()).recoveryTimeSeconds()).isNull();
    store.create("early", spec());
    store.planOutcome("early", ExperimentOutcome.FAILED, "PREPARATION_FAILED");
    assertThat(store.finish("early", CleanupResult.ok()).reason()).isEqualTo("PREPARATION_FAILED");
    assertThat(json.readTree(root.resolve("early/measurement-summary.json").toFile())
        .path("missingDurationSeconds").asDouble()).isEqualTo(120);
  }

  @Test void metricElapsedOrderingAndRestartDedupPreserveSignedUnknownControlFacts() throws Exception {
    var now = new AtomicReference<>(UTC);
    var store = store(now);
    store.create("points", spec());
    var control = new ControlStatusV2(2, "execution", ControlStatusV2.Phase.TRACKING,
        ControlStatusV2.AdmissionState.WITHIN_LIMIT, new ControlStatusV2.Limits(1_048_576, 2), null,
        1, 2, null, new ControlStatusV2.Progress(100L, -12.5, true, 10, "tasks"), List.of(), List.of());
    store.appendMetricV2("points", row(UTC, null), 10, control);
    store = store(now);
    store.appendMetricV2("points", row(UTC, null), 10, control);
    final var restarted = store;
    assertThatThrownBy(() -> restarted.appendMetricV2("points", row(UTC, 100.0), 10, control))
        .hasMessageContaining("conflicting duplicate");
    assertThatThrownBy(() -> restarted.appendMetricV2("points", row(UTC, null), 9, control))
        .hasMessageContaining("increase");
    var point = json.readValue(Files.readString(root.resolve("points/metrics-v2.jsonl")).trim(), V2MetricSample.class);
    assertThat(point.controlStatus().applied()).isNull();
    assertThat(point.controlStatus().progress().netBytesPerSecond()).isEqualTo(-12.5);
    assertThat(Files.readAllLines(root.resolve("points/metrics.csv"))).hasSize(2);
  }

  @Test void immutableTimelineMarksSurviveRestartAndOldJsonLacksTimeline() throws Exception {
    var now = new AtomicReference<>(UTC);
    var store = store(now);
    store.create("timeline", spec());
    var initial = timeline(40, 40, false);
    store.recordMeasurementTimeline("timeline", initial);
    store = store(now);
    assertThat(store.get("timeline").timeline()).isEqualTo(initial);
    var changed = new MeasurementTimeline.Snapshot(Duration.ofSeconds(120), mark(1), null, null, null,
        null, null, mark(40), mark(50));
    final var restarted = store;
    assertThatThrownBy(() -> restarted.recordMeasurementTimeline("timeline", changed)).hasMessageContaining("overwritten");
    var path = root.resolve("timeline/experiment.json");
    var tree = (com.fasterxml.jackson.databind.node.ObjectNode) json.readTree(path.toFile());
    tree.remove("timeline");
    json.writeValue(path.toFile(), tree);
    assertThat(store.get("timeline").timeline()).isNull();
  }

  @Test void markersKeepSeparateClockDomainsAndDeduplicateTheFirstSuccessfulExchange() throws Exception {
    var now = new AtomicReference<>(UTC);
    var store = store(now);
    store.create("markers", spec());
    var source = new SourceMarkerV2(2, "load", "source", "h-start", SourceMarkerV2.Kind.H_START,
        5000, UTC.plusSeconds(100), 10, 9);
    Map<String, Object> exchange = Map.of("eventId", "markers:H_START", "sourceMarker", source,
        "runnerBeforeElapsedNanos", 10L, "runnerAfterElapsedNanos", 20L, "runnerBeforeUtc", UTC,
        "runnerAfterUtc", UTC.minusSeconds(1), "rttNanos", 10L);
    store.appendMeasurementMarker("markers", exchange);
    store = store(now);
    store.appendMeasurementMarker("markers", exchange);
    assertThat(Files.readAllLines(root.resolve("markers/measurement-markers.jsonl"))).hasSize(1);
    var changed = new java.util.HashMap<>(exchange);
    changed.put("rttNanos", 11L);
    final var restarted = store;
    assertThatThrownBy(() -> restarted.appendMeasurementMarker("markers", changed))
        .hasMessageContaining("transport bounds");
    changed.put("runnerAfterElapsedNanos", 21L);
    assertThatThrownBy(() -> restarted.appendMeasurementMarker("markers", changed))
        .hasMessageContaining("conflicting duplicate");
  }

  @Test void throttleTraceUsesOnlyConfirmedAppliedLimitsBeforeActualRecoveryFinish() throws Exception {
    var now = new AtomicReference<>(UTC);
    var store = store(now);
    store.create("throttle", spec());
    running(store, "throttle");
    store.recordMeasurementTimeline("throttle", timeline(120, 150, true));
    store.appendMetricV2("throttle", row(UTC, 80.0), 0, applied(100));
    store.appendMetricV2("throttle", row(UTC.minusSeconds(60), 80.0), nanos(60), applied(200));
    store.transition("throttle", ExperimentState.STOPPING);
    store.transition("throttle", ExperimentState.CLEANING_UP);
    var summary = store.finish("throttle", CleanupResult.ok());
    assertThat(summary.meanThrottleBytesPerSecond()).isEqualTo(100);
    assertThat(summary.minThrottleBytesPerSecond()).isEqualTo(100);
    assertThat(summary.maxThrottleBytesPerSecond()).isEqualTo(100);
  }

  @Test void lifecycleCoverageDoesNotClaimThatMissingLatencyOrSamplesWereObserved() throws Exception {
    var now = new AtomicReference<>(UTC);
    var store = store(now);
    store.create("late-samples", spec());
    running(store, "late-samples");
    store.recordMeasurementTimeline("late-samples", timeline(120, 150, false));
    store.appendMetricV2("late-samples", row(UTC.plusSeconds(500), null), nanos(30));
    store.transition("late-samples", ExperimentState.STOPPING);
    store.transition("late-samples", ExperimentState.CLEANING_UP);
    var summary = store.finish("late-samples", CleanupResult.ok());
    assertThat(summary.produceP99Ms()).isNull();
    assertThat(summary.missingLatencySeconds()).isEqualTo(120);
    assertThat(summary.observedDurationSeconds()).isEqualTo(6);
    assertThat(summary.meanThrottleBytesPerSecond()).isNull();
    var measurement = json.readTree(root.resolve("late-samples/measurement-summary.json").toFile());
    assertThat(measurement.path("coveredDurationSeconds").asDouble()).isEqualTo(120);
    assertThat(measurement.path("sampleCoverageSeconds").asDouble()).isEqualTo(6);
    assertThat(measurement.path("missingSampleSeconds").asDouble()).isEqualTo(114);
    assertThat(measurement.path("sloDataComplete").asBoolean()).isFalse();
    assertThat(measurement.path("requestCohortAggregation").asText()).isEqualTo("SOURCE_MARKER_REQUEST_COUNTS");
    assertThat(measurement.path("requestOutcomes").path("available").asBoolean()).isFalse();
  }

  @Test void aPostCleanupObservedClockCannotSubstituteForTheMissingMeasurementStop() throws Exception {
    var now = new AtomicReference<>(UTC);
    var store = store(now);
    store.create("missing-stop", spec());
    running(store, "missing-stop");
    store.recordMeasurementTimeline("missing-stop", new MeasurementTimeline.Snapshot(Duration.ofSeconds(120),
        mark(0), null, null, null, null, null, null, mark(200)));
    store.appendMetricV2("missing-stop", row(UTC, 80.0), 0);
    store.transition("missing-stop", ExperimentState.STOPPING);
    store.transition("missing-stop", ExperimentState.CLEANING_UP);
    assertThat(store.finish("missing-stop", CleanupResult.ok()).reason()).isEqualTo("MEASUREMENT_INCOMPLETE");
    assertThat(json.readTree(root.resolve("missing-stop/measurement-summary.json").toFile())
        .path("coveredDurationSeconds").asDouble()).isZero();
    assertThat(json.readTree(root.resolve("missing-stop/measurement-summary.json").toFile())
        .path("qualityFlags").toString()).contains("STOP_MARK_MISSING");
  }

  private static ControlStatusV2 applied(long rate) {
    var limits = new ControlStatusV2.Limits(rate, 2);
    return new ControlStatusV2(2, "execution", ControlStatusV2.Phase.TRACKING,
        ControlStatusV2.AdmissionState.WITHIN_LIMIT, limits, limits, 1, 1, null, null, List.of(), List.of());
  }

  private static void constantTrace(FileExperimentResultStore store, String id, int seconds, Double p99) {
    for (int second = 0; second < seconds; second += 2) store.appendMetricV2(id, row(UTC, p99), nanos(second));
  }

  private FileExperimentResultStore store(AtomicReference<Instant> now) {
    var clock = org.mockito.Mockito.mock(Clock.class);
    org.mockito.Mockito.when(clock.instant()).thenAnswer(ignored -> now.get());
    return new FileExperimentResultStore(root, clock);
  }
  private ExperimentSpec spec() throws Exception {
    var base = new ExperimentSpecLoader().load(new String(getClass().getResourceAsStream("/coordinated-v2/normalized.json")
        .readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
    return new ExperimentSpec(2, base.name(), base.timeout(), base.seed(), base.slo(), base.load(), base.recovery(),
        base.resources(), base.fault(), new MeasurementSpec(Duration.ofSeconds(120), Duration.ofSeconds(30),
            MeasurementSpec.PhaseAnchor.RECOVERY_STARTED, false));
  }
  private static void running(FileExperimentResultStore store, String id) {
    for (var state : List.of(ExperimentState.VALIDATING, ExperimentState.PREPARING, ExperimentState.WARMING_UP,
        ExperimentState.RUNNING)) store.transition(id, state);
  }
  private static MeasurementTimeline.Snapshot timeline(long stopped, long now, boolean recoveryFinished) {
    return new MeasurementTimeline.Snapshot(Duration.ofSeconds(120), mark(0), recoveryFinished ? mark(0) : null,
        null, null, recoveryFinished ? mark(60) : null, null, mark(stopped), mark(now));
  }
  private static MeasurementTimeline.Mark mark(long elapsedSeconds) {
    return new MeasurementTimeline.Mark(UTC.minusSeconds(elapsedSeconds), nanos(elapsedSeconds));
  }
  private static long nanos(long seconds) { return Duration.ofSeconds(seconds).toNanos(); }
  private static ExperimentMetricRow row(Instant utc, Double p99) {
    return new ExperimentMetricRow(utc, p99, 0, 100, 99, 1_048_576,
        null, null, 1, false, null, null, null, null);
  }
}
