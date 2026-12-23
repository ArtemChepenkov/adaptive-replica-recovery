package ru.nsu.replicarecovery.runner.lifecycle;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.nio.file.Files;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.nsu.replicarecovery.model.*;
import ru.nsu.replicarecovery.runner.client.*;
import ru.nsu.replicarecovery.runner.config.NormalizedControlConfig;
import ru.nsu.replicarecovery.runner.config.ExperimentSpecLoader;
import ru.nsu.replicarecovery.runner.lab.*;
import ru.nsu.replicarecovery.runner.results.FileExperimentResultStore;

class CoordinatedExperimentLifecycleTest {
  @TempDir Path directory;

  @Test
  void earlyRecoveryFinishKeepsLoadMetricsAndProfilesUntilCommonHorizon() throws Exception {
    var f = new Fixture(false);
    try (var runner = f.runner()) {
      var id = runner.start(f.spec).id();
      var record = runner.completion(id).get(15, TimeUnit.SECONDS);
      assertThat(record.state()).isEqualTo(ExperimentState.COMPLETED);
      assertThat(Duration.between(record.faultAt(), record.recoveryFinishedAt())).isEqualTo(Duration.ofSeconds(60));
      assertThat(Duration.between(record.faultAt(), record.measurementEndedAt())).isEqualTo(Duration.ofSeconds(120));
      assertThat(f.calls).contains("profile90", "source.H_START", "source.H_END", "source.PHASE_ACTIVATION");
      assertThat(runner.metrics(id)).hasSizeGreaterThanOrEqualTo(100);
      assertThat(f.nanos.get()).isGreaterThan(Duration.ofSeconds(120).toNanos());
      assertThat(directory.resolve(id).resolve("control-status-final.json")).doesNotExist();
    }
  }

  @Test
  void retainsRestoreCountersSeparatelyWithoutExtendingHOrMetricSamples() throws Exception {
    var f = new Fixture(false);
    f.finalTelemetry = true;
    f.finalStoppingPolls = 1;
    try (var runner = f.runner()) {
      var id = runner.start(f.spec).id();
      var record = runner.completion(id).get(15, TimeUnit.SECONDS);
      assertThat(record.state()).isEqualTo(ExperimentState.COMPLETED);
      var document = new com.fasterxml.jackson.databind.ObjectMapper().readTree(
          Files.readString(directory.resolve(id).resolve("control-status-final.json")));
      assertThat(document.path("runnerExperimentId").asText()).isEqualTo(id);
      assertThat(document.path("executionId").asText()).isEqualTo("task");
      assertThat(document.path("controlStatus").path("configWrites").path("invocationAttempts").longValue()).isEqualTo(4);
      assertThat(record.timeline().measurementStopped().elapsedNanos()).isEqualTo(Duration.ofSeconds(120).toNanos());
      assertThat(record.timeline().coveredDuration()).isEqualTo(Duration.ofSeconds(120));
      assertThat(f.markers.get(SourceMarkerV2.Kind.H_END).sourceElapsedNanos()
          - f.markers.get(SourceMarkerV2.Kind.H_START).sourceElapsedNanos()).isEqualTo(Duration.ofSeconds(120).toNanos());
      assertThat(runner.metricsV2(id)).allSatisfy(sample -> {
        assertThat(sample.runnerElapsedNanos()).isLessThan(record.timeline().measurementStopped().elapsedNanos());
        if (sample.controlStatus() != null) assertThat(sample.controlStatus().configWrites().invocationAttempts()).isEqualTo(2);
      });
      assertThat(document.has("runnerElapsedNanos")).isFalse();
      assertThat(f.calls).contains("recovery.restore", "lab.cleanup");
    }
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings = {"foreign", "failed", "pending", "phase", "restore", "lab"})
  void failedOrUnconfirmedCleanupCannotPublishAFinalControlSnapshot(String problem) throws Exception {
    var f = new Fixture(false);
    f.finalTelemetry = true;
    f.finalReadoutProblem = problem;
    f.cleanupFails = problem.equals("lab");
    try (var runner = f.runner()) {
      var id = runner.start(f.spec).id();
      var record = runner.completion(id).get(15, TimeUnit.SECONDS);
      assertThat(directory.resolve(id).resolve("control-status-final.json")).doesNotExist();
      assertThat(record.timeline().measurementStopped().elapsedNanos()).isEqualTo(Duration.ofSeconds(120).toNanos());
    }
  }

  @Test
  void earlyControlFailureDoesNotInventAnUnobservedSuccessfulTail() throws Exception {
    var f = new Fixture(false);
    f.failControlAt = 40;
    try (var runner = f.runner()) {
      var id = runner.start(f.spec).id();
      var record = runner.completion(id).get(15, TimeUnit.SECONDS);
      assertThat(record.state()).isEqualTo(ExperimentState.FAILED);
      assertThat(Duration.between(record.faultAt(), record.measurementEndedAt())).isEqualTo(Duration.ofSeconds(40));
      assertThat(f.calls).doesNotContain("profile90");
    }
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings = {"planned", "submitted", "completed", "successful", "source"})
  void counterRegressionOrHardSourceResetFailsTheHorizonWithoutStitching(String changed) throws Exception {
    var f = new Fixture(false);
    f.regression = changed;
    try (var runner = f.runner()) {
      var id = runner.start(f.spec).id();
      var record = runner.completion(id).get(15, TimeUnit.SECONDS);
      assertThat(record.state()).isEqualTo(ExperimentState.FAILED);
      assertThat(Duration.between(record.faultAt(), record.measurementEndedAt())).isEqualTo(Duration.ofSeconds(40));
      assertThat(f.calls).doesNotContain("profile90");
    }
  }

  @Test
  void noRecoveryControlUsesAnExplicitPhaseAnchorWithoutInventedRecovery() throws Exception {
    var f = new Fixture(true);
    try (var runner = f.runner()) {
      var id = runner.start(f.spec).id();
      var record = runner.completion(id).get(15, TimeUnit.SECONDS);
      assertThat(record.state()).isEqualTo(ExperimentState.COMPLETED);
      assertThat(record.recoveryStartedAt()).isNull();
      assertThat(record.recoveryFinishedAt()).isNull();
      assertThat(f.calls).doesNotContain("recovery.start").contains("verify.no-recovery", "profile90");
    }
  }

  @Test
  void unfinishedRecoveryAtHIsTimeoutAndCleanupStillRestoresTheLab() throws Exception {
    var f = new Fixture(false);
    f.neverCompletes = true;
    try (var runner = f.runner()) {
      var id = runner.start(f.spec).id();
      var record = runner.completion(id).get(15, TimeUnit.SECONDS);
      assertThat(record.state()).isEqualTo(ExperimentState.FAILED);
      assertThat(record.reason()).contains("HORIZON");
      assertThat(f.calls).contains("recovery.stop", "lab.cleanup");
      assertThat(record.recoveryFinishedAt()).isNull();
    }
  }

  @Test
  void utcRollbackDoesNotChangeTheHorizonAndFailedCleanupBlocksAnotherStart() throws Exception {
    var f = new Fixture(false);
    f.rollbackUtc = true;
    f.cleanupFails = true;
    try (var runner = f.runner()) {
      var id = runner.start(f.spec).id();
      assertThat(runner.completion(id).get(15, TimeUnit.SECONDS).state()).isEqualTo(ExperimentState.FAILED);
      assertThat(f.markers.get(SourceMarkerV2.Kind.H_END).sourceElapsedNanos()
          - f.markers.get(SourceMarkerV2.Kind.H_START).sourceElapsedNanos()).isEqualTo(Duration.ofSeconds(120).toNanos());
      assertThatThrownBy(() -> runner.start(f.spec)).isInstanceOf(ExperimentCoordinator.BusyException.class);
    }
  }

  private final class Fixture {
    final AtomicLong nanos = new AtomicLong();
    final List<String> calls = new ArrayList<>();
    final Map<SourceMarkerV2.Kind, SourceMarkerV2> markers = new EnumMap<>(SourceMarkerV2.Kind.class);
    final ExperimentSpec spec;
    final Clock clock = new Clock() {
      @Override public ZoneId getZone() { return ZoneOffset.UTC; }
      @Override public Clock withZone(ZoneId zone) { return this; }
      @Override public Instant instant() {
        return Instant.parse("2026-11-30T00:00:00Z").plusNanos(nanos.get())
            .minusSeconds(rollbackUtc && seconds() >= 30 ? 3600 : 0);
      }
    };
    boolean running;
    boolean startedRecovery;
    boolean profile90;
    boolean neverCompletes;
    boolean rollbackUtc;
    boolean cleanupFails;
    boolean finalTelemetry;
    boolean afterRestore;
    int finalStoppingPolls;
    String finalReadoutProblem = "";
    long failControlAt = Long.MAX_VALUE;
    long drainAt = Long.MAX_VALUE;
    long sequence;
    String regression;

    Fixture(boolean control) throws Exception {
      var template = new ExperimentSpecLoader().load(new String(getClass().getResourceAsStream("/coordinated-v2/normalized.json")
          .readAllBytes(), StandardCharsets.UTF_8));
      spec = new ExperimentSpec(2, "lifecycle", Duration.ofMinutes(10), 42, template.slo(),
          new LoadSpec(LoadMode.CONSTANT, 128, List.of(new LoadSegment(Duration.ofSeconds(120), 100))),
          template.recovery(), template.resources(), new FaultSpec(template.fault().action(), template.fault().target(), Duration.ZERO),
          new MeasurementSpec(Duration.ofSeconds(120), Duration.ofSeconds(5), MeasurementSpec.PhaseAnchor.RECOVERY_STARTED, control));
    }

    long seconds() { return nanos.get() / 1_000_000_000; }
    final LoadGeneratorClient load = new LoadGeneratorClient() {
      @Override public LoadStatus start(ExperimentSpec ignored) { running = true; return status(); }
      @Override public LoadStatus status() {
        boolean complete = !running && nanos.get() >= drainAt;
        return new LoadStatus(running ? "RUNNING" : complete ? "COMPLETED" : "DRAINING", "load", complete, complete ? 0 : 1, null);
      }
      @Override public LoadStatus stop() { running = false; drainAt = nanos.get(); return status(); }
      @Override public LoadMetricsSnapshot metrics() { throw new AssertionError("V2 must use the versioned source"); }
      @Override public ObservationSnapshotV2 observationsV2() {
        var aggregate = new ObservationSnapshotV2.Aggregates(100, 100, 0, 10.0, 100.0, 1000.0, 50.0, Map.of());
        boolean regressed = seconds() >= 40;
        return new ObservationSnapshotV2(2, "load", regressed && "source".equals(regression) ? "restarted" : "source",
            ++sequence, clock.instant(), nanos.get(),
            NormalizedControlConfig.controlHash(spec), new ControlSettingsSnapshot(spec.slo(), spec.recovery()), aggregate, List.of(),
            new ObservationSnapshotV2.Rates(400000 - (regressed && "planned".equals(regression) ? 1 : 0),
                300000 - (regressed && "submitted".equals(regression) ? 1 : 0),
                200000 - (regressed && "completed".equals(regression) ? 1 : 0),
                100000 - (regressed && "successful".equals(regression) ? 1 : 0), 100, 100, 100, 100),
            new ObservationSnapshotV2.Pending(0, null), null, null, List.of(), Map.of(), List.of());
      }
      @Override public SourceMarkerV2 activatePhases(String id) { return marker(id, SourceMarkerV2.Kind.PHASE_ACTIVATION); }
      @Override public SourceMarkerV2 captureMeasurementMarker(String id, SourceMarkerV2.Kind kind) { return marker(id, kind); }
      private SourceMarkerV2 marker(String id, SourceMarkerV2.Kind kind) {
        calls.add("source." + kind);
        var marker = markers.computeIfAbsent(kind, ignored -> new SourceMarkerV2(2, "load", "source", id, kind,
            nanos.get(), clock.instant(), seconds() * 100, seconds() * 100));
        if (kind == SourceMarkerV2.Kind.H_END) { running = false; drainAt = nanos.get() + 2_000_000_000L; }
        return marker;
      }
    };
    final CruiseControlClient cruise = new CruiseControlClient() {
      @Override public String startRecovery(ExperimentSpec ignored) { calls.add("recovery.start"); startedRecovery = true; return "task"; }
      @Override public void verifyNoRecoveryControl() { calls.add("verify.no-recovery"); }
      @Override public RecoveryControlStatus status() {
        boolean complete = startedRecovery && !neverCompletes && seconds() >= 60;
        ControlStatusV2 extension = null;
        if (finalTelemetry) {
          var limits = new ControlStatusV2.Limits(1_048_576, 2);
          var phase = afterRestore && !finalReadoutProblem.equals("phase")
              ? finalStoppingPolls-- > 0 ? ControlStatusV2.Phase.STOPPING : ControlStatusV2.Phase.STOPPED
              : ControlStatusV2.Phase.TRACKING;
          extension = new ControlStatusV2(2, afterRestore && finalReadoutProblem.equals("foreign") ? "foreign" : "task",
              phase, ControlStatusV2.AdmissionState.WITHIN_LIMIT, limits,
              phase == ControlStatusV2.Phase.STOPPED ? null : limits, 0, 0, null, null, List.of(), List.of(), null, null,
              List.of(), afterRestore ? new ControlStatusV2.ConfigWrites(4L, 4L, 8L, 0L,
                  finalReadoutProblem.equals("pending") ? 3L : 4L, 0L)
                  : new ControlStatusV2.ConfigWrites(2L, 2L, 4L, 0L, 2L, 0L));
        }
        return new RecoveryControlStatus(complete, seconds() >= failControlAt
            || afterRestore && finalReadoutProblem.equals("failed"), !complete, 1_048_576,
            complete ? 0L : 100L, 1L, complete ? 0 : 1, complete, "CONTROL_TEST", Map.of(), extension);
      }
      @Override public void stopRecovery() { calls.add("recovery.stop"); }
      @Override public void restoreRecoverySettings() {
        calls.add("recovery.restore"); afterRestore = true;
        if (finalReadoutProblem.equals("restore")) throw new IllegalStateException("restore failed");
      }
    };
    final LabController lab = new LabController() {
      @Override public LabValidation validate(ExperimentSpec ignored) { return LabValidation.ok(); }
      @Override public void prepare(ExperimentSpec ignored) { }
      @Override public void injectFault(FaultSpec ignored) { calls.add("fault"); }
      @Override public void activatePhases() { calls.add("lab.phases"); }
      @Override public void tick() {
        if (!profile90 && calls.contains("lab.phases") && seconds() >= 90) { profile90 = true; calls.add("profile90"); }
      }
      @Override public CleanupResult cleanup() {
        calls.add("lab.cleanup"); nanos.addAndGet(3_000_000_000L);
        return new CleanupResult(true, !cleanupFails, cleanupFails ? List.of("test cleanup failure") : List.of());
      }
    };

    ExperimentCoordinator runner() {
      return new ExperimentCoordinator(new FileExperimentResultStore(directory, clock), load, cruise,
          () -> new PrometheusClient.ResourceMetrics(null, null, null), lab, clock, Duration.ofSeconds(1), Duration.ofSeconds(3),
          nanos::get, duration -> nanos.addAndGet(duration.toNanos()), false);
    }
  }
}
