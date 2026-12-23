package ru.nsu.replicarecovery.runner.lifecycle;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.nsu.replicarecovery.model.ControlSettingsSnapshot;
import ru.nsu.replicarecovery.model.ExperimentSpec;
import ru.nsu.replicarecovery.model.ExperimentState;
import ru.nsu.replicarecovery.model.LoadMetricsSnapshot;
import ru.nsu.replicarecovery.runner.client.CruiseControlClient;
import ru.nsu.replicarecovery.runner.client.LoadGeneratorClient;
import ru.nsu.replicarecovery.runner.client.PrometheusClient;
import ru.nsu.replicarecovery.runner.client.RecoveryControlStatus;
import ru.nsu.replicarecovery.runner.config.ExperimentSpecLoader;
import ru.nsu.replicarecovery.runner.lab.CleanupResult;
import ru.nsu.replicarecovery.runner.lab.LabController;
import ru.nsu.replicarecovery.runner.lab.LabValidation;
import ru.nsu.replicarecovery.runner.results.FileExperimentResultStore;

class EarlyTelemetryTest {
  @TempDir Path root;

  @Test
  void observesTheFaultAndTheBlockedRecoveryRequestBeforeHandingOffToTheNormalLoop() throws Exception {
    Fixture fixture = new Fixture();
    AtomicInteger phase = new AtomicInteger();
    CountDownLatch faultSamples = new CountDownLatch(2);
    CountDownLatch recoverySamples = new CountDownLatch(2);
    when(fixture.cruise.observeBeforeRecovery(any())).thenAnswer(invocation -> {
      fixture.observations.incrementAndGet();
      int current = phase.get();
      if (current == 1) faultSamples.countDown();
      if (current == 2) recoverySamples.countDown();
      return observation(current == 0 ? 0 : 2, current == 0);
    });
    doAnswer(invocation -> {
      phase.set(1);
      assertThat(faultSamples.await(2, TimeUnit.SECONDS)).isTrue();
      return null;
    }).when(fixture.lab).injectFault(any());
    when(fixture.cruise.startRecovery(any())).thenAnswer(invocation -> {
      phase.set(2);
      assertThat(recoverySamples.await(2, TimeUnit.SECONDS)).isTrue();
      return "task-1";
    });

    try (var coordinator = fixture.coordinator()) {
      String id = coordinator.start(fixture.spec).id();
      assertThat(coordinator.completion(id).get(5, TimeUnit.SECONDS).state()).isEqualTo(ExperimentState.COMPLETED);
      var record = fixture.store.get(id);
      var rows = coordinator.metrics(id);
      assertThat(rows.get(0).timestamp()).isBefore(record.faultAt());
      assertThat(rows).anySatisfy(row -> {
        assertThat(row.timestamp()).isAfterOrEqualTo(record.faultAt()).isBefore(record.recoveryStartedAt());
        assertThat(row.criticalPartitions()).isEqualTo(2);
      }).anySatisfy(row -> {
        assertThat(row.timestamp()).isAfterOrEqualTo(record.recoveryStartedAt());
        assertThat(row.criticalPartitions()).isEqualTo(2);
      });
      for (int index = 1; index < rows.size(); index++) {
        assertThat(rows.get(index).timestamp()).isAfter(rows.get(index - 1).timestamp());
      }
      assertThat(coordinator.summary(id).missingRiskSeconds()).isZero();
      assertThat(coordinator.summary(id).riskDataComplete()).isTrue();
      assertThat(coordinator.summary(id).criticalPartitionSeconds()).isPositive();
      int stoppedAt = fixture.observations.get();
      Thread.sleep(50);
      assertThat(fixture.observations.get()).isEqualTo(stoppedAt);
      verify(fixture.lab).cleanup();
    }
  }

  @Test
  void collectorFailureInterruptsTheBlockedFaultAndStopsCollectionBeforeCleanup() throws Exception {
    Fixture fixture = new Fixture();
    when(fixture.cruise.observeBeforeRecovery(any())).thenAnswer(invocation -> {
      if (fixture.observations.incrementAndGet() > 1) throw new IllegalStateException("risk sample failed");
      return observation(0, true);
    });
    doAnswer(invocation -> {
      Thread.sleep(5000);
      return null;
    }).when(fixture.lab).injectFault(any());
    try (var coordinator = fixture.coordinator()) {
      String id = coordinator.start(fixture.spec).id();
      assertThat(coordinator.completion(id).get(5, TimeUnit.SECONDS).state()).isEqualTo(ExperimentState.FAILED);
      assertThat(coordinator.summary(id).reason()).isEqualTo("EARLY_TELEMETRY_FAILED");
      assertThat(coordinator.summary(id).cleanup().success()).isTrue();
      assertThat(coordinator.events(id).toString()).contains("risk sample failed");
      verify(fixture.cruise, never()).startRecovery(any());
      int stoppedAt = fixture.observations.get();
      Thread.sleep(50);
      assertThat(fixture.observations.get()).isEqualTo(stoppedAt);
    }
  }

  @Test
  void userCancellationJoinsTheCollectorBeforeStoppingTheLoad() throws Exception {
    Fixture fixture = new Fixture();
    CountDownLatch injected = new CountDownLatch(1);
    when(fixture.cruise.observeBeforeRecovery(any())).thenAnswer(invocation -> {
      fixture.observations.incrementAndGet();
      return observation(1, false);
    });
    doAnswer(invocation -> {
      injected.countDown();
      Thread.sleep(5000);
      return null;
    }).when(fixture.lab).injectFault(any());
    try (var coordinator = fixture.coordinator()) {
      String id = coordinator.start(fixture.spec).id();
      assertThat(injected.await(2, TimeUnit.SECONDS)).isTrue();
      coordinator.stop(id);
      assertThat(coordinator.completion(id).get(5, TimeUnit.SECONDS).state()).isEqualTo(ExperimentState.CANCELLED);
      int stoppedAt = fixture.observations.get();
      Thread.sleep(50);
      assertThat(fixture.observations.get()).isEqualTo(stoppedAt);
      assertThat(coordinator.summary(id).cleanup().success()).isTrue();
    }
  }

  @Test
  void backwardWallClockAfterJoinedCollectorFailsClosedWithUsefulDiagnostics() throws Exception {
    var instant = new java.util.concurrent.atomic.AtomicReference<>(Instant.parse("2026-12-05T08:00:00Z"));
    var backwardRead = new java.util.concurrent.atomic.AtomicBoolean();
    Clock controlled = mock(Clock.class);
    when(controlled.instant()).thenAnswer(invocation -> backwardRead.getAndSet(false)
        ? Instant.parse("2026-12-05T07:59:58Z") : instant.updateAndGet(value -> value.plusMillis(1)));
    when(controlled.getZone()).thenReturn(java.time.ZoneOffset.UTC);
    Fixture fixture = new Fixture(controlled);
    CountDownLatch collected = new CountDownLatch(1);
    var collector = new java.util.concurrent.atomic.AtomicReference<Thread>();
    when(fixture.cruise.observeBeforeRecovery(any())).thenAnswer(invocation -> {
      if (Thread.currentThread().getName().equals("experiment-early-telemetry")) {
        collector.set(Thread.currentThread());
        collected.countDown();
      }
      return observation(1, false);
    });
    when(fixture.cruise.startRecovery(any())).thenAnswer(invocation -> {
      assertThat(collected.await(2, TimeUnit.SECONDS)).isTrue();
      return "task-1";
    });
    PrometheusClient monitor = () -> {
      assertThat(collector.get()).isNotNull();
      assertThat(collector.get().isAlive()).isFalse();
      backwardRead.set(true);
      return new PrometheusClient.ResourceMetrics(1.0, 2.0, 3.0);
    };
    try (var coordinator = fixture.coordinator(monitor)) {
      String id = coordinator.start(fixture.spec).id();
      assertThat(coordinator.completion(id).get(5, TimeUnit.SECONDS).state()).isEqualTo(ExperimentState.FAILED);
      assertThat(coordinator.events(id).toString()).contains("metric clock did not advance", "previous=", "current=", "thread=experiment-worker");
      assertThat(coordinator.summary(id).cleanup().success()).isTrue();
      assertThat(collector.get().isAlive()).isFalse();
      var rows = coordinator.metrics(id);
      assertThat(rows).isNotEmpty();
      for (int i = 1; i < rows.size(); i++) {
        assertThat(rows.get(i).timestamp()).isAfter(rows.get(i - 1).timestamp());
      }
    }
  }

  private static RecoveryControlStatus observation(int critical, boolean safe) {
    return new RecoveryControlStatus(false, false, false, 20, null, null,
        critical, safe, "PRE_RECOVERY_OBSERVATION", Map.of());
  }

  private final class Fixture {
    final Clock clock;
    final FileExperimentResultStore store;
    final CruiseControlClient cruise = mock(CruiseControlClient.class);
    final LoadGeneratorClient load = mock(LoadGeneratorClient.class);
    final LabController lab = mock(LabController.class);
    final AtomicInteger observations = new AtomicInteger();
    final ExperimentSpec spec = new ExperimentSpecLoader().load("""
        schemaVersion: 1
        name: early-telemetry
        timeout: 30s
        slo: {produceP99Ms: 100, maxErrorRate: 0.01}
        load: {mode: CONSTANT, messageSizeBytes: 1024, schedule: [{duration: 30s, requestsPerSecond: 100}]}
        recovery: {throttlePolicy: AIMD, initialThrottleMiBps: 20, minThrottleMiBps: 1, maxThrottleMiBps: 100}
        resources: {profile: normal}
        fault: {action: STOP_BROKER, target: broker-2, at: 0s}
        """);

    Fixture() { this(Clock.systemUTC()); }

    Fixture(Clock clock) {
      this.clock = clock;
      store = new FileExperimentResultStore(root, clock);
      when(lab.validate(any())).thenReturn(LabValidation.ok());
      when(lab.cleanup()).thenReturn(CleanupResult.ok());
      var running = new LoadGeneratorClient.LoadStatus("RUNNING", "load-1", false, 0, null);
      when(load.start(any())).thenReturn(running);
      when(load.status()).thenReturn(running);
      when(load.stop()).thenReturn(new LoadGeneratorClient.LoadStatus("STOPPED", "load-1", true, 0, null));
      when(load.metrics()).thenAnswer(invocation -> {
        Instant now = clock.instant();
        return new LoadMetricsSnapshot(now.minusSeconds(1), now, now, 100, 10.0, 50.0, 90.0, 0,
            0, 100, 100, 102400, 0, new ControlSettingsSnapshot(spec.slo(), spec.recovery()));
      });
      when(cruise.status()).thenReturn(new RecoveryControlStatus(true, false, false, 20,
          0L, 1L, 0, true, "DONE", Map.of()));
    }

    ExperimentCoordinator coordinator() {
      return coordinator(() -> new PrometheusClient.ResourceMetrics(1.0, 2.0, 3.0));
    }

    ExperimentCoordinator coordinator(PrometheusClient monitor) {
      return new ExperimentCoordinator(store, load, cruise, monitor, lab, clock,
          Duration.ofMillis(10), Duration.ofSeconds(2));
    }
  }
}
