package ru.nsu.replicarecovery.runner.lifecycle;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Duration;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.nsu.replicarecovery.model.*;
import ru.nsu.replicarecovery.runner.client.CruiseControlClient;
import ru.nsu.replicarecovery.runner.client.LoadGeneratorClient;
import ru.nsu.replicarecovery.runner.client.PrometheusClient;
import ru.nsu.replicarecovery.runner.lab.LabController;
import ru.nsu.replicarecovery.runner.results.FileExperimentResultStore;
import ru.nsu.replicarecovery.runner.config.ExperimentSpecLoader;
import ru.nsu.replicarecovery.runner.lab.LabValidation;
import ru.nsu.replicarecovery.runner.lab.CleanupResult;

class CoordinatedExecutionGateTest {
  @TempDir Path directory;
  @Test void doesNotSendRecoveryThroughLegacyClientsWithoutAVersionTwoSource() throws Exception {
    var template = new ExperimentSpecLoader().load(new String(getClass().getResourceAsStream("/coordinated-v2/normalized.json")
        .readAllBytes(), StandardCharsets.UTF_8));
    var spec = new ExperimentSpec(2, "legacy-client-gate", Duration.ofHours(1), template.seed(), template.slo(),
        new LoadSpec(LoadMode.CONSTANT, 128, List.of(new LoadSegment(template.measurement().horizon(), 10))),
        template.recovery(), template.resources(), new FaultSpec(template.fault().action(), template.fault().target(), Duration.ZERO),
        template.measurement());
    var load = new LoadGeneratorClient() {
      private boolean running;
      @Override public LoadStatus start(ExperimentSpec ignored) { running = true; return status(); }
      @Override public LoadStatus status() { return new LoadStatus(running ? "RUNNING" : "STOPPED", "load", !running, 0, null); }
      @Override public LoadStatus stop() { running = false; return status(); }
      @Override public LoadMetricsSnapshot metrics() { throw new AssertionError("V2 must not silently use legacy metrics"); }
    };
    var cruise = mock(CruiseControlClient.class);
    var monitor = mock(PrometheusClient.class);
    var lab = mock(LabController.class);
    when(lab.validate(spec)).thenReturn(LabValidation.ok());
    when(lab.cleanup()).thenReturn(new CleanupResult(true, true, List.of()));
    try (var coordinator = new ExperimentCoordinator(new FileExperimentResultStore(directory, Clock.systemUTC()), load, cruise, monitor, lab,
        Clock.systemUTC(), Duration.ofMillis(10), Duration.ofSeconds(5))) {
      String id = coordinator.start(spec).id();
      assertThat(coordinator.completion(id).get(10, TimeUnit.SECONDS).state()).isEqualTo(ExperimentState.FAILED);
      assertThat(coordinator.events(id).toString()).contains("metrics schemaVersion 2");
      verifyNoInteractions(cruise, monitor);
    }
  }
}
