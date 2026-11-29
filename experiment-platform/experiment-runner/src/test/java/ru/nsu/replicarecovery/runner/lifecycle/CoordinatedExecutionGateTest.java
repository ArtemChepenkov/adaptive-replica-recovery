package ru.nsu.replicarecovery.runner.lifecycle;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import ru.nsu.replicarecovery.model.ExperimentSpec;
import ru.nsu.replicarecovery.runner.client.CruiseControlClient;
import ru.nsu.replicarecovery.runner.client.LoadGeneratorClient;
import ru.nsu.replicarecovery.runner.client.PrometheusClient;
import ru.nsu.replicarecovery.runner.lab.LabController;
import ru.nsu.replicarecovery.runner.results.ExperimentResultStore;

class CoordinatedExecutionGateTest {
  @Test void doesNotSilentlyExecuteVersionTwoThroughTheOldPipeline() {
    var spec = mock(ExperimentSpec.class);
    when(spec.schemaVersion()).thenReturn(2);
    var store = mock(ExperimentResultStore.class);
    var load = mock(LoadGeneratorClient.class);
    var cruise = mock(CruiseControlClient.class);
    var monitor = mock(PrometheusClient.class);
    var lab = mock(LabController.class);
    try (var coordinator = new ExperimentCoordinator(store, load, cruise, monitor, lab,
        Clock.systemUTC(), Duration.ofSeconds(1), Duration.ofSeconds(5))) {
      assertThatThrownBy(() -> coordinator.start(spec)).isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("schemaVersion 2 execution is not enabled");
      verifyNoInteractions(store, load, cruise, monitor, lab);
    }
  }
}
