package ru.nsu.replicarecovery.runner.results;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.nsu.replicarecovery.model.ControlStatusV2;
import ru.nsu.replicarecovery.model.ExperimentSpec;
import ru.nsu.replicarecovery.model.MeasurementSpec;
import ru.nsu.replicarecovery.runner.config.ExperimentSpecLoader;
import ru.nsu.replicarecovery.runner.domain.ExperimentOutcome;

class FinalControlStatusStoreTest {
  @TempDir Path root;
  final Clock clock = Clock.fixed(Instant.parse("2026-11-30T00:00:00Z"), ZoneOffset.UTC);
  final ObjectMapper json = new ObjectMapper().findAndRegisterModules();
  final ControlStatusV2.Limits limits = new ControlStatusV2.Limits(1_048_576, 2);

  @Test
  void finalReadoutIsImmutableAndDoesNotBecomeAMeasurementSample() throws Exception {
    var store = new FileExperimentResultStore(root, clock);
    store.create("run", spec());
    store.planOutcome("run", ExperimentOutcome.FAILED, "TEST_SETUP");
    var status = status("task", ControlStatusV2.Phase.STOPPED, null,
        new ControlStatusV2.ConfigWrites(4L, 10L, 20L, 0L, 4L, 0L));
    String metrics = Files.readString(root.resolve("run/metrics-v2.jsonl"));
    store.recordFinalControlStatus("run", "task", status);
    Path path = root.resolve("run/control-status-final.json");
    String original = Files.readString(path);
    var document = json.readTree(original);
    assertThat(document.size()).isEqualTo(5);
    assertThat(document.path("schemaVersion").intValue()).isEqualTo(1);
    assertThat(document.path("runnerExperimentId").asText()).isEqualTo("run");
    assertThat(document.path("executionId").asText()).isEqualTo("task");
    assertThat(document.path("controlStatus").path("configWrites").path("invocationAttempts").longValue()).isEqualTo(4);
    assertThat(document.has("runnerElapsedNanos")).isFalse();
    assertThat(document.has("observedAt")).isFalse();
    assertThat(document.path("interpretation").asText()).isEqualTo("POST_CLEANUP_CONTROL_DIAGNOSTIC_NOT_MEASUREMENT_SAMPLE");
    assertThat(Files.readString(root.resolve("run/metrics-v2.jsonl"))).isEqualTo(metrics);
    assertThat(store.metrics("run")).isEmpty();
    assertThat(store.get("run").timeline()).isNull();

    store = new FileExperimentResultStore(root, clock);
    store.recordFinalControlStatus("run", "task", status);
    assertThat(Files.readString(path)).isEqualTo(original);
    var resumedStore = store;
    assertThatThrownBy(() -> resumedStore.recordFinalControlStatus("run", "task",
        status("task", ControlStatusV2.Phase.STOPPED, null, null)))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("cannot be overwritten");
    assertThat(Files.readString(path)).isEqualTo(original);
  }

  @Test
  void foreignOrUnconfirmedControlCannotBePublishedAsFinal() throws Exception {
    var store = new FileExperimentResultStore(root, clock);
    store.create("run", spec());
    store.planOutcome("run", ExperimentOutcome.FAILED, "TEST_SETUP");
    for (var invalid : List.of(status("foreign", ControlStatusV2.Phase.STOPPED, null, null),
        status("task", ControlStatusV2.Phase.STOPPING, null, null),
        status("task", ControlStatusV2.Phase.STOPPED, limits, null),
        status("task", ControlStatusV2.Phase.STOPPED, null,
            new ControlStatusV2.ConfigWrites(2L, 2L, 2L, 0L, 1L, 0L)))) {
      assertThatThrownBy(() -> store.recordFinalControlStatus("run", "task", invalid))
          .isInstanceOf(IllegalArgumentException.class);
    }
    assertThat(root.resolve("run/control-status-final.json")).doesNotExist();
    store.recordFinalControlStatus("run", "task", status("task", ControlStatusV2.Phase.STOPPED, null, null));
    assertThat(json.readTree(root.resolve("run/control-status-final.json").toFile())
        .path("controlStatus").path("configWrites").isNull()).isTrue();
  }

  @Test
  void finalControlRequiresCleanupStateAndAnActualRecoveryOperation() throws Exception {
    var store = new FileExperimentResultStore(root, clock);
    ExperimentSpec base = spec();
    store.create("run", base);
    var status = status("task", ControlStatusV2.Phase.STOPPED, null, null);
    assertThatThrownBy(() -> store.recordFinalControlStatus("run", "task", status))
        .isInstanceOf(IllegalArgumentException.class);
    var control = new ExperimentSpec(2, base.name(), base.timeout(), base.seed(), base.slo(), base.load(), base.recovery(),
        base.resources(), base.fault(), new MeasurementSpec(base.measurement().horizon(), base.measurement().cohortDrainTimeout(),
            base.measurement().phaseAnchor(), true));
    store.create("control", control);
    store.planOutcome("control", ExperimentOutcome.FAILED, "TEST_SETUP");
    assertThatThrownBy(() -> store.recordFinalControlStatus("control", "task", status))
        .isInstanceOf(IllegalArgumentException.class);
    assertThat(root.resolve("control/control-status-final.json")).doesNotExist();
  }

  private ControlStatusV2 status(String execution, ControlStatusV2.Phase phase,
      ControlStatusV2.Limits applied, ControlStatusV2.ConfigWrites counts) {
    return new ControlStatusV2(2, execution, phase, ControlStatusV2.AdmissionState.WITHIN_LIMIT,
        limits, applied, 0, 0, null, null, List.of(), List.of(), null, null, List.of(), counts);
  }

  private ExperimentSpec spec() throws Exception {
    return new ExperimentSpecLoader().load(new String(getClass().getResourceAsStream("/coordinated-v2/normalized.json")
        .readAllBytes(), StandardCharsets.UTF_8));
  }
}
