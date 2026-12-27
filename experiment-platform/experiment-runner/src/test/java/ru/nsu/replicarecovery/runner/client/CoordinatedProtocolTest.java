package ru.nsu.replicarecovery.runner.client;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static org.assertj.core.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.WireMockServer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import ru.nsu.replicarecovery.model.ExperimentSpec;
import ru.nsu.replicarecovery.runner.config.ExperimentSpecLoader;
import ru.nsu.replicarecovery.runner.config.NormalizedControlConfig;

class CoordinatedProtocolTest {
  private final WireMockServer server = new WireMockServer(
      com.github.tomakehurst.wiremock.core.WireMockConfiguration.options().dynamicPort());
  private final ObjectMapper json = new ObjectMapper().findAndRegisterModules()
      .disable(com.fasterxml.jackson.databind.SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
      .disable(com.fasterxml.jackson.databind.SerializationFeature.WRITE_DURATIONS_AS_TIMESTAMPS);

  @AfterEach void close() { server.stop(); }

  @Test void rejectsLegacySourceBeforeAnyMutation() throws Exception {
    server.start();
    server.stubFor(get(urlPathEqualTo("/api/load/status")).willReturn(okJson(status())));
    server.stubFor(get(urlPathEqualTo("/api/load/v2/metrics/current"))
        .willReturn(okJson("{\"schemaVersion\":1}")));
    assertThatThrownBy(() -> client().startRecovery(spec()))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("metrics schemaVersion 2");
    server.verify(0, postRequestedFor(anyUrl()));
  }

  @Test void rejectsChangedHashOrSessionBeforeAnyMutation() throws Exception {
    server.start();
    server.stubFor(get(urlPathEqualTo("/api/load/status")).willReturn(okJson(status())));
    var node = json.readTree(protocol());
    ((com.fasterxml.jackson.databind.node.ObjectNode) node).put("loadSessionId", "another-session");
    server.stubFor(get(urlPathEqualTo("/api/load/v2/metrics/current")).willReturn(okJson(node.toString())));
    assertThatThrownBy(() -> client().startRecovery(spec())).isInstanceOf(IllegalArgumentException.class);
    ((com.fasterxml.jackson.databind.node.ObjectNode) node).put("loadSessionId", "load-session-1");
    ((com.fasterxml.jackson.databind.node.ObjectNode) node).put("controlHash", "0".repeat(64));
    server.stubFor(get(urlPathEqualTo("/api/load/v2/metrics/current")).willReturn(okJson(node.toString())));
    assertThatThrownBy(() -> client().startRecovery(spec())).isInstanceOf(IllegalArgumentException.class);
    server.verify(0, postRequestedFor(anyUrl()));
  }

  @Test void sendsExplicitModeSessionHashWithoutRunnerAdjusterMutation() throws Exception {
    server.start();
    server.stubFor(get(urlPathEqualTo("/api/load/status")).willReturn(okJson(status())));
    server.stubFor(get(urlPathEqualTo("/api/load/v2/metrics/current")).willReturn(okJson(protocol())));
    server.stubFor(post(urlPathEqualTo("/kafkacruisecontrol/rebalance"))
        .willReturn(okJson("{}").withHeader("User-Task-ID", "task-1")));
    assertThat(client().startRecovery(spec())).isEqualTo("task-1");
    server.verify(postRequestedFor(urlPathEqualTo("/kafkacruisecontrol/rebalance"))
        .withQueryParam("recovery_control", equalTo("true"))
        .withQueryParam("recovery_control_mode", equalTo("COORDINATED"))
        .withQueryParam("recovery_control_session", equalTo("load-session-1"))
        .withQueryParam("recovery_control_config_sha256", equalTo(NormalizedControlConfig.controlHash(spec()))));
    server.verify(0, postRequestedFor(urlPathEqualTo("/kafkacruisecontrol/admin")));
  }

  @Test void canonicalControlHashMatchesIndependentSharedFixture() throws Exception {
    var source = json.readValue(Files.readString(Path.of("../common-model/src/test/resources/coordinated-v2/protocol.json")),
        ru.nsu.replicarecovery.model.ObservationSnapshotV2.class);
    ExperimentSpec base = spec();
    var golden = new ExperimentSpec(2, base.name(), base.timeout(), base.seed(), source.controlSettings().slo(),
        base.load(), source.controlSettings().recovery(), base.resources(), base.fault(), base.measurement());
    assertThat(NormalizedControlConfig.canonicalJson(golden)).isEqualTo(Files.readString(
        Path.of("../common-model/src/test/resources/coordinated-v2/control-canonical.json")));
    assertThat(NormalizedControlConfig.controlHash(golden))
        .isEqualTo("9f07b50e6b5defd5e886e72e11927391979b6b33ad4e882f1643c7eebccdd586");
  }

  @Test void fixedModeUsesOwnedGlobalAdmissionWithoutRunnerAdjusterOrThrottleWrites() throws Exception {
    server.start();
    var input = (com.fasterxml.jackson.databind.node.ObjectNode) json.readTree(Files.readString(Path.of(
        "../experiment-runner/src/test/resources/coordinated-v2/normalized.json")));
    var control = (com.fasterxml.jackson.databind.node.ObjectNode) input.path("recovery").path("control");
    control.put("mode", "FIXED");
    var concurrency = (com.fasterxml.jackson.databind.node.ObjectNode) control.path("concurrency");
    concurrency.put("initial", 4).put("min", 4).put("max", 4);
    var fixed = new ExperimentSpecLoader().load(input.toString());
    var source = (com.fasterxml.jackson.databind.node.ObjectNode) json.readTree(protocol());
    source.set("controlSettings", json.valueToTree(new ru.nsu.replicarecovery.model.ControlSettingsSnapshot(
        fixed.slo(), fixed.recovery())));
    source.put("controlHash", NormalizedControlConfig.controlHash(fixed));
    server.stubFor(get(urlPathEqualTo("/api/load/status")).willReturn(okJson(status())));
    server.stubFor(get(urlPathEqualTo("/api/load/v2/metrics/current")).willReturn(okJson(source.toString())));
    server.stubFor(post(urlPathEqualTo("/kafkacruisecontrol/rebalance"))
        .willReturn(okJson("{}").withHeader("User-Task-ID", "task-fixed")));
    var kafka = org.mockito.Mockito.mock(KafkaRecoveryTelemetry.class);
    var transport = new HttpJsonTransport(server.baseUrl(), Duration.ofSeconds(2));
    var clock = new java.util.concurrent.atomic.AtomicLong();
    var client = new HttpCruiseControlClient(transport, kafka, new HttpLoadGeneratorClient(transport),
        clock::get, duration -> {
          clock.addAndGet(duration.toNanos());
          source.put("snapshotSequence", source.get("snapshotSequence").longValue() + 1);
          source.put("sourceElapsedNanos", source.get("sourceElapsedNanos").longValue() + duration.toNanos());
          server.stubFor(get(urlPathEqualTo("/api/load/v2/metrics/current")).willReturn(okJson(source.toString())));
        }, session -> { });
    assertThat(client.startRecovery(fixed)).isEqualTo("task-fixed");
    client.restoreRecoverySettings();
    server.verify(postRequestedFor(urlPathEqualTo("/kafkacruisecontrol/rebalance"))
        .withQueryParam("recovery_control", equalTo("true"))
        .withQueryParam("recovery_control_mode", equalTo("FIXED"))
        .withQueryParam("max_partition_movements_in_cluster", equalTo("6"))
        .withQueryParam("recovery_control_session", equalTo("load-session-1"))
        .withQueryParam("recovery_control_config_sha256", equalTo(NormalizedControlConfig.controlHash(fixed))));
    server.verify(0, postRequestedFor(urlPathEqualTo("/kafkacruisecontrol/admin")));
    org.mockito.Mockito.verify(kafka, org.mockito.Mockito.never()).captureThrottleSettings(org.mockito.ArgumentMatchers.any());
    org.mockito.Mockito.verify(kafka, org.mockito.Mockito.never()).restoreThrottleSettings();
  }

  @Test void rejectsStaleSourceBeforeAnyMutation() throws Exception {
    server.start();
    server.stubFor(get(urlPathEqualTo("/api/load/status")).willReturn(okJson(status())));
    var tree = (com.fasterxml.jackson.databind.node.ObjectNode) json.readTree(protocol());
    tree.put("generatedAt", "2026-11-29T00:00:00Z");
    server.stubFor(get(urlPathEqualTo("/api/load/v2/metrics/current")).willReturn(okJson(tree.toString())));
    assertThatThrownBy(() -> client(false, null).startRecovery(spec())).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("stale");
    server.verify(0, postRequestedFor(anyUrl()));
  }

  @Test void loadStartSendsMeasurementAndPinsSessionWhileAllowingRuntimeSourceReset() throws Exception {
    server.start();
    server.stubFor(post(urlPathEqualTo("/api/load/start")).willReturn(okJson(status())));
    server.stubFor(get(urlPathEqualTo("/api/load/v2/metrics/current")).willReturn(okJson(protocol())));
    var load = new HttpLoadGeneratorClient(new HttpJsonTransport(server.baseUrl(), Duration.ofSeconds(2)));
    assertThat(load.start(spec()).runId()).isEqualTo("load-session-1");
    server.verify(postRequestedFor(urlPathEqualTo("/api/load/start"))
        .withRequestBody(matchingJsonPath("$.measurement"))
        .withRequestBody(matchingJsonPath("$.recovery.control.mode", equalTo("COORDINATED"))));
    var changed = (com.fasterxml.jackson.databind.node.ObjectNode) json.readTree(protocol());
    changed.put("sourceInstanceId", "foreign-source");
    ((com.fasterxml.jackson.databind.node.ObjectNode) changed.get("barrier")).put("sourceInstanceId", "foreign-source");
    server.stubFor(get(urlPathEqualTo("/api/load/v2/metrics/current")).willReturn(okJson(changed.toString())));
    assertThat(load.observationsV2().sourceInstanceId()).isEqualTo("foreign-source");
    changed.put("loadSessionId", "foreign-session");
    ((com.fasterxml.jackson.databind.node.ObjectNode) changed.get("barrier")).put("loadSessionId", "foreign-session");
    server.stubFor(get(urlPathEqualTo("/api/load/v2/metrics/current")).willReturn(okJson(changed.toString())));
    assertThatThrownBy(load::observationsV2).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("metrics schemaVersion 2");
  }

  @Test void utcChangesDoNotReplaceMonotonicPreflightFreshness() throws Exception {
    server.start();
    server.stubFor(get(urlPathEqualTo("/api/load/status")).willReturn(okJson(status())));
    server.stubFor(post(urlPathEqualTo("/kafkacruisecontrol/rebalance"))
        .willReturn(okJson("{}").withHeader("User-Task-ID", "task-1")));
    for (String stamp : java.util.List.of("2020-01-01T00:00:00Z", "2099-01-01T00:00:00Z")) {
      server.stubFor(get(urlPathEqualTo("/api/load/v2/metrics/current")).willReturn(okJson(protocol())));
      assertThat(client(true, stamp).startRecovery(spec())).isEqualTo("task-1");
    }
  }

  @Test void sourceResetDuringPreflightRejectsBeforeMutation() throws Exception {
    server.start();
    server.stubFor(get(urlPathEqualTo("/api/load/status")).willReturn(okJson(status())));
    server.stubFor(get(urlPathEqualTo("/api/load/v2/metrics/current")).willReturn(okJson(protocol())));
    assertThatThrownBy(() -> client(true, null, "restarted-source").startRecovery(spec()))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("source reset");
    server.verify(0, postRequestedFor(anyUrl()));
  }

  @Test void coordinatedLeaseOwnsThrottleCleanupIncludingRejectedStart() throws Exception {
    server.start();
    server.stubFor(get(urlPathEqualTo("/api/load/status")).willReturn(okJson(status())));
    server.stubFor(post(urlPathEqualTo("/kafkacruisecontrol/rebalance"))
        .willReturn(okJson("{}").withHeader("User-Task-ID", "task-1")));
    var kafka = org.mockito.Mockito.mock(KafkaRecoveryTelemetry.class);
    server.stubFor(get(urlPathEqualTo("/api/load/v2/metrics/current")).willReturn(okJson(protocol())));
    var client = client(true, null, null, kafka);
    assertThat(client.startRecovery(spec())).isEqualTo("task-1");
    client.restoreRecoverySettings();
    org.mockito.Mockito.verify(kafka, org.mockito.Mockito.never()).captureThrottleSettings(org.mockito.ArgumentMatchers.any());
    org.mockito.Mockito.verify(kafka, org.mockito.Mockito.never()).restoreThrottleSettings();

    var rejectedKafka = org.mockito.Mockito.mock(KafkaRecoveryTelemetry.class);
    server.stubFor(get(urlPathEqualTo("/api/load/v2/metrics/current")).willReturn(okJson(protocol())));
    server.stubFor(post(urlPathEqualTo("/kafkacruisecontrol/rebalance")).willReturn(badRequest().withBody("{}")));
    var rejected = client(true, null, null, rejectedKafka);
    assertThatThrownBy(() -> rejected.startRecovery(spec())).isInstanceOf(RemoteCallException.class);
    rejected.restoreRecoverySettings();
    org.mockito.Mockito.verify(rejectedKafka, org.mockito.Mockito.never()).captureThrottleSettings(org.mockito.ArgumentMatchers.any());
    org.mockito.Mockito.verify(rejectedKafka, org.mockito.Mockito.never()).restoreThrottleSettings();
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings = {"coordinatedControl", "controlV2"})
  void parsesV2StatusWithoutInventingAppliedLimitsOrMeasuredProgress(String extensionField) throws Exception {
    server.start();
    server.stubFor(get(urlPathEqualTo("/api/load/status")).willReturn(okJson(status())));
    server.stubFor(get(urlPathEqualTo("/api/load/v2/metrics/current")).willReturn(okJson(protocol())));
    server.stubFor(post(urlPathEqualTo("/kafkacruisecontrol/rebalance"))
        .willReturn(okJson("{}").withHeader("User-Task-ID", "task-1")));
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/state")).willReturn(okJson(
        "{\"ExecutorState\":{\"state\":\"INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS\"}}")));
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/user_tasks")).willReturn(okJson(
        "{\"userTasks\":[{\"UserTaskId\":\"task-1\",\"Status\":\"InExecution\"}]}")));
    var status = new ru.nsu.replicarecovery.model.ControlStatusV2(2, "task-1",
        ru.nsu.replicarecovery.model.ControlStatusV2.Phase.CONTROL_ERROR,
        ru.nsu.replicarecovery.model.ControlStatusV2.AdmissionState.DRAINING_TO_LIMIT,
        new ru.nsu.replicarecovery.model.ControlStatusV2.Limits(1_048_576, 1), null, 2, 3, null,
        new ru.nsu.replicarecovery.model.ControlStatusV2.Progress(null, null, false, 1, "tasks"),
        java.util.List.of("PARTIAL_RATE"), java.util.List.of(), null, "PROBE_USEFUL",
        java.util.List.of(new ru.nsu.replicarecovery.model.ControlStatusV2.Effect(1,
            ru.nsu.replicarecovery.model.ControlStatusV2.Coordinate.CONCURRENCY,
            null, "USEFUL", 1, -10.0, "tasks")),
        new ru.nsu.replicarecovery.model.ControlStatusV2.ConfigWrites(2L, 5L, 10L, 0L, 1L, 0L));
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/recovery_control"))
        .willReturn(okJson(json.writeValueAsString(java.util.Map.of(extensionField, status)))));
    var client = client();
    client.startRecovery(spec());
    var observed = client.status();
    assertThat(observed.controlV2()).isEqualTo(status);
    assertThat(observed.controlV2().applied()).isNull();
    assertThat(observed.controlV2().progress().netBytesPerSecond()).isNull();
    assertThat(observed.controlV2().progress().measured()).isFalse();
    assertThat(observed.controlV2().configWrites()).isEqualTo(status.configWrites());
    assertThat(observed.reason()).isEqualTo("PROBE_USEFUL");
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/recovery_control"))
        .willReturn(okJson(json.writeValueAsString(java.util.Map.of(
            "executionId", "old-legacy-execution", "currentThrottleBytesPerSecond", 9_437_184,
            extensionField, status)))));
    assertThat(client.status().controlV2()).isEqualTo(status);
    assertThat(client.status().throttleBytesPerSecond()).isNotEqualTo(9_437_184L);
    if (extensionField.equals("coordinatedControl")) {
      var conflicting = (com.fasterxml.jackson.databind.node.ObjectNode) json.valueToTree(status);
      conflicting.put("lastDecisionReason", "DIFFERENT");
      server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/recovery_control"))
          .willReturn(okJson(json.writeValueAsString(java.util.Map.of("coordinatedControl", status, "controlV2", conflicting)))));
      org.assertj.core.api.Assertions.assertThatThrownBy(client::status)
          .isInstanceOf(RemoteCallException.class).hasMessageContaining("conflicting");
    }
    var earlierPayload = (com.fasterxml.jackson.databind.node.ObjectNode) json.valueToTree(status);
    earlierPayload.remove("configWrites");
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/recovery_control"))
        .willReturn(okJson(json.writeValueAsString(java.util.Map.of(extensionField, earlierPayload)))));
    assertThat(client.status().controlV2().configWrites()).isNull();
  }

  private HttpCruiseControlClient client() {
    return client(true, null);
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"coordinatedControl, STOPPED", "controlV2, STOPPED",
      "coordinatedControl, CONTROL_ERROR", "controlV2, CONTROL_ERROR"})
  void retainedTerminalFromPreviousExecutionDoesNotBreakANewProposal(String extension, String phase) throws Exception {
    var client = startWithRetainedStatus(extension, phase, "Active", "NO_TASK_IN_PROGRESS", "old-execution");
    var observed = client.status();
    assertThat(observed.active()).isTrue();
    assertThat(observed.completed()).isFalse();
    assertThat(observed.failed()).isFalse();
    assertNoRetainedTelemetry(observed);
  }

  @Test void retainedTerminalDoesNotReplaceTelemetryForTheCurrentExecutor() throws Exception {
    var client = startWithRetainedStatus("coordinatedControl", "STOPPED", "InExecution",
        "INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS", "task-1");
    var observed = client.status();
    assertThat(observed.active()).isTrue();
    assertNoRetainedTelemetry(observed);
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({
      "InExecution, INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS, false, false, true",
      "CompletedWithError, NO_TASK_IN_PROGRESS, false, true, false",
      "Completed, NO_TASK_IN_PROGRESS, true, false, false"})
  void stoppedCleanupDoesNotReplaceTheCurrentOperationOutcome(String taskState, String executorState,
      boolean completed, boolean failed, boolean active) throws Exception {
    var client = startWithRetainedStatus("coordinatedControl", "STOPPED", taskState, executorState, "task-1");
    var control = json.createObjectNode();
    control.put("schemaVersion", 2);
    control.put("executionId", "task-1");
    control.put("phase", "STOPPED");
    control.put("admissionState", "WITHIN_LIMIT");
    control.putObject("requested").put("rateBytesPerSecond", 1_048_576).put("concurrency", 2);
    control.putNull("applied");
    control.put("activeMovements", 0);
    control.put("pendingMovements", 10);
    control.putArray("effects");
    control.putArray("qualityFlags");
    String reason = taskState.equals("Completed") ? "STOPPED" : "BARRIER_UNAVAILABLE: simulated";
    control.put("lastDecisionReason", reason);
    if (taskState.equals("Completed")) control.putArray("warnings");
    else control.putArray("warnings").add(reason);
    var response = json.createObjectNode();
    response.set("coordinatedControl", control);
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/recovery_control")).willReturn(okJson(response.toString())));

    var observed = client.status();
    assertThat(observed.controlV2().phase()).isEqualTo(ru.nsu.replicarecovery.model.ControlStatusV2.Phase.STOPPED);
    assertThat(observed.completed()).isEqualTo(completed);
    assertThat(observed.failed()).isEqualTo(failed);
    assertThat(observed.active()).isEqualTo(active);
    assertThat(observed.reason()).isEqualTo(reason);
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"Completed, STOPPED, true, false",
      "CompletedWithError, CONTROL_ERROR, false, true"})
  void retainedTerminalNeverOverridesTheNewTasksNoopOrErrorOutcome(String taskState, String phase,
      boolean completed, boolean failed) throws Exception {
    var observed = startWithRetainedStatus("coordinatedControl", phase, taskState,
        "NO_TASK_IN_PROGRESS", "old-execution").status();
    assertThat(observed.completed()).isEqualTo(completed);
    assertThat(observed.failed()).isEqualTo(failed);
    assertThat(observed.active()).isFalse();
    assertNoRetainedTelemetry(observed);
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"coordinatedControl, TRACKING", "controlV2, TRACKING",
      "coordinatedControl, STOPPING"})
  void aForeignNonterminalControllerIsNotSilentlyIgnoredEvenWhenExecutorIsIdle(String extension, String phase) throws Exception {
    var client = startWithRetainedStatus(extension, phase, "Active", "NO_TASK_IN_PROGRESS", "old-execution");
    assertThatThrownBy(client::status).isInstanceOf(RemoteCallException.class).hasMessageContaining("foreign ControlStatusV2");
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings = {"coordinatedControl", "controlV2"})
  void foreignLegacyStatusCannotHideAnActiveForeignV2Controller(String extension) throws Exception {
    var client = startWithRetainedStatus(extension, "TRACKING", "Active", "NO_TASK_IN_PROGRESS", "old-execution");
    var response = json.createObjectNode();
    response.put("executionId", "old-legacy-execution");
    var active = json.createObjectNode();
    active.put("schemaVersion", 2);
    active.put("executionId", "old-execution");
    active.put("phase", "TRACKING");
    active.put("admissionState", "WITHIN_LIMIT");
    active.put("activeMovements", 0);
    active.put("pendingMovements", 0);
    active.putObject("requested").put("rateBytesPerSecond", 1_048_576).put("concurrency", 1);
    active.putArray("qualityFlags");
    active.putArray("warnings");
    active.putArray("effects");
    response.set(extension, active);
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/recovery_control")).willReturn(okJson(response.toString())));
    assertThatThrownBy(client::status).isInstanceOf(RemoteCallException.class).hasMessageContaining("foreign ControlStatusV2");
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.ValueSource(strings = {"STOPPED", "CONTROL_ERROR"})
  void retainedTerminalIsNotIgnoredWhileTheExecutorRunsAnotherScope(String phase) throws Exception {
    var client = startWithRetainedStatus("coordinatedControl", phase, "Active",
        "INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS", "foreign-execution");
    assertThatThrownBy(client::status).isInstanceOf(RemoteCallException.class).hasMessageContaining("foreign ControlStatusV2");
  }

  @org.junit.jupiter.params.ParameterizedTest
  @org.junit.jupiter.params.provider.CsvSource({"FIXED, STOPPED", "FIXED, CONTROL_ERROR",
      "AIMD, STOPPED", "AIMD, CONTROL_ERROR"})
  void retainedTerminalV2DoesNotEraseCurrentLegacyTelemetry(String policy, String phase) throws Exception {
    var legacy = new ExperimentSpecLoader().load(HttpClientsTest.yaml().replace("throttlePolicy: AIMD", "throttlePolicy: " + policy));
    var observed = startWithRetainedStatus("coordinatedControl", phase, "InExecution",
        "INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS", "task-1", legacy).status();
    assertThat(observed.controlV2()).isNull();
    assertThat(observed.active()).isTrue();
    assertThat(observed.throttleBytesPerSecond()).isEqualTo(2_097_152);
    assertThat(observed.remainingBytes()).isEqualTo(321L);
    assertThat(observed.progressBytesPerSecond()).isEqualTo(654L);
    assertThat(observed.reason()).isEqualTo("CURRENT_LEGACY_REASON");
    assertThat(observed.decision()).containsEntry("lastAction", "INCREASE")
        .containsEntry("constraintState", "HEALTHY").containsEntry("decisionTimestampMs", 123L);
    server.verify(0, getRequestedFor(urlPathEqualTo("/api/load/v2/metrics/current")));
  }

  private HttpCruiseControlClient startWithRetainedStatus(String extension, String phase, String taskState,
      String executorState, String triggeredTaskId) throws Exception {
    return startWithRetainedStatus(extension, phase, taskState, executorState, triggeredTaskId, spec());
  }

  private HttpCruiseControlClient startWithRetainedStatus(String extension, String phase, String taskState,
      String executorState, String triggeredTaskId, ExperimentSpec startSpec) throws Exception {
    server.start();
    server.stubFor(get(urlPathEqualTo("/api/load/status")).willReturn(okJson(status())));
    server.stubFor(get(urlPathEqualTo("/api/load/v2/metrics/current")).willReturn(okJson(protocol())));
    server.stubFor(post(urlPathEqualTo("/kafkacruisecontrol/rebalance"))
        .willReturn(okJson("{}").withHeader("User-Task-ID", "task-1")));
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/state")).willReturn(okJson(
        "{\"ExecutorState\":{\"state\":\"" + executorState + "\",\"triggeredUserTaskId\":\"" + triggeredTaskId + "\"}}")));
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/user_tasks")).willReturn(okJson(
        "{\"userTasks\":[{\"UserTaskId\":\"task-1\",\"Status\":\"" + taskState + "\"}]}")));
    var old = new ru.nsu.replicarecovery.model.ControlStatusV2(2, "old-execution",
        ru.nsu.replicarecovery.model.ControlStatusV2.Phase.valueOf(phase),
        ru.nsu.replicarecovery.model.ControlStatusV2.AdmissionState.WITHIN_LIMIT,
        new ru.nsu.replicarecovery.model.ControlStatusV2.Limits(9_437_184, 4),
        new ru.nsu.replicarecovery.model.ControlStatusV2.Limits(9_437_184, 4), 0, 0, null,
        new ru.nsu.replicarecovery.model.ControlStatusV2.Progress(123L, 456.0, true, 10, "old-tasks"),
        java.util.List.of(), java.util.List.of(), null, "OLD_TERMINAL_REASON", java.util.List.of());
    var response = json.createObjectNode();
    response.putNull("executionId");
    response.set(extension, json.valueToTree(old));
    response.put("currentThrottleBytesPerSecond", 9_437_184);
    response.put("remainingBytes", 123);
    response.put("progressBytesPerSecond", 456);
    response.put("criticalPartitions", 7);
    response.put("safeState", true);
    response.put("reason", "OLD_TERMINAL_REASON");
    if (startSpec.schemaVersion() == 1) {
      response.put("executionId", "task-1");
      response.put("currentThrottleBytesPerSecond", 2_097_152);
      response.put("remainingBytes", 321);
      response.put("progressBytesPerSecond", 654);
      response.put("reason", "CURRENT_LEGACY_REASON");
      response.put("lastAction", "INCREASE");
      response.put("constraintState", "HEALTHY");
      response.put("decisionTimestampMs", 123);
    }
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/recovery_control")).willReturn(okJson(response.toString())));
    var client = client();
    client.startRecovery(startSpec);
    return client;
  }

  private static void assertNoRetainedTelemetry(RecoveryControlStatus status) {
    assertThat(status.controlV2()).isNull();
    assertThat(status.throttleBytesPerSecond()).isEqualTo(1_048_576);
    assertThat(status.remainingBytes()).isNull();
    assertThat(status.progressBytesPerSecond()).isNull();
    assertThat(status.criticalPartitions()).isNull();
    assertThat(status.safeState()).isNull();
    assertThat(status.reason()).isEqualTo("RECOVERY_TELEMETRY_UNAVAILABLE");
    assertThat(status.decision()).isEmpty();
  }
  private HttpCruiseControlClient client(boolean advance, String utc) {
    return client(advance, utc, null);
  }
  private HttpCruiseControlClient client(boolean advance, String utc, String nextSource) {
    return client(advance, utc, nextSource, null);
  }
  private HttpCruiseControlClient client(boolean advance, String utc, String nextSource, KafkaRecoveryTelemetry kafka) {
    var transport = new HttpJsonTransport(server.baseUrl(), Duration.ofSeconds(2));
    var nanos = new java.util.concurrent.atomic.AtomicLong();
    return new HttpCruiseControlClient(transport, kafka, new HttpLoadGeneratorClient(transport),
        nanos::get, duration -> {
          nanos.addAndGet(duration.toNanos());
          if (advance) {
            try {
              var next = (com.fasterxml.jackson.databind.node.ObjectNode) json.readTree(protocol());
              next.put("snapshotSequence", 21);
              next.put("sourceElapsedNanos", 22_000_000_000L);
              if (utc != null) next.put("generatedAt", utc);
              if (nextSource != null) {
                next.put("sourceInstanceId", nextSource);
                ((com.fasterxml.jackson.databind.node.ObjectNode) next.get("barrier")).put("sourceInstanceId", nextSource);
              }
              server.stubFor(get(urlPathEqualTo("/api/load/v2/metrics/current")).willReturn(okJson(next.toString())));
            } catch (Exception exception) { throw new IllegalStateException(exception); }
          }
        }, session -> { });
  }
  private ExperimentSpec spec() throws Exception {
    return new ExperimentSpecLoader().load(new String(getClass().getResourceAsStream("/coordinated-v2/normalized.json")
        .readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
  }
  private String protocol() throws Exception {
    var tree = (com.fasterxml.jackson.databind.node.ObjectNode) json.readTree(Files.readString(
        Path.of("../common-model/src/test/resources/coordinated-v2/protocol.json")));
    tree.set("controlSettings", json.valueToTree(new ru.nsu.replicarecovery.model.ControlSettingsSnapshot(
        spec().slo(), spec().recovery())));
    tree.put("controlHash", NormalizedControlConfig.controlHash(spec()));
    return tree.toString();
  }
  private String status() {
    return "{\"state\":\"RUNNING\",\"runId\":\"load-session-1\",\"cleanupComplete\":false,\"outstandingRequests\":0}";
  }
}
