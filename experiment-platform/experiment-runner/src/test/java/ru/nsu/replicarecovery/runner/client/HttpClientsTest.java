package ru.nsu.replicarecovery.runner.client;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.WireMockServer;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import ru.nsu.replicarecovery.model.ExperimentSpec;
import ru.nsu.replicarecovery.model.ControlSettingsSnapshot;
import ru.nsu.replicarecovery.model.LoadMetricsSnapshot;
import ru.nsu.replicarecovery.runner.config.ExperimentSpecLoader;

class HttpClientsTest {
  WireMockServer server;
  List<Duration> pauses;
  HttpJsonTransport transport;

  @BeforeEach
  void startServer() {
    server = new WireMockServer(com.github.tomakehurst.wiremock.core.WireMockConfiguration.options().dynamicPort());
    server.start();
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/user_tasks")).atPriority(10)
        .willReturn(okJson("{\"userTasks\":[]}")));
    pauses = new ArrayList<>();
    transport = new HttpJsonTransport(server.baseUrl(), Duration.ofSeconds(2), Duration.ofSeconds(3), pauses::add);
  }

  @AfterEach
  void stopServer() { server.stop(); }

  @Test
  void independentKafkaObservationContinuesWhileRecoveryStartOwnsTheClientLock() throws Exception {
    stubStart(true);
    var kafka = mock(KafkaRecoveryTelemetry.class);
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    doAnswer(invocation -> {
      entered.countDown();
      release.await();
      return null;
    }).when(kafka).captureThrottleSettings(spec().recovery());
    when(kafka.current(spec().recovery())).thenReturn(new KafkaRecoveryTelemetry.RiskObservation(2, false));
    var client = new HttpCruiseControlClient(transport, kafka);
    var executor = Executors.newSingleThreadExecutor();
    try {
      var started = CompletableFuture.supplyAsync(() -> client.startRecovery(spec()), executor);
      assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
      try {
        var observation = CompletableFuture.supplyAsync(() -> client.observeBeforeRecovery(spec()))
            .get(1, TimeUnit.SECONDS);
        assertThat(observation.criticalPartitions()).isEqualTo(2);
        assertThat(observation.safeState()).isFalse();
        assertThat(observation.remainingBytes()).isNull();
        assertThat(observation.progressBytesPerSecond()).isNull();
      } finally { release.countDown(); }
      assertThat(started.get(2, TimeUnit.SECONDS)).isEqualTo("task-1");
    } finally {
      release.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void topicCleanupWaitsForAnIdleExecutorAndThenRestoresCapturedSettings() {
    stubStart(true);
    stubTaskAndExecutor("InExecution", "INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS");
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/recovery_control")).willReturn(okJson(controlJson())));
    var kafka = mock(KafkaRecoveryTelemetry.class);
    var client = new HttpCruiseControlClient(transport, kafka);
    client.startRecovery(spec());
    verify(kafka).captureThrottleSettings(spec().recovery());
    when(kafka.hasPendingThrottleSettings()).thenReturn(true);

    assertThatThrownBy(client::restoreRecoverySettings).isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("execution is active");
    verify(kafka, never()).restoreThrottleSettings();
    stubTaskAndExecutor("Completed", "NO_TASK_IN_PROGRESS");
    client.restoreRecoverySettings();
    verify(kafka).restoreThrottleSettings();
  }

  @Test
  void recoveryDoesNotStartWithoutATopicThrottleSnapshot() {
    var kafka = mock(KafkaRecoveryTelemetry.class);
    doThrow(new IllegalStateException("cannot capture topic throttle settings"))
        .when(kafka).captureThrottleSettings(spec().recovery());
    var client = new HttpCruiseControlClient(transport, kafka);
    assertThatThrownBy(() -> client.startRecovery(spec())).isInstanceOf(IllegalStateException.class);
    server.verify(0, postRequestedFor(urlPathEqualTo("/kafkacruisecontrol/rebalance")));
  }

  @Test
  void sendsLoadSettingsAndDoesNotRetryStart() throws Exception {
    server.stubFor(post(urlEqualTo("/api/load/start")).willReturn(aResponse().withStatus(202)
        .withBody("{\"state\":\"RUNNING\",\"runId\":\"load-1\",\"cleanupComplete\":false,\"outstandingRequests\":0,\"error\":null}")));
    var client = new HttpLoadGeneratorClient(transport);
    assertThat(client.start(spec()).runId()).isEqualTo("load-1");
    var sent = new ObjectMapper().readTree(server.getAllServeEvents().get(0).getRequest().getBodyAsString());
    assertThat(sent.path("load").path("messageSizeBytes").asInt()).isEqualTo(1024);
    assertThat(sent.path("slo").path("produceP99Ms").asDouble()).isEqualTo(100);
    assertThat(sent.path("recovery").path("initialThrottleMiBps").asInt()).isEqualTo(20);
    assertThat(sent.path("seed").asLong()).isEqualTo(20260910);
    server.resetAll();
    server.stubFor(post(urlEqualTo("/api/load/start")).willReturn(aResponse().withStatus(503).withBody("{}")));
    assertThatThrownBy(() -> client.start(spec())).isInstanceOf(RemoteCallException.class);
    server.verify(1, postRequestedFor(urlEqualTo("/api/load/start")));
    assertThat(pauses).isEmpty();
  }

  @Test
  void retriesTransientGetsExactlyThreeTimesAndHonorsReadTimeout() {
    server.stubFor(get(urlEqualTo("/api/load/status")).willReturn(aResponse().withStatus(503).withBody("{}")));
    var client = new HttpLoadGeneratorClient(transport);
    assertThatThrownBy(client::status).isInstanceOf(RemoteCallException.class);
    server.verify(3, getRequestedFor(urlEqualTo("/api/load/status")));
    assertThat(pauses).containsExactly(Duration.ofSeconds(1), Duration.ofSeconds(2));
    server.resetAll();
    pauses.clear();
    server.stubFor(get(urlEqualTo("/api/load/status")).willReturn(aResponse().withFixedDelay(1000).withBody("{}")));
    var shortRead = new HttpLoadGeneratorClient(new HttpJsonTransport(server.baseUrl(),
        Duration.ofSeconds(2), Duration.ofMillis(150), pauses::add));
    assertThatThrownBy(shortRead::status).isInstanceOf(RemoteCallException.class);
    server.verify(3, getRequestedFor(urlEqualTo("/api/load/status")));
  }

  @Test
  void slowLoadStopHasItsOwnBudgetWithoutExtendingOrdinaryRequests() {
    String stopped = "{\"state\":\"STOPPED\",\"runId\":\"load-1\",\"cleanupComplete\":true,\"outstandingRequests\":0}";
    server.stubFor(post(urlEqualTo("/api/load/stop"))
        .willReturn(okJson(stopped).withFixedDelay(800)));
    server.stubFor(get(urlEqualTo("/api/load/status"))
        .willReturn(okJson(stopped).withFixedDelay(800)));
    var client = new HttpLoadGeneratorClient(new HttpJsonTransport(server.baseUrl(),
        Duration.ofSeconds(2), Duration.ofMillis(200), pauses::add));

    assertThat(client.stop().cleanupComplete()).isTrue();
    server.verify(1, postRequestedFor(urlEqualTo("/api/load/stop")));
    assertThatThrownBy(client::status).isInstanceOf(RemoteCallException.class);
    server.verify(3, getRequestedFor(urlEqualTo("/api/load/status")));
  }

  @Test
  void loadStopFailureIsReportedWithoutRetry() {
    server.stubFor(post(urlEqualTo("/api/load/stop")).willReturn(aResponse().withStatus(503).withBody("{}")));
    assertThatThrownBy(() -> new HttpLoadGeneratorClient(transport).stop())
        .isInstanceOf(RemoteCallException.class).hasMessageContaining("503");
    server.verify(1, postRequestedFor(urlEqualTo("/api/load/stop")));
    assertThat(pauses).isEmpty();
  }

  @Test
  void decodesAnActualLoadMetricsContractWithItsControlSettings() throws Exception {
    Instant end = Instant.parse("2026-10-29T10:00:00Z");
    var snapshot = new LoadMetricsSnapshot(end.minusSeconds(60), end, end, 10,
        1.0, 2.0, 3.0, 1, 0.1, 100, 90, 9216, 2,
        new ControlSettingsSnapshot(spec().slo(), spec().recovery()));
    var mapper = new ObjectMapper().findAndRegisterModules()
        .disable(com.fasterxml.jackson.databind.SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
        .disable(com.fasterxml.jackson.databind.SerializationFeature.WRITE_DURATIONS_AS_TIMESTAMPS);
    server.stubFor(get(urlEqualTo("/api/load/metrics/current")).willReturn(okJson(mapper.writeValueAsString(snapshot))));
    assertThat(new HttpLoadGeneratorClient(transport).metrics()).isEqualTo(snapshot);
  }

  @Test
  void readTimeoutIncludesASlowResponseBodyAfterHeadersArrive() {
    server.stubFor(get(urlEqualTo("/api/load/status")).willReturn(okJson(
        "{\"state\":\"RUNNING\",\"runId\":\"slow-body\",\"cleanupComplete\":false,\"outstandingRequests\":0}")
        .withChunkedDribbleDelay(6, 3000)));
    var bounded = new HttpLoadGeneratorClient(new HttpJsonTransport(server.baseUrl(),
        Duration.ofSeconds(2), Duration.ofMillis(500), pauses::add));
    assertThatThrownBy(bounded::status).isInstanceOf(RemoteCallException.class);
    server.verify(3, getRequestedFor(urlEqualTo("/api/load/status")));
  }

  @Test
  void malformedMetricsNeverBecomeHealthyZeroes() {
    server.stubFor(get(urlEqualTo("/api/load/metrics/current")).willReturn(okJson("{}")));
    assertThatThrownBy(() -> new HttpLoadGeneratorClient(transport).metrics()).isInstanceOf(RemoteCallException.class);
    server.verify(1, getRequestedFor(urlEqualTo("/api/load/metrics/current")));
  }

  @Test
  void mapsThrottleAndFlagsAndSelectsOnlyItsUserTask() {
    stubStart(true);
    stubTaskAndExecutor("Completed", "NO_TASK_IN_PROGRESS");
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/recovery_control")).willReturn(okJson(controlJson())));
    var client = new HttpCruiseControlClient(transport);
    assertThat(client.startRecovery(spec())).isEqualTo("task-1");
    var status = client.status();
    assertThat(status.completed()).isTrue();
    assertThat(status.failed()).isFalse();
    assertThat(status.active()).isFalse();
    assertThat(status.remainingBytes()).isZero();
    assertThat(status.measurementAvailable()).isTrue();
    server.verify(postRequestedFor(urlPathEqualTo("/kafkacruisecontrol/rebalance"))
        .withQueryParam("replication_throttle", equalTo("20971520"))
        .withQueryParam("recovery_control", equalTo("true"))
        .withoutQueryParam("recovery_control_mode")
        .withoutQueryParam("recovery_control_session")
        .withoutQueryParam("recovery_control_config_sha256")
        .withQueryParam("replica_movement_strategies", equalTo("RiskAwareReplicaMovementStrategy")));
  }

  @Test
  void acceptsTheTaskIdAfterCruiseControlsDefaultAsyncWait() {
    server.stubFor(post(urlPathEqualTo("/kafkacruisecontrol/rebalance")).willReturn(okJson("{\"progress\":[]}")
        .withHeader("User-Task-ID", "async-task").withFixedDelay(10_100)));
    var scenario = new ExperimentSpecLoader().load(yaml().replace("maxThrottleMiBps: 100}",
        "maxThrottleMiBps: 100, execution: {destinationBrokerIds: [1, 2, 3], "
        + "goal: 'RackAwareDistributionGoal,ReplicaDistributionGoal'}}"));
    try (var client = new HttpCruiseControlClient(server.baseUrl())) {
      assertThat(client.startRecovery(scenario)).isEqualTo("async-task");
    }
    server.verify(1, postRequestedFor(urlPathEqualTo("/kafkacruisecontrol/rebalance"))
        .withQueryParam("destination_broker_ids", equalTo("1,2,3"))
        .withQueryParam("goals", equalTo("RackAwareDistributionGoal,ReplicaDistributionGoal")));
  }

  @Test
  void completedTaskDoesNotMeanIdleExecutor() {
    stubStart(true);
    stubTaskAndExecutor("Completed", "INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS");
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/recovery_control")).willReturn(okJson(controlJson())));
    var client = new HttpCruiseControlClient(transport);
    client.startRecovery(spec());
    assertThat(client.status().completed()).isFalse();
    assertThat(client.status().active()).isTrue();
  }

  @Test
  void missingExtensionPreservesUnknownTelemetryAndDisabledRiskOmitsStrategy() {
    stubStart(true);
    stubTaskAndExecutor("Completed", "NO_TASK_IN_PROGRESS");
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/recovery_control")).willReturn(aResponse().withStatus(404)));
    var client = new HttpCruiseControlClient(transport);
    client.startRecovery(new ExperimentSpecLoader().load(yaml().replace("throttlePolicy: AIMD",
        "throttlePolicy: FIXED, adaptiveThrottleEnabled: false, riskOrderingEnabled: false")));
    var status = client.status();
    assertThat(status.completed()).isTrue();
    assertThat(status.remainingBytes()).isNull();
    assertThat(status.safeState()).isNull();
    assertThat(status.measurementAvailable()).isFalse();
    server.verify(postRequestedFor(urlPathEqualTo("/kafkacruisecontrol/rebalance"))
        .withQueryParam("recovery_control", equalTo("false"))
        .withoutQueryParam("replica_movement_strategies"));
  }

  @Test
  void configuredRemovalTargetsOneBrokerAndRestoresTheStockAdjuster() {
    server.stubFor(post(urlPathEqualTo("/kafkacruisecontrol/remove_broker"))
        .willReturn(okJson("{}").withHeader("User-Task-ID", "task-1")));
    server.stubFor(post(urlPathEqualTo("/kafkacruisecontrol/admin"))
        .withQueryParam("enable_concurrency_adjuster_for", equalTo("INTER_BROKER_REPLICA"))
        .willReturn(okJson("""
            {"concurrencyAdjusterEnabledBefore":{"INTER_BROKER_REPLICA":false},
             "concurrencyAdjusterEnabledAfter":{"INTER_BROKER_REPLICA":true}}
            """)));
    server.stubFor(post(urlPathEqualTo("/kafkacruisecontrol/admin"))
        .withQueryParam("disable_concurrency_adjuster_for", equalTo("INTER_BROKER_REPLICA"))
        .willReturn(okJson("""
            {"concurrencyAdjusterEnabledBefore":{"INTER_BROKER_REPLICA":true},
             "concurrencyAdjusterEnabledAfter":{"INTER_BROKER_REPLICA":false}}
            """)));
    var client = new HttpCruiseControlClient(transport);
    var spec = new ExperimentSpecLoader().load(yaml().replace("throttlePolicy: AIMD", "throttlePolicy: FIXED")
        .replace("maxThrottleMiBps: 100}", """
            maxThrottleMiBps: 100, execution: {operation: REMOVE_BROKER, brokerId: 6,
            goal: RackAwareDistributionGoal, excludedTopics: '^internal.*$', concurrentMovements: 1,
            maxClusterMovements: 1, stockConcurrencyAdjusterEnabled: true}}
            """.stripTrailing()));
    assertThat(client.startRecovery(spec)).isEqualTo("task-1");
    client.restoreRecoverySettings();
    client.restoreRecoverySettings();
    server.verify(1, postRequestedFor(urlPathEqualTo("/kafkacruisecontrol/remove_broker"))
        .withQueryParam("brokerid", equalTo("6"))
        .withQueryParam("goals", equalTo("RackAwareDistributionGoal"))
        .withQueryParam("excluded_topics", equalTo("^internal.*$"))
        .withQueryParam("skip_hard_goal_check", equalTo("true"))
        .withQueryParam("concurrent_partition_movements_per_broker", equalTo("1"))
        .withQueryParam("max_partition_movements_in_cluster", equalTo("1"))
        .withoutQueryParam("recovery_control"));
    server.verify(1, postRequestedFor(urlPathEqualTo("/kafkacruisecontrol/admin"))
        .withQueryParam("disable_concurrency_adjuster_for", equalTo("INTER_BROKER_REPLICA")));
  }

  @Test
  void fixedBacklogUsesOwnedExecutorAndIgnoresForeignControlSnapshot() {
    stubStart(true);
    stubTaskAndExecutor("InExecution", "INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS");
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/state")).willReturn(okJson("""
        {"ExecutorState":{"state":"INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS",
         "triggeredUserTaskId":"task-1","totalDataToMove":100,"finishedDataMovement":25,
         "maximumConcurrentPartitionMovementsPerBroker":2}}
        """)));
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/recovery_control")).willReturn(okJson("""
        {"executionId":"foreign","currentThrottleBytesPerSecond":999,"remainingBytes":1}
        """)));
    var client = new HttpCruiseControlClient(transport);
    client.startRecovery(spec());
    var status = client.status();
    assertThat(status.remainingBytes()).isEqualTo(75L * 1_048_576);
    assertThat(status.throttleBytesPerSecond()).isEqualTo(20L * 1_048_576);
    assertThat(status.progressBytesPerSecond()).isNull();
    assertThat(status.decision()).containsEntry("maxConcurrentMovementsPerBroker", 2L);
  }

  @Test
  void ambiguousStartCannotClaimIdleAndIsNotRetried() {
    stubStart(false);
    var client = new HttpCruiseControlClient(transport);
    assertThatThrownBy(() -> client.startRecovery(spec())).isInstanceOf(RemoteCallException.class);
    assertThatThrownBy(client::status).isInstanceOf(RemoteCallException.class).hasMessageContaining("ambiguous");
    server.verify(1, postRequestedFor(urlPathEqualTo("/kafkacruisecontrol/rebalance")));
  }

  @Test
  void completedWithErrorStillNeedsAnIdleExecutorBeforeCleanupIsVerified() {
    stubStart(true);
    stubTaskAndExecutor("CompletedWithError", "INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS");
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/recovery_control")).willReturn(okJson(controlJson())));
    var client = new HttpCruiseControlClient(transport);
    client.startRecovery(spec());
    var status = client.status();
    assertThat(status.failed()).isTrue();
    assertThat(status.completed()).isFalse();
    assertThat(status.active()).isTrue();
  }

  @ParameterizedTest
  @ValueSource(ints = {400, 404, 409, 429})
  void explicitStartRejectionDoesNotPoisonStatusOrReset(int responseStatus) {
    server.stubFor(post(urlPathEqualTo("/kafkacruisecontrol/rebalance"))
        .willReturn(aResponse().withStatus(responseStatus).withBody("{}")));
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/state"))
        .willReturn(okJson("{\"ExecutorState\":{\"state\":\"NO_TASK_IN_PROGRESS\"}}")));
    var client = new HttpCruiseControlClient(transport);
    assertThatThrownBy(() -> client.startRecovery(spec())).isInstanceOf(RemoteCallException.class);
    var status = client.status();
    assertThat(status.active()).isFalse();
    assertThat(status.completed()).isFalse();
    assertThat(status.reason()).isEqualTo("NO_TRACKED_EXECUTION");
    server.verify(1, postRequestedFor(urlPathEqualTo("/kafkacruisecontrol/rebalance")));
  }

  @ParameterizedTest
  @ValueSource(ints = {408, 500, 503})
  void timeoutAndServerFailureStillRequireExecutionOwnershipVerification(int responseStatus) {
    server.stubFor(post(urlPathEqualTo("/kafkacruisecontrol/rebalance"))
        .willReturn(aResponse().withStatus(responseStatus).withBody("{}")));
    var client = new HttpCruiseControlClient(transport);
    assertThatThrownBy(() -> client.startRecovery(spec())).isInstanceOf(RemoteCallException.class);
    assertThatThrownBy(client::status).isInstanceOf(RemoteCallException.class).hasMessageContaining("ambiguous");
    server.verify(1, postRequestedFor(urlPathEqualTo("/kafkacruisecontrol/rebalance")));
  }

  @Test
  void activeDiagnosticGetDoesNotBlockAnOtherwiseIdleUntrackedClient() {
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/state"))
        .willReturn(okJson("{\"ExecutorState\":{\"state\":\"NO_TASK_IN_PROGRESS\"}}")));
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/user_tasks")).willReturn(okJson(
        "{\"userTasks\":[{\"Status\":\"Active\",\"RequestURL\":\"GET /kafkacruisecontrol/state?json=true\"},"
            + "{\"Status\":\"Completed\",\"RequestURL\":\"POST /kafkacruisecontrol/rebalance\"}]}")));
    assertThat(new HttpCruiseControlClient(transport).status().active()).isFalse();
  }

  @ParameterizedTest
  @ValueSource(strings = {"POST", "PUT", "PATCH", "DELETE"})
  void activeUntrackedMutationBlocksIdleEvenBeforeExecutorStarts(String method) {
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/state"))
        .willReturn(okJson("{\"ExecutorState\":{\"state\":\"NO_TASK_IN_PROGRESS\"}}")));
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/user_tasks")).willReturn(okJson(
        "{\"userTasks\":[{\"Status\":\"Active\",\"RequestURL\":\"" + method
            + " /kafkacruisecontrol/rebalance?json=true\"}]}")));
    var status = new HttpCruiseControlClient(transport).status();
    assertThat(status.active()).isTrue();
    assertThat(status.reason()).isEqualTo("UNTRACKED_EXECUTION");
    assertThat(status.completed()).isFalse();
  }

  @Test
  void malformedUntrackedTaskMetadataCannotBeReportedIdle() {
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/state"))
        .willReturn(okJson("{\"ExecutorState\":{\"state\":\"NO_TASK_IN_PROGRESS\"}}")));
    for (String body : new String[] {"{\"userTasks\":{}}",
        "{\"userTasks\":[{\"Status\":\"Active\"}]}",
        "{\"userTasks\":[{\"Status\":\"Unknown\",\"RequestURL\":\"GET /state\"}]}"}) {
      server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/user_tasks")).willReturn(okJson(body)));
      assertThatThrownBy(() -> new HttpCruiseControlClient(transport).status())
          .isInstanceOf(RemoteCallException.class);
    }
  }

  @Test
  void stopDoesNotForgetTheTaskBeforeItIsTerminal() {
    stubStart(true);
    stubTaskAndExecutor("InExecution", "INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS");
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/recovery_control")).willReturn(okJson(controlJson())));
    server.stubFor(post(urlPathEqualTo("/kafkacruisecontrol/stop_proposal_execution")).willReturn(okJson("{}")));
    var client = new HttpCruiseControlClient(transport);
    client.startRecovery(spec());
    client.stopRecovery();
    assertThat(client.status().active()).isTrue();
    server.verify(1, postRequestedFor(urlPathEqualTo("/kafkacruisecontrol/stop_proposal_execution")));
  }

  @Test
  void emptyPrometheusVectorIsMissingAndNotZero() {
    server.stubFor(get(urlPathEqualTo("/api/v1/query")).willReturn(okJson(
        "{\"status\":\"success\",\"data\":{\"resultType\":\"vector\",\"result\":[]}}")));
    var metrics = new HttpPrometheusClient(transport, "cpu", "network", "disk").current();
    assertThat(metrics.brokerCpuPercent()).isNull();
    assertThat(metrics.brokerNetworkOutBytesPerSecond()).isNull();
    assertThat(metrics.brokerDiskWriteBytesPerSecond()).isNull();
  }

  @Test
  void parsesFiniteAggregatedPrometheusValues() {
    server.stubFor(get(urlPathEqualTo("/api/v1/query")).willReturn(okJson(
        "{\"status\":\"success\",\"data\":{\"resultType\":\"vector\",\"result\":[{\"value\":[1,\"12.5\"]}]}}")));
    assertThat(new HttpPrometheusClient(transport, "cpu", "network", "disk").current())
        .isEqualTo(new PrometheusClient.ResourceMetrics(12.5, 12.5, 12.5));
  }

  @Test
  void rejectsNonFinitePrometheusValues() {
    server.stubFor(get(urlPathEqualTo("/api/v1/query")).willReturn(okJson(
        "{\"status\":\"success\",\"data\":{\"resultType\":\"vector\",\"result\":[{\"value\":[1,\"NaN\"]}]}}")));
    assertThatThrownBy(() -> new HttpPrometheusClient(transport, "cpu", "network", "disk").current())
        .isInstanceOf(RemoteCallException.class);
  }

  void stubStart(boolean header) {
    var response = aResponse().withStatus(200).withBody("{\"progress\":[]}");
    if (header) { response.withHeader("User-Task-ID", "task-1"); }
    server.stubFor(post(urlPathEqualTo("/kafkacruisecontrol/rebalance")).willReturn(response));
  }

  void stubTaskAndExecutor(String taskState, String executorState) {
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/user_tasks")).willReturn(okJson(
        "{\"userTasks\":[{\"UserTaskId\":\"other-task\",\"Status\":\"CompletedWithError\"},"
            + "{\"UserTaskId\":\"task-1\",\"Status\":\"" + taskState + "\"}]}")));
    server.stubFor(get(urlPathEqualTo("/kafkacruisecontrol/state")).willReturn(okJson(
        "{\"ExecutorState\":{\"state\":\"" + executorState + "\"}}")));
  }

  static String controlJson() {
    return "{\"currentThrottleBytesPerSecond\":20971520,\"remainingBytes\":0,\"progressBytesPerSecond\":100,"
        + "\"criticalPartitions\":0,\"safeState\":true,\"reason\":\"SLO_HEALTHY\",\"lastAction\":\"HOLD\"}";
  }

  static ExperimentSpec spec() { return new ExperimentSpecLoader().load(yaml()); }
  static String yaml() {
    return """
        schemaVersion: 1
        name: client-smoke
        timeout: 30m
        slo: {produceP99Ms: 100, maxErrorRate: 0.01}
        load: {mode: CONSTANT, messageSizeBytes: 1024, schedule: [{duration: 30s, requestsPerSecond: 100}]}
        recovery: {throttlePolicy: AIMD, initialThrottleMiBps: 20, minThrottleMiBps: 1, maxThrottleMiBps: 100}
        resources: {profile: normal}
        fault: {action: STOP_BROKER, target: broker-2, at: 1s}
        """;
  }
}
