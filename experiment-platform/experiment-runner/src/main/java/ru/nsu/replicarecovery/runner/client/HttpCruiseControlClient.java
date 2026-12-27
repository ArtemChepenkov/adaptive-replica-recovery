package ru.nsu.replicarecovery.runner.client;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;
import ru.nsu.replicarecovery.model.ExperimentSpec;
import ru.nsu.replicarecovery.model.RecoveryExecutionSpec;
import ru.nsu.replicarecovery.model.RecoverySpec;
import ru.nsu.replicarecovery.model.RecoveryControlSpec;
import ru.nsu.replicarecovery.model.ControlStatusV2;
import ru.nsu.replicarecovery.model.ObservationSnapshotV2;
import ru.nsu.replicarecovery.runner.config.NormalizedControlConfig;

/** An execution belongs to one tracked User-Task-ID; HTTP acceptance is not execution completion. */
public final class HttpCruiseControlClient implements CruiseControlClient, AutoCloseable {
  private static final long MIB = 1_048_576L;
  private static final String INTER_BROKER_REPLICA = "INTER_BROKER_REPLICA";
  private final HttpJsonTransport http;
  private final KafkaRecoveryTelemetry kafka;
  private final LoadGeneratorClient load;
  private final java.util.function.LongSupplier nanos;
  private final HttpJsonTransport.Sleeper preflightSleeper;
  private final java.util.function.Consumer<String> sessionBinding;
  private String taskId;
  private boolean ambiguousStart;
  private long lastThrottle;
  private RecoverySpec recovery;
  private Long previousFinishedBytes;
  private long previousFinishedAt;
  private Boolean previousAdjuster;
  private boolean adjusterUnverified;

  public HttpCruiseControlClient(String baseUrl) { this(baseUrl, null); }
  public HttpCruiseControlClient(String baseUrl, String bootstrapServers) {
    this(baseUrl, bootstrapServers, null, session -> { });
  }
  public HttpCruiseControlClient(String baseUrl, String bootstrapServers, LoadGeneratorClient load,
      java.util.function.Consumer<String> sessionBinding) {
    // Cruise Control waits up to ten seconds by default before returning async progress and the task ID.
    this(new HttpJsonTransport(baseUrl, Duration.ofSeconds(15)), bootstrapServers == null || bootstrapServers.isBlank()
        ? null : new KafkaRecoveryTelemetry(bootstrapServers), load, System::nanoTime,
        duration -> java.util.concurrent.TimeUnit.NANOSECONDS.sleep(duration.toNanos()), sessionBinding);
  }
  HttpCruiseControlClient(HttpJsonTransport http) { this(http, null); }
  HttpCruiseControlClient(HttpJsonTransport http, KafkaRecoveryTelemetry kafka) {
    this(http, kafka, null);
  }
  HttpCruiseControlClient(HttpJsonTransport http, KafkaRecoveryTelemetry kafka, LoadGeneratorClient load) {
    this(http, kafka, load, System::nanoTime,
        duration -> java.util.concurrent.TimeUnit.NANOSECONDS.sleep(duration.toNanos()), session -> { });
  }
  HttpCruiseControlClient(HttpJsonTransport http, KafkaRecoveryTelemetry kafka, LoadGeneratorClient load,
      java.util.function.LongSupplier nanos, HttpJsonTransport.Sleeper preflightSleeper,
      java.util.function.Consumer<String> sessionBinding) {
    this.http = http;
    this.kafka = kafka;
    this.load = load;
    this.nanos = nanos;
    this.preflightSleeper = preflightSleeper;
    this.sessionBinding = sessionBinding;
  }

  @Override
  public synchronized String startRecovery(ExperimentSpec spec) {
    return startRecovery(spec, () -> { });
  }

  @Override
  public synchronized String startRecovery(ExperimentSpec spec, Runnable beforeOperationRequest) {
    if (previousAdjuster != null || adjusterUnverified || (kafka != null && kafka.hasPendingThrottleSettings())) {
      throw new IllegalStateException("previous recovery settings have not been restored");
    }
    ObservationSnapshotV2 source = coordinated(spec) ? preflight(spec) : null;
    taskId = null;
    ambiguousStart = false;
    previousFinishedBytes = null;
    recovery = spec.recovery();
    lastThrottle = spec.schemaVersion() == 2 && recovery.control() != null
        ? recovery.control().throttle().initialBytesPerSecond()
        : Math.multiplyExact(recovery.initialThrottleMiBps(), MIB);
    String query = recoveryRequest(recovery);
    if (source != null) {
      query += "&recovery_control_mode=" + recovery.control().mode()
          + "&recovery_control_session=" + HttpJsonTransport.query(source.loadSessionId())
          + "&recovery_control_config_sha256=" + NormalizedControlConfig.controlHash(spec);
      sessionBinding.accept(source.loadSessionId());
    }
    if (source == null && kafka != null) kafka.captureThrottleSettings(recovery);
    if (source == null && recovery.execution() != null && recovery.execution().stockConcurrencyAdjusterEnabled() != null) {
      configureAdjuster(recovery.execution().stockConcurrencyAdjusterEnabled());
    }
    beforeOperationRequest.run();
    ambiguousStart = true;
    HttpJsonTransport.Reply reply;
    try {
      reply = http.post(query, null);
    } catch (RemoteCallException exception) {
      // A definite client error rejected this request. Timeouts and server errors
      // cannot prove whether the execution was accepted before the response failed.
      if (definiteRejection(exception)) {
        ambiguousStart = false;
      }
      throw exception;
    }
    String id = reply.headers().firstValue("User-Task-ID").orElse("").trim();
    if (id.isEmpty()) {
      throw new RemoteCallException("ambiguous Cruise Control start: User-Task-ID header missing", 200);
    }
    taskId = id;
    ambiguousStart = false;
    return id;
  }

  @Override public synchronized void verifyNoRecoveryControl() {
    var state = http.get("/kafkacruisecontrol/state?json=true");
    var enabled = state.path("AnomalyDetectorState").path("selfHealingEnabled");
    var disabled = state.path("AnomalyDetectorState").path("selfHealingDisabled");
    String executor = state.path("ExecutorState").path("state").asText();
    if (!enabled.isArray() || !enabled.isEmpty() || !disabled.isArray() || disabled.isEmpty()
        || !"NO_TASK_IN_PROGRESS".equals(executor)) {
      throw new IllegalStateException("NO_RECOVERY_CONTROL_REQUIRES_DISABLED_SELF_HEALING_AND_IDLE_EXECUTOR");
    }
  }

  private static boolean coordinated(ExperimentSpec spec) {
    return spec.schemaVersion() == 2 && spec.recovery().control() != null
        && (spec.recovery().control().mode() == RecoveryControlSpec.Mode.COORDINATED
            || spec.recovery().control().mode() == RecoveryControlSpec.Mode.COORDINATED_RATE_ONLY
            || spec.recovery().control().mode() == RecoveryControlSpec.Mode.FIXED
                && (spec.recovery().execution() == null
                    || spec.recovery().execution().operation() == RecoveryExecutionSpec.Operation.REBALANCE));
  }

  private ObservationSnapshotV2 preflight(ExperimentSpec spec) {
    if (spec.recovery().execution() != null
        && spec.recovery().execution().operation() == RecoveryExecutionSpec.Operation.REMOVE_BROKER) {
      throw new IllegalArgumentException("coordinated control requires recovery rebalance; REMOVE_BROKER is unsupported");
    }
    if (load == null) throw new IllegalArgumentException("coordinated control requires metrics schemaVersion 2 source");
    LoadGeneratorClient.LoadStatus active = load.status();
    long startedAt = nanos.getAsLong();
    ObservationSnapshotV2 source = load.observationsV2();
    validateSource(spec, active, source);
    long maxAge = spec.recovery().control().observation().maxSnapshotAge().toNanos();
    long period = spec.recovery().control().observation().fastPeriod().toNanos();
    for (int attempt = 0; attempt < 16 && nanos.getAsLong() - startedAt < maxAge; attempt++) {
      long remaining = maxAge - (nanos.getAsLong() - startedAt);
      if (remaining <= 0) break;
      try {
        preflightSleeper.sleep(Duration.ofNanos(Math.min(period, remaining)));
      } catch (InterruptedException exception) {
        Thread.currentThread().interrupt();
        throw new IllegalArgumentException("metrics schemaVersion 2 preflight interrupted", exception);
      }
      ObservationSnapshotV2 next = load.observationsV2();
      validateSource(spec, active, next);
      if (!source.sourceInstanceId().equals(next.sourceInstanceId())
          || next.snapshotSequence() < source.snapshotSequence()
          || next.sourceElapsedNanos() < source.sourceElapsedNanos()) {
        throw new IllegalArgumentException("metrics schemaVersion 2 source reset during preflight");
      }
      if (nanos.getAsLong() - startedAt <= maxAge && next.snapshotSequence() > source.snapshotSequence()
          && next.sourceElapsedNanos() > source.sourceElapsedNanos()) return next;
    }
    throw new IllegalArgumentException("metrics schemaVersion 2 source is stale: no monotonic advancement during bounded preflight");
  }

  private static void validateSource(ExperimentSpec spec, LoadGeneratorClient.LoadStatus active, ObservationSnapshotV2 source) {
    if (source == null || source.schemaVersion() != 2) {
      throw new IllegalArgumentException("coordinated control requires metrics schemaVersion 2");
    }
    if (!"RUNNING".equals(active.state()) || !source.loadSessionId().equals(active.runId())
        || !NormalizedControlConfig.controlHash(spec).equals(source.controlHash())
        || !new ru.nsu.replicarecovery.model.ControlSettingsSnapshot(spec.slo(), spec.recovery())
            .equals(source.controlSettings())) {
      throw new IllegalArgumentException("metrics schemaVersion 2 active session/settings/hash mismatch");
    }
  }

  private String recoveryRequest(RecoverySpec spec) {
    RecoveryExecutionSpec execution = spec.execution();
    boolean remove = execution != null && execution.operation() == RecoveryExecutionSpec.Operation.REMOVE_BROKER;
    StringBuilder query = new StringBuilder("/kafkacruisecontrol/")
        .append(remove ? "remove_broker" : "rebalance")
        .append("?dryrun=false&json=true&replication_throttle=").append(lastThrottle);
    if (remove) {
      query.append("&brokerid=").append(execution.brokerId());
    } else {
      query.append("&recovery_control=").append(spec.control() != null
          && (spec.control().mode() == RecoveryControlSpec.Mode.COORDINATED
              || spec.control().mode() == RecoveryControlSpec.Mode.COORDINATED_RATE_ONLY
              || spec.control().mode() == RecoveryControlSpec.Mode.FIXED)
          || spec.adaptiveThrottleEnabled());
    }
    if (spec.riskOrderingEnabled()) {
      query.append("&replica_movement_strategies=RiskAwareReplicaMovementStrategy");
    }
    if (execution != null) {
      if (execution.goal() != null) {
        query.append("&goals=").append(HttpJsonTransport.query(execution.goal())).append("&skip_hard_goal_check=true");
      }
      if (execution.excludedTopics() != null) {
        query.append("&excluded_topics=").append(HttpJsonTransport.query(execution.excludedTopics()));
      }
      if (execution.concurrentMovements() != null) {
        query.append("&concurrent_partition_movements_per_broker=").append(execution.concurrentMovements());
      }
      if (execution.maxClusterMovements() != null) {
        query.append("&max_partition_movements_in_cluster=").append(execution.maxClusterMovements());
      }
      if (execution.destinationBrokerIds() != null) {
        query.append("&destination_broker_ids=").append(execution.destinationBrokerIds().stream()
            .map(String::valueOf).collect(Collectors.joining(",")));
      }
    }
    return query.toString();
  }

  private void configureAdjuster(boolean enabled) {
    adjusterUnverified = true;
    JsonNode response;
    try {
      response = setAdjuster(enabled);
    } catch (RemoteCallException exception) {
      if (definiteRejection(exception)) adjusterUnverified = false;
      throw exception;
    }
    previousAdjuster = adjusterState(response, "concurrencyAdjusterEnabledBefore");
    adjusterUnverified = false;
    verifyAdjuster(response, enabled);
  }

  @Override
  public synchronized void restoreRecoverySettings() {
    if (kafka != null && kafka.hasPendingThrottleSettings()) {
      if (status().active() || hasUntrackedMutation()) {
        throw new IllegalStateException("cannot restore topic throttles while execution is active");
      }
      kafka.restoreThrottleSettings();
    }
    if (adjusterUnverified) {
      throw new IllegalStateException("previous concurrency adjuster setting is unknown");
    }
    if (previousAdjuster != null) {
      verifyAdjuster(setAdjuster(previousAdjuster), previousAdjuster);
      previousAdjuster = null;
    }
  }

  private JsonNode setAdjuster(boolean enabled) {
    return http.post("/kafkacruisecontrol/admin?json=true&"
        + (enabled ? "enable" : "disable") + "_concurrency_adjuster_for=" + INTER_BROKER_REPLICA, null).body();
  }

  private static void verifyAdjuster(JsonNode response, boolean enabled) {
    if (adjusterState(response, "concurrencyAdjusterEnabledAfter") != enabled) {
      throw new RemoteCallException("Cruise Control did not apply the requested concurrency adjuster state", 200);
    }
  }

  private static boolean adjusterState(JsonNode response, String key) {
    JsonNode state = HttpJsonTransport.required(HttpJsonTransport.required(response, key), INTER_BROKER_REPLICA);
    if (!state.isBoolean()) throw new RemoteCallException("invalid concurrency adjuster state: " + key, 200);
    return state.booleanValue();
  }

  private static boolean definiteRejection(RemoteCallException exception) {
    return exception.statusCode() >= 400 && exception.statusCode() < 500 && exception.statusCode() != 408;
  }

  @Override
  public RecoveryControlStatus observeBeforeRecovery(ExperimentSpec spec) {
    if (kafka == null) return null;
    var observation = kafka.current(spec.recovery());
    return new RecoveryControlStatus(false, false, false,
        spec.schemaVersion() == 2 && spec.recovery().control() != null
            ? spec.recovery().control().throttle().initialBytesPerSecond()
            : Math.multiplyExact(spec.recovery().initialThrottleMiBps(), MIB), null, null,
        observation == null ? null : observation.criticalPartitions(),
        observation == null ? null : observation.safe(), "PRE_RECOVERY_OBSERVATION", Map.of());
  }

  @Override
  public synchronized RecoveryControlStatus status() {
    if (ambiguousStart) {
      throw new RemoteCallException("ambiguous Cruise Control start; execution ownership cannot be verified", 0);
    }
    JsonNode state = http.get("/kafkacruisecontrol/state?json=true");
    JsonNode execution = HttpJsonTransport.required(state, "ExecutorState");
    String executor = HttpJsonTransport.text(execution, "state");
    boolean idle = executor.equals("NO_TASK_IN_PROGRESS");
    if (taskId == null) {
      // The executor can still be idle while an accepted POST is calculating
      // its proposal. Such a task can start moving replicas after this read.
      boolean pendingMutation = hasUntrackedMutation();
      boolean active = !idle || pendingMutation;
      return new RecoveryControlStatus(false, false, active, lastThrottle, null, null, null, null,
          active ? "UNTRACKED_EXECUTION" : "NO_TRACKED_EXECUTION", Map.of());
    }
    JsonNode tasks = HttpJsonTransport.required(http.get("/kafkacruisecontrol/user_tasks?json=true&user_task_ids="
        + HttpJsonTransport.query(taskId)), "userTasks");
    if (!tasks.isArray()) {
      throw new RemoteCallException("invalid Cruise Control userTasks", 200);
    }
    String taskState = null;
    for (JsonNode task : tasks) {
      if (taskId.equals(task.path("UserTaskId").asText())) {
        if (taskState != null) {
          throw new RemoteCallException("duplicate tracked User-Task-ID", 200);
        }
        taskState = HttpJsonTransport.text(task, "Status");
      }
    }
    if (taskState == null || !(taskState.equals("Active") || taskState.equals("InExecution")
        || taskState.equals("Completed") || taskState.equals("CompletedWithError"))) {
      throw new RemoteCallException("tracked Cruise Control task absent or has an unknown state", 200);
    }
    boolean terminal = taskState.equals("Completed") || taskState.equals("CompletedWithError");
    boolean failed = taskState.equals("CompletedWithError");
    boolean completed = taskState.equals("Completed") && idle;
    JsonNode control;
    try {
      control = http.get("/kafkacruisecontrol/recovery_control?json=true");
    } catch (RemoteCallException exception) {
      if (exception.statusCode() != 404) { throw exception; }
      control = http.json.createObjectNode();
    }
    ControlStatusV2 controlV2 = null;
    if (control.hasNonNull("coordinatedControl") && control.hasNonNull("controlV2")
        && !control.get("coordinatedControl").equals(control.get("controlV2"))) {
      throw new RemoteCallException("conflicting coordinatedControl/controlV2 status aliases", 200);
    }
    JsonNode extension = control.hasNonNull("coordinatedControl") ? control.get("coordinatedControl")
        : control.hasNonNull("controlV2") ? control.get("controlV2")
        : control.path("schemaVersion").asInt() == 2 ? control : null;
    if (extension != null) {
      try {
        controlV2 = http.json.treeToValue(extension, ControlStatusV2.class);
      } catch (java.io.IOException | IllegalArgumentException exception) {
        throw new RemoteCallException("invalid ControlStatusV2 extension", exception);
      }
      if (!taskId.equals(controlV2.executionId())) {
        boolean retainedTerminal = controlV2.phase() == ControlStatusV2.Phase.STOPPED
            || controlV2.phase() == ControlStatusV2.Phase.CONTROL_ERROR;
        boolean currentOrIdleExecutor = idle || taskId.equals(execution.path("triggeredUserTaskId").asText());
        if (!retainedTerminal || !currentOrIdleExecutor) {
          throw new RemoteCallException("foreign ControlStatusV2 executionId", 200);
        }
        // Cruise Control retains the last controller while the next proposal is
        // being prepared. Only matching legacy telemetry belongs to this task.
        controlV2 = null;
        if (!taskId.equals(control.path("executionId").asText())) {
          control = http.json.createObjectNode();
        }
      }
    }
    // Validate V2 independently before discarding legacy telemetry from another execution.
    if (control.hasNonNull("executionId") && !taskId.equals(control.path("executionId").asText())) {
      control = http.json.createObjectNode();
    }
    Long throttle = optionalLong(control, "currentThrottleBytesPerSecond");
    if (controlV2 != null && controlV2.applied() != null) throttle = controlV2.applied().rateBytesPerSecond();
    if (throttle != null) lastThrottle = throttle;
    Long remaining = optionalLong(control, "remainingBytes");
    Long progress = optionalLong(control, "progressBytesPerSecond");
    if ((remaining == null || progress == null) && taskId.equals(execution.path("triggeredUserTaskId").asText())) {
      Long totalMiB = optionalLong(execution, "totalDataToMove");
      Long finishedMiB = optionalLong(execution, "finishedDataMovement");
      if (totalMiB != null && finishedMiB != null && totalMiB >= finishedMiB) {
        long observedAt = System.nanoTime();
        long finishedBytes = Math.multiplyExact(finishedMiB, MIB);
        if (remaining == null) remaining = Math.multiplyExact(totalMiB - finishedMiB, MIB);
        if (progress == null && previousFinishedBytes != null && finishedBytes >= previousFinishedBytes
            && observedAt > previousFinishedAt) {
          progress = Math.round((finishedBytes - previousFinishedBytes) * 1_000_000_000.0 / (observedAt - previousFinishedAt));
        }
        previousFinishedBytes = finishedBytes;
        previousFinishedAt = observedAt;
      }
    }
    Long critical = optionalLong(control, "criticalPartitions");
    if (critical != null && critical > Integer.MAX_VALUE) {
      throw new RemoteCallException("criticalPartitions exceeds integer range", 200);
    }
    Boolean safe = null;
    if (control.hasNonNull("safeState")) {
      if (!control.get("safeState").isBoolean()) {
        throw new RemoteCallException("invalid safeState", 200);
      }
      safe = control.get("safeState").booleanValue();
    }
    if (kafka != null && (critical == null || safe == null)) {
      var observation = kafka.current(recovery);
      if (observation != null) {
        if (critical == null) critical = (long) observation.criticalPartitions();
        if (safe == null) safe = observation.safe();
      }
    }
    String reason = control.hasNonNull("reason")
        ? HttpJsonTransport.text(control, "reason") : controlV2 != null
            ? controlV2.lastDecisionReason() != null ? controlV2.lastDecisionReason()
                : controlV2.lastAction() == null ? controlV2.phase().name() : controlV2.lastAction().reason()
            : "RECOVERY_TELEMETRY_UNAVAILABLE";
    Map<String, Object> decision = new LinkedHashMap<>();
    for (String field : new String[] {"reason", "lastAction", "constraintState", "decisionTimestampMs"}) {
      JsonNode value = control.get(field);
      if (controlV2 != null && field.equals("lastAction") && value != null && value.isObject()) continue;
      if (value != null && !value.isNull()) {
        decision.put(field, field.equals("decisionTimestampMs")
            ? HttpJsonTransport.nonnegativeLong(control, field) : HttpJsonTransport.text(control, field));
      }
    }
    if (taskId.equals(execution.path("triggeredUserTaskId").asText())) {
      Long concurrency = optionalLong(execution, "maximumConcurrentPartitionMovementsPerBroker");
      if (concurrency != null) decision.put("maxConcurrentMovementsPerBroker", concurrency);
    }
    if (!decision.isEmpty()) {
      decision.putIfAbsent("reason", reason);
      decision.put("throttleBytesPerSecond", lastThrottle);
    }
    return new RecoveryControlStatus(completed, failed, !(terminal && idle),
        lastThrottle, remaining, progress,
        critical == null ? null : critical.intValue(), safe, reason, decision, controlV2);
  }

  @Override
  public synchronized void stopRecovery() {
    http.post("/kafkacruisecontrol/stop_proposal_execution?json=true", null);
  }

  @Override public void close() { if (kafka != null) kafka.close(); }

  private static Long optionalLong(JsonNode node, String field) {
    return node.hasNonNull(field) ? HttpJsonTransport.nonnegativeLong(node, field) : null;
  }

  private boolean hasUntrackedMutation() {
    JsonNode tasks = HttpJsonTransport.required(http.get("/kafkacruisecontrol/user_tasks?json=true"), "userTasks");
    if (!tasks.isArray()) {
      throw new RemoteCallException("invalid Cruise Control userTasks", 200);
    }
    boolean mutation = false;
    for (JsonNode task : tasks) {
      String status = HttpJsonTransport.text(task, "Status");
      if (status.equals("Completed") || status.equals("CompletedWithError")) {
        continue;
      }
      if (!status.equals("Active") && !status.equals("InExecution")) {
        throw new RemoteCallException("unknown Cruise Control task state", 200);
      }
      String request = HttpJsonTransport.text(task, "RequestURL");
      String[] parts = request.trim().split("\\s+", 2);
      if (parts.length != 2 || parts[1].isBlank() || !parts[0].matches("[A-Za-z]+")) {
        throw new RemoteCallException("invalid active task RequestURL", 200);
      }
      String method = parts[0].toUpperCase(Locale.ROOT);
      if (!(method.equals("GET") || method.equals("HEAD") || method.equals("OPTIONS"))) {
        mutation = true;
      }
    }
    return mutation;
  }
}
