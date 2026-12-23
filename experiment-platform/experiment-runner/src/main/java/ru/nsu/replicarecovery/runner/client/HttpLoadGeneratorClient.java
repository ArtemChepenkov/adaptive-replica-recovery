package ru.nsu.replicarecovery.runner.client;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import ru.nsu.replicarecovery.model.ExperimentSpec;
import ru.nsu.replicarecovery.model.ExperimentSpecValidator;
import ru.nsu.replicarecovery.model.LoadMetricsSnapshot;
import ru.nsu.replicarecovery.model.ObservationSnapshotV2;
import ru.nsu.replicarecovery.model.SourceMarkerV2;
import ru.nsu.replicarecovery.runner.config.NormalizedControlConfig;

public final class HttpLoadGeneratorClient implements LoadGeneratorClient {
  // Generator stop drains pending sends before replying; ordinary requests keep their shorter deadline.
  private static final Duration STOP_RESPONSE_TIMEOUT = Duration.ofSeconds(30);
  private static final Set<String> STATES = Set.of("IDLE", "STARTING", "RUNNING", "DRAINING", "STOPPING", "STOPPED", "COMPLETED", "FAILED");
  private final HttpJsonTransport http;
  private SourceBinding sourceBinding;
  private String sourceInstanceId;

  public HttpLoadGeneratorClient(String baseUrl) { this(new HttpJsonTransport(baseUrl)); }
  HttpLoadGeneratorClient(HttpJsonTransport http) { this.http = http; }

  @Override
  public synchronized LoadStatus start(ExperimentSpec spec) {
    Map<String, Object> request = new java.util.LinkedHashMap<>(Map.of("load", spec.load(), "slo", spec.slo(),
        "recovery", spec.recovery(), "seed", spec.seed()));
    if (spec.schemaVersion() == 2) {
      request.put("measurement", spec.measurement());
      request.put("maxRunDuration", spec.timeout());
    }
    LoadStatus started = decodeStatus(http.post("/api/load/start", request).body());
    if (spec.schemaVersion() == 2) {
      sourceBinding = new SourceBinding(started.runId(), NormalizedControlConfig.controlHash(spec),
          new ru.nsu.replicarecovery.model.ControlSettingsSnapshot(spec.slo(), spec.recovery()));
      sourceInstanceId = null;
      sourceInstanceId = observationsV2().sourceInstanceId();
    } else {
      sourceBinding = null;
      sourceInstanceId = null;
    }
    return started;
  }

  @Override public LoadStatus status() { return decodeStatus(http.get("/api/load/status")); }

  @Override public synchronized ObservationSnapshotV2 observationsV2() {
    JsonNode node = http.get("/api/load/v2/metrics/current");
    if (!node.path("schemaVersion").isIntegralNumber() || node.path("schemaVersion").intValue() != 2) {
      throw new IllegalArgumentException("Load Generator must provide metrics schemaVersion 2");
    }
    try {
      ObservationSnapshotV2 value = http.json.readerFor(ObservationSnapshotV2.class)
          .with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES).readValue(node);
      if (!NormalizedControlConfig.controlHash(value.controlSettings()).equals(value.controlHash())) {
        throw new IllegalArgumentException("controlHash does not match controlSettings");
      }
      if (sourceBinding != null) {
        if (!sourceBinding.session().equals(value.loadSessionId())
            || !sourceBinding.hash().equals(value.controlHash())
            || !sourceBinding.settings().equals(value.controlSettings())) {
          throw new IllegalArgumentException("active Load Generator session/source/settings/hash changed");
        }
      }
      return value;
    } catch (IOException | IllegalArgumentException exception) {
      throw new IllegalArgumentException("invalid Load Generator metrics schemaVersion 2", exception);
    }
  }

  private record SourceBinding(String session, String hash,
      ru.nsu.replicarecovery.model.ControlSettingsSnapshot settings) { }

  @Override public synchronized SourceMarkerV2 activatePhases(String activationId) {
    requireSourceBinding();
    return marker(http.post("/api/load/v2/phases/activate", Map.of("loadSessionId", sourceBinding.session(),
        "activationId", activationId)).body(), activationId, SourceMarkerV2.Kind.PHASE_ACTIVATION);
  }

  @Override public synchronized SourceMarkerV2 captureMeasurementMarker(String markerId, SourceMarkerV2.Kind kind) {
    requireSourceBinding();
    if (kind == SourceMarkerV2.Kind.PHASE_ACTIVATION) throw new IllegalArgumentException("use activatePhases");
    return marker(http.post("/api/load/v2/measurement/markers", Map.of("loadSessionId", sourceBinding.session(),
        "markerId", markerId, "kind", kind)).body(), markerId, kind);
  }

  private void requireSourceBinding() {
    if (sourceBinding == null || sourceInstanceId == null) throw new IllegalStateException("no bound schemaVersion 2 source");
  }

  private SourceMarkerV2 marker(JsonNode node, String id, SourceMarkerV2.Kind kind) {
    try {
      SourceMarkerV2 value = http.json.readerFor(SourceMarkerV2.class)
          .with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES).readValue(node);
      if (!sourceBinding.session().equals(value.loadSessionId()) || !sourceInstanceId.equals(value.sourceInstanceId())
          || !id.equals(value.markerId()) || kind != value.kind()) throw new IllegalArgumentException("source marker identity mismatch");
      return value;
    } catch (IOException | IllegalArgumentException exception) {
      throw new RemoteCallException("invalid source measurement/phase marker", exception);
    }
  }
  @Override public LoadStatus stop() {
    return decodeStatus(http.post("/api/load/stop", null, STOP_RESPONSE_TIMEOUT).body());
  }

  @Override
  public LoadMetricsSnapshot metrics() {
    JsonNode node = http.get("/api/load/metrics/current");
    for (String field : new String[] {"windowStart", "windowEnd", "generatedAt", "requestCount", "errorCount",
        "errorRate", "offeredRps", "achievedRps", "bytesSent", "outstandingRequests"}) {
      HttpJsonTransport.required(node, field);
    }
    try {
      LoadMetricsSnapshot value = http.json.treeToValue(node, LoadMetricsSnapshot.class);
      if (value.windowStart() == null || value.windowEnd() == null || value.generatedAt() == null
          || !value.windowEnd().isAfter(value.windowStart()) || value.generatedAt().isBefore(value.windowEnd())
          || value.requestCount() < 0 || value.errorCount() < 0 || value.errorCount() > value.requestCount()
          || !finite(value.errorRate()) || value.errorRate() > 1 || !finite(value.offeredRps())
          || !finite(value.achievedRps()) || value.bytesSent() < 0 || value.outstandingRequests() < 0) {
        throw new IllegalArgumentException("invalid metric counts, timing or rates");
      }
      double expectedErrorRate = value.requestCount() == 0 ? 0 : (double) value.errorCount() / value.requestCount();
      if (Math.abs(expectedErrorRate - value.errorRate()) > 1e-9) {
        throw new IllegalArgumentException("errorRate does not match counts");
      }
      boolean successes = value.requestCount() > value.errorCount();
      if (!percentile(value.p50Ms(), successes) || !percentile(value.p95Ms(), successes)
          || !percentile(value.p99Ms(), successes)
          || (successes && (value.p50Ms() > value.p95Ms() || value.p95Ms() > value.p99Ms()))) {
        throw new IllegalArgumentException("invalid latency percentiles");
      }
      if (value.controlSettings() != null) {
        ExperimentSpecValidator.validateSlo(value.controlSettings().slo());
        ExperimentSpecValidator.validateRecovery(value.controlSettings().recovery());
      } else if (value.requestCount() > 0) {
        throw new IllegalArgumentException("controlSettings missing from active metrics");
      }
      return value;
    } catch (IOException | IllegalArgumentException exception) {
      throw new RemoteCallException("invalid Load Generator metrics", exception);
    }
  }

  private LoadStatus decodeStatus(JsonNode node) {
    String state = HttpJsonTransport.text(node, "state");
    long outstanding = HttpJsonTransport.nonnegativeLong(node, "outstandingRequests");
    JsonNode cleanup = HttpJsonTransport.required(node, "cleanupComplete");
    if (!STATES.contains(state) || !cleanup.isBoolean()
        || (cleanup.booleanValue() && outstanding != 0)) {
      throw new RemoteCallException("invalid Load Generator status", 200);
    }
    String runId = node.path("runId").isNull() || node.path("runId").isMissingNode()
        ? null : HttpJsonTransport.text(node, "runId");
    if (!state.equals("IDLE") && runId == null) {
      throw new RemoteCallException("Load Generator runId missing", 200);
    }
    String error = node.path("error").isTextual() ? node.path("error").textValue() : null;
    return new LoadStatus(state, runId, cleanup.booleanValue(), outstanding, error);
  }

  private static boolean finite(double value) { return Double.isFinite(value) && value >= 0; }
  private static boolean percentile(Double value, boolean successes) {
    return successes ? value != null && finite(value) : value == null;
  }
}
