package ru.nsu.replicarecovery.load.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.http.MediaType;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import ru.nsu.replicarecovery.load.core.MessagePublisher;
import ru.nsu.replicarecovery.load.metrics.LoadMetricsService;
import ru.nsu.replicarecovery.model.LoadMode;
import ru.nsu.replicarecovery.model.LoadSegment;
import ru.nsu.replicarecovery.model.LoadSpec;
import ru.nsu.replicarecovery.model.RecoveryControlSpec;
import ru.nsu.replicarecovery.model.RecoverySpec;
import ru.nsu.replicarecovery.model.SloSpec;

class LoadControllerV2Test {
  @TempDir Path directory;
  private final ObjectMapper json = new ObjectMapper().findAndRegisterModules()
      .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
      .disable(SerializationFeature.WRITE_DURATIONS_AS_TIMESTAMPS);
  private LoadMetricsService service;
  private MockMvc mvc;

  @BeforeEach
  void startService() {
    service = new LoadMetricsService(() -> new MessagePublisher() {
      @Override public void send(long seed, long sequence, byte[] payload, Consumer<Exception> done) {
        done.accept(null);
      }
      @Override public void close(Duration timeout) { }
    }, directory, Clock.systemUTC());
    mvc = MockMvcBuilders.standaloneSetup(new LoadController(service))
        .setMessageConverters(new MappingJackson2HttpMessageConverter(json)).build();
  }

  @AfterEach
  void closeService() throws Exception {
    service.close();
    service.completion().get(3, TimeUnit.SECONDS);
  }

  @Test
  void publishesAndArchivesV2ButKeepsLegacyMetricsAvailable() throws Exception {
    start(Duration.ofMillis(250));
    String session = service.status().runId();
    service.captureMarker(session, "h-start", ru.nsu.replicarecovery.model.SourceMarkerV2.Kind.H_START);
    service.activatePhases(session, "explicit-completion");
    org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(3))
        .untilAsserted(() -> assertThat(service.currentV2().slo().successful()).isGreaterThanOrEqualTo(100));
    service.captureMarker(session, "h-end", ru.nsu.replicarecovery.model.SourceMarkerV2.Kind.H_END);
    var completed = service.completion().get(3, TimeUnit.SECONDS);
    assertThat(completed.state()).isEqualTo("COMPLETED");
    String first = mvc.perform(get("/api/load/v2/metrics/current"))
        .andExpect(status().isOk()).andExpect(jsonPath("$.schemaVersion").value(2))
        .andExpect(jsonPath("$.slo.completed").value(org.hamcrest.Matchers.greaterThanOrEqualTo(100)))
        .andExpect(jsonPath("$.rates.successful").value(org.hamcrest.Matchers.greaterThanOrEqualTo(100)))
        .andReturn().getResponse().getContentAsString();
    String repeated = mvc.perform(get("/api/load/v2/metrics/current"))
        .andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
    assertThat(json.readTree(repeated).get("snapshotSequence"))
        .isEqualTo(json.readTree(first).get("snapshotSequence"));
    mvc.perform(get("/api/load/metrics/current"))
        .andExpect(status().isOk()).andExpect(jsonPath("$.requestCount").value(org.hamcrest.Matchers.greaterThanOrEqualTo(100)));
    Path run = Path.of(completed.rawLogPath()).getParent();
    var completion = json.readTree(run.resolve("completion.json").toFile());
    assertThat(completion.path("drainComplete").asBoolean()).isTrue();
    assertThat(completion.path("loadSessionId").asText()).isEqualTo(session);
    var producer = json.readTree(run.resolve("producer.json").toFile());
    assertThat(producer.path("clientId").asText()).isEqualTo("replica-recovery-v2");
    assertThat(producer.path("settingsAvailable").asBoolean()).isFalse();
    try (var lines = Files.lines(run.resolve("requests.csv"))) {
      assertThat(lines.findFirst().orElseThrow()).contains("schemaVersion", "plannedElapsedNanos");
    }
    try (var lines = Files.lines(run.resolve("observations.jsonl"))) {
      assertThat(lines.toList()).hasSizeGreaterThanOrEqualTo(2);
    }
    var metadata = json.readTree(Files.readString(run.resolve("source.json")));
    assertThat(metadata.get("maxObservations").asInt()).isEqualTo(65536);
    assertThat(metadata.get("seed").asLong()).isEqualTo(42);
    assertThat(metadata.at("/load/schedule/0/requestsPerSecond").asInt()).isEqualTo(400);
  }

  @Test
  void activatesIdempotentlyAndArchivesRealMeasurementBoundariesBeforeDraining() throws Exception {
    start(Duration.ofSeconds(30));
    String session = service.status().runId();
    var hStart = Map.of("loadSessionId", session, "markerId", "h-start", "kind", "H_START");
    mvc.perform(post("/api/load/v2/measurement/markers").contentType(MediaType.APPLICATION_JSON)
        .content(json.writeValueAsBytes(hStart))).andExpect(status().isOk()).andExpect(jsonPath("$.plannedBefore").exists());
    byte[] activation = json.writeValueAsBytes(Map.of("loadSessionId", session, "activationId", "operation"));
    String first = mvc.perform(post("/api/load/v2/phases/activate").contentType(MediaType.APPLICATION_JSON).content(activation))
        .andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
    String again = mvc.perform(post("/api/load/v2/phases/activate").contentType(MediaType.APPLICATION_JSON).content(activation))
        .andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
    assertThat(json.readTree(again)).isEqualTo(json.readTree(first));
    mvc.perform(post("/api/load/v2/phases/activate").contentType(MediaType.APPLICATION_JSON)
        .content(json.writeValueAsBytes(Map.of("loadSessionId", session, "activationId", "different"))))
        .andExpect(status().isConflict());
    var hEnd = Map.of("loadSessionId", session, "markerId", "h-end", "kind", "H_END");
    mvc.perform(post("/api/load/v2/measurement/markers").contentType(MediaType.APPLICATION_JSON)
        .content(json.writeValueAsBytes(hEnd))).andExpect(status().isOk());
    var completed = service.completion().get(3, TimeUnit.SECONDS);
    assertThat(completed.state()).isEqualTo("COMPLETED");
    mvc.perform(post("/api/load/v2/measurement/markers").contentType(MediaType.APPLICATION_JSON)
        .content(json.writeValueAsBytes(hEnd))).andExpect(status().isOk());
    try (var lines = Files.lines(Path.of(completed.rawLogPath()).getParent().resolve("markers.jsonl"))) {
      assertThat(lines.count()).isEqualTo(3);
    }
    mvc.perform(post("/api/load/v2/phases/activate").contentType(MediaType.APPLICATION_JSON)
        .content(json.writeValueAsBytes(Map.of("loadSessionId", "foreign-session", "activationId", "operation"))))
        .andExpect(status().isConflict());
  }

  @Test
  void phaseTailDoesNotStopBeforeLateHendAndEmergencyTtlFailsAnOrphanSource() throws Exception {
    var control = RecoveryControlSpec.pilotDefaults(RecoveryControlSpec.Mode.COORDINATED);
    var recovery = new RecoverySpec("FIXED", false, false, 1, 1, 4, 1, 2, .7,
        Duration.ofSeconds(2), Duration.ofSeconds(15), Duration.ofSeconds(6), 1, .85, 2, 100,
        Duration.ofSeconds(4), 1, 1, 3, 3, 3, null, control);
    var settings = new ru.nsu.replicarecovery.model.ControlSettingsSnapshot(
        new SloSpec(2500, .03, Duration.ofSeconds(90), 180000), recovery);
    var phases = new ru.nsu.replicarecovery.load.core.LoadCommand(new LoadSpec(LoadMode.CONSTANT, 128,
        List.of(new LoadSegment(Duration.ofMillis(10), 100))), 42);
    var measurement = new ru.nsu.replicarecovery.model.MeasurementSpec(Duration.ofMillis(50), Duration.ofMillis(20),
        ru.nsu.replicarecovery.model.MeasurementSpec.PhaseAnchor.RECOVERY_STARTED, false);
    var started = service.start(phases, settings, measurement, Duration.ofSeconds(5));
    service.captureMarker(started.runId(), "h-start", ru.nsu.replicarecovery.model.SourceMarkerV2.Kind.H_START);
    service.activatePhases(started.runId(), "operation");
    org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(2)).until(() -> service.status().requestCount() >= 5);
    assertThat(service.status().state()).isEqualTo("RUNNING");
    service.captureMarker(started.runId(), "h-end", ru.nsu.replicarecovery.model.SourceMarkerV2.Kind.H_END);
    assertThat(service.completion().get(3, TimeUnit.SECONDS).state()).isEqualTo("COMPLETED");
    var orphan = service.start(phases, settings, measurement, Duration.ofMillis(100));
    var expired = service.completion().get(3, TimeUnit.SECONDS);
    assertThat(expired.state()).isEqualTo("FAILED");
    assertThat(expired.error()).contains("SOURCE_EMERGENCY_TTL_EXCEEDED");
    var metadata = json.readTree(Files.readString(Path.of(orphan.rawLogPath()).getParent().resolve("source.json")));
    assertThat(metadata.path("phaseTailPolicy").asText()).isEqualTo("HOLD_LAST_UNTIL_H_END");
    assertThat(metadata.path("maxRunDuration").asText()).isEqualTo("PT0.1S");
  }

  @Test
  void capturesOnlyForTheActiveSessionAndRejectsOldGenerationOrStop() throws Exception {
    start(Duration.ofSeconds(30));
    var snapshot = service.currentV2();
    byte[] body = json.writeValueAsBytes(Map.of("loadSessionId", snapshot.loadSessionId(),
        "sourceInstanceId", snapshot.sourceInstanceId(), "actionGeneration", 7));
    String captured = mvc.perform(post("/api/load/v2/barriers").contentType(MediaType.APPLICATION_JSON)
        .content(body)).andExpect(status().isOk()).andExpect(jsonPath("$.actionGeneration").value(7))
        .andReturn().getResponse().getContentAsString();
    String repeated = mvc.perform(post("/api/load/v2/barriers").contentType(MediaType.APPLICATION_JSON)
        .content(body)).andExpect(status().isOk()).andReturn().getResponse().getContentAsString();
    assertThat(json.readTree(repeated)).isEqualTo(json.readTree(captured));
    mvc.perform(post("/api/load/v2/barriers").contentType(MediaType.APPLICATION_JSON)
        .content(new String(body, java.nio.charset.StandardCharsets.UTF_8).replace("\"actionGeneration\":7", "\"actionGeneration\":6")))
        .andExpect(status().isConflict());
    mvc.perform(post("/api/load/v2/barriers").contentType(MediaType.APPLICATION_JSON)
        .content(json.writeValueAsBytes(Map.of("loadSessionId", "foreign-session",
            "sourceInstanceId", snapshot.sourceInstanceId(), "actionGeneration", 8))))
        .andExpect(status().isConflict());
    service.stop();
    mvc.perform(post("/api/load/v2/barriers").contentType(MediaType.APPLICATION_JSON).content(body))
        .andExpect(status().isConflict());
  }

  @Test
  void validatesBarrierRequestsAndDoesNotPretendLegacySessionsAreV2() throws Exception {
    mvc.perform(get("/api/load/v2/metrics/current")).andExpect(status().isConflict());
    mvc.perform(post("/api/load/v2/barriers").contentType(MediaType.APPLICATION_JSON).content("{}"))
        .andExpect(status().isBadRequest());
    mvc.perform(post("/api/load/start").contentType(MediaType.APPLICATION_JSON)
        .content(json.writeValueAsBytes(LoadControllerTest.request(100))))
        .andExpect(status().isAccepted());
    mvc.perform(get("/api/load/v2/metrics/current")).andExpect(status().isConflict());
  }

  @Test
  void barrierGenerationMustBeAnExactNonNegativeLong() throws Exception {
    start(Duration.ofSeconds(30));
    var snapshot = service.currentV2();
    for (String value : List.of("1.5", "\"7\"", "null", "true", "9223372036854775808", "-1")) {
      String body = "{\"loadSessionId\":\"" + snapshot.loadSessionId()
          + "\",\"sourceInstanceId\":\"" + snapshot.sourceInstanceId()
          + "\",\"actionGeneration\":" + value + "}";
      mvc.perform(post("/api/load/v2/barriers").contentType(MediaType.APPLICATION_JSON).content(body))
          .andExpect(status().isBadRequest());
    }
  }

  private void start(Duration duration) throws Exception {
    var control = RecoveryControlSpec.pilotDefaults(RecoveryControlSpec.Mode.COORDINATED);
    var recovery = new RecoverySpec("FIXED", false, false, 1, 1, 4, 1, 2, .7,
        Duration.ofSeconds(2), Duration.ofSeconds(15), Duration.ofSeconds(6), 1, .85, 2, 100,
        Duration.ofSeconds(4), 1, 1, 3, 3, 3, null, control);
    var request = new LoadStartRequest(new LoadSpec(LoadMode.CONSTANT, 1024,
        List.of(new LoadSegment(duration, 400))),
        new SloSpec(2500, .03, Duration.ofSeconds(90), 180000), recovery, 42);
    mvc.perform(post("/api/load/start").contentType(MediaType.APPLICATION_JSON)
        .content(json.writeValueAsBytes(request)))
        .andExpect(status().isAccepted());
  }
}
