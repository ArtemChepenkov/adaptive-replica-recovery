package ru.nsu.replicarecovery.runner.results;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import ru.nsu.replicarecovery.model.ExperimentSpec;
import ru.nsu.replicarecovery.model.ExperimentSpecValidator;
import ru.nsu.replicarecovery.model.ExperimentState;
import ru.nsu.replicarecovery.runner.domain.ExperimentOutcome;
import ru.nsu.replicarecovery.runner.domain.ExperimentRecord;
import ru.nsu.replicarecovery.runner.lab.CleanupResult;
import ru.nsu.replicarecovery.runner.lifecycle.ExperimentStateMachine;
import ru.nsu.replicarecovery.runner.lifecycle.MeasurementTimeline;
import ru.nsu.replicarecovery.runner.metrics.MonitoringSnapshot;
import ru.nsu.replicarecovery.model.ControlStatusV2;
import ru.nsu.replicarecovery.model.ObservationSnapshotV2;
import ru.nsu.replicarecovery.runner.config.NormalizedControlConfig;

public final class FileExperimentResultStore implements ExperimentResultStore {
  static final String LEGACY_HEADER = "timestamp,produceP99Ms,errorRate,offeredRps,achievedRps,"
      + "throttleBytesPerSecond,remainingBytes,progressBytesPerSecond,criticalPartitions,safeState,"
      + "brokerCpuPercent,brokerNetworkOutBytesPerSecond,brokerDiskWriteBytesPerSecond\n";
  static final String HEADER = LEGACY_HEADER.stripTrailing() + ",monitoringSnapshot\n";
  private final Path root;
  private final Path loadRoot;
  private final Clock clock;
  private final ObjectMapper json = JsonMapper.builder().findAndAddModules()
      .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
      .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
      .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
      .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
      .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
      .disable(SerializationFeature.WRITE_DURATIONS_AS_TIMESTAMPS).build();
  private final ConcurrentHashMap<String, Object> locks = new ConcurrentHashMap<>();
  private final ConcurrentHashMap<Path, JournalIndex> journalIndexes = new ConcurrentHashMap<>();
  private final ExperimentStateMachine states = new ExperimentStateMachine();
  private final SummaryCalculator calculator = new SummaryCalculator();

  public FileExperimentResultStore(Path root, Clock clock) {
    this(root, clock, root.resolve("load"));
  }

  public FileExperimentResultStore(Path root, Clock clock, Path loadRoot) {
    this.root = root.toAbsolutePath().normalize();
    this.loadRoot = loadRoot.toAbsolutePath().normalize();
    this.clock = clock;
    io(() -> { Files.createDirectories(this.root); return null; });
  }

  @Override
  public ExperimentRecord create(String id, ExperimentSpec spec) {
    return locked(id, () -> {
      new ExperimentSpecValidator().validate(spec);
      Instant now = clock.instant();
      ExperimentRecord record = new ExperimentRecord(1, id, spec, ExperimentState.CREATED,
          ExperimentOutcome.COMPLETED, "COMPLETED", now, now, null, null, null, null);
      return io(() -> {
        Files.createDirectory(directory(id));
        writeAtomic(directory(id).resolve("experiment.json"), record);
        Files.writeString(directory(id).resolve("metrics.csv"), HEADER, StandardCharsets.UTF_8,
            StandardOpenOption.CREATE_NEW);
        Files.createFile(directory(id).resolve("decisions.jsonl"));
        Files.createFile(directory(id).resolve("events.log"));
        if (spec.schemaVersion() == 2) {
          Files.createFile(directory(id).resolve("actions.jsonl"));
          Files.createFile(directory(id).resolve("observations.jsonl"));
          Files.createFile(directory(id).resolve("metrics-v2.jsonl"));
          Files.createFile(directory(id).resolve("measurement-markers.jsonl"));
          writeAtomic(directory(id).resolve("normalized-control.json"), normalized(spec));
        }
        event(id, "runner", "INFO", "CREATED");
        return record;
      });
    });
  }

  @Override
  public ExperimentRecord get(String id) {
    return locked(id, () -> readRecord(id));
  }

  @Override
  public List<ExperimentRecord> list() {
    return io(() -> {
      List<ExperimentRecord> records = new ArrayList<>();
      try (var directories = Files.list(root)) {
        for (Path path : directories.sorted().toList()) {
          if (Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS)
              && Files.isRegularFile(path.resolve("experiment.json"), LinkOption.NOFOLLOW_LINKS)) {
            records.add(get(path.getFileName().toString()));
          }
        }
      }
      return List.copyOf(records);
    });
  }

  @Override
  public ExperimentRecord transition(String id, ExperimentState next) {
    return locked(id, () -> {
      ExperimentRecord record = readRecord(id);
      if (next == ExperimentState.COMPLETED || next == ExperimentState.FAILED
          || next == ExperimentState.CANCELLED) {
        throw new IllegalArgumentException("terminal state can only be written by finish after cleanup");
      }
      if (next == ExperimentState.STOPPING && record.state() != ExperimentState.RUNNING
          && record.plannedOutcome() != ExperimentOutcome.CANCELLED) {
        throw new IllegalArgumentException("early stop requires a planned cancellation");
      }
      if (next == ExperimentState.CLEANING_UP && record.state() != ExperimentState.STOPPING
          && record.plannedOutcome() != ExperimentOutcome.FAILED) {
        throw new IllegalArgumentException("early cleanup requires a planned failure");
      }
      states.transition(record.state(), next);
      return saveState(record, next, record.plannedOutcome(), record.reason());
    });
  }

  @Override
  public ExperimentRecord planOutcome(String id, ExperimentOutcome outcome, String reason) {
    return locked(id, () -> {
      ExperimentRecord record = writable(id);
      if (outcome == null || reason == null || reason.isBlank()) {
        throw new IllegalArgumentException("outcome and reason are required");
      }
      if ((record.plannedOutcome() == ExperimentOutcome.FAILED && outcome != ExperimentOutcome.FAILED)
          || (record.plannedOutcome() == ExperimentOutcome.CANCELLED && outcome == ExperimentOutcome.COMPLETED)) {
        throw new IllegalArgumentException("cannot replace a failure or cancellation with success");
      }
      if (outcome == ExperimentOutcome.COMPLETED && record.state() != ExperimentState.RUNNING
          && record.state() != ExperimentState.STOPPING) {
        throw new IllegalArgumentException("successful completion requires the running phase");
      }
      ExperimentState next = outcome == ExperimentOutcome.FAILED
          ? ExperimentState.CLEANING_UP : ExperimentState.STOPPING;
      if (record.state() == ExperimentState.CLEANING_UP) {
        next = ExperimentState.CLEANING_UP;
      }
      if (next != record.state()) {
        states.transition(record.state(), next);
      }
      return saveState(record, next, outcome, reason);
    });
  }

  @Override
  public ExperimentRecord recordTimings(String id, Instant faultAt, Instant recoveryStartedAt) {
    return locked(id, () -> {
      ExperimentRecord record = writable(id);
      checkTiming(record, faultAt);
      checkTiming(record, recoveryStartedAt);
      if ((record.faultAt() != null && !record.faultAt().equals(faultAt))
          || (record.recoveryStartedAt() != null && !record.recoveryStartedAt().equals(recoveryStartedAt))) {
        throw new IllegalArgumentException("actual experiment timings cannot be overwritten");
      }
      if (record.spec().schemaVersion() == 1 && faultAt != null && recoveryStartedAt != null && recoveryStartedAt.isBefore(faultAt)) {
        throw new IllegalArgumentException("recovery must not start before the fault");
      }
      ExperimentRecord updated = new ExperimentRecord(1, id, record.spec(), record.state(),
          record.plannedOutcome(), record.reason(), record.createdAt(), now(record), faultAt,
          recoveryStartedAt, record.recoveryFinishedAt(), record.measurementEndedAt(), record.timeline());
      writeRecord(updated);
      return updated;
    });
  }

  @Override
  public ExperimentRecord recordRecoveryFinished(String id, Instant finishedAt) {
    return locked(id, () -> {
      ExperimentRecord record = writable(id);
      checkTiming(record, finishedAt);
      if (finishedAt == null || record.recoveryStartedAt() == null
          || record.spec().schemaVersion() == 1 && finishedAt.isBefore(record.recoveryStartedAt())) {
        throw new IllegalArgumentException("recovery completion requires its start time");
      }
      if (record.recoveryFinishedAt() != null && !record.recoveryFinishedAt().equals(finishedAt)) {
        throw new IllegalArgumentException("actual recovery completion cannot be overwritten");
      }
      ExperimentRecord updated = new ExperimentRecord(1, id, record.spec(), record.state(),
          record.plannedOutcome(), record.reason(), record.createdAt(), now(record), record.faultAt(),
          record.recoveryStartedAt(), finishedAt, record.measurementEndedAt(), record.timeline());
      writeRecord(updated);
      return updated;
    });
  }

  @Override
  public void appendMetric(String id, ExperimentMetricRow row) {
    locked(id, () -> {
      writable(id);
      Object[] fields = {row.timestamp(), row.produceP99Ms(), row.errorRate(), row.offeredRps(),
          row.achievedRps(), row.throttleBytesPerSecond(), row.remainingBytes(), row.progressBytesPerSecond(),
          row.criticalPartitions(), row.safeState(), row.brokerCpuPercent(),
          row.brokerNetworkOutBytesPerSecond(), row.brokerDiskWriteBytesPerSecond()};
      List<String> values = new ArrayList<>();
      for (Object field : fields) {
        values.add(field == null ? "" : field.toString());
      }
      String header = io(() -> {
        try (var reader = Files.newBufferedReader(directory(id).resolve("metrics.csv"), StandardCharsets.UTF_8)) {
          return reader.readLine();
        }
      });
      if (HEADER.stripTrailing().equals(header)) {
        values.add(row.monitoring() == null ? "" : "\"" + encode(row.monitoring()).replace("\"", "\"\"") + "\"");
      } else if (!LEGACY_HEADER.stripTrailing().equals(header) || row.monitoring() != null) {
        throw new IllegalArgumentException("cannot append monitoring to an invalid or legacy metrics CSV header");
      }
      append(id, "metrics.csv", String.join(",", values));
      return null;
    });
  }

  @Override
  public void appendMetricV2(String id, ExperimentMetricRow row, long runnerElapsedNanos, ControlStatusV2 controlStatus) {
    appendMetricV2(id, row, runnerElapsedNanos, controlStatus, null, null);
  }

  @Override public void appendMetricV2(String id, ExperimentMetricRow row, long runnerElapsedNanos,
      ControlStatusV2 controlStatus, ObservationSnapshotV2 observation, Long sourceAgeNanos) {
    locked(id, () -> {
      requireV2(id);
      var sample = new V2MetricSample(2, runnerElapsedNanos, row, controlStatus, observation, sourceAgeNanos);
      Map<String, Object> entry = new LinkedHashMap<>();
      entry.put("schemaVersion", sample.schemaVersion());
      entry.put("runnerElapsedNanos", sample.runnerElapsedNanos());
      entry.put("row", sample.row());
      entry.put("controlStatus", sample.controlStatus());
      entry.put("observation", sample.observation());
      entry.put("sourceAgeNanos", sample.sourceAgeNanos());
      if (appendUnique(id, "metrics-v2.jsonl", "runnerElapsedNanos", entry)) appendMetric(id, row);
      return null;
    });
  }

  @Override
  public void recordMeasurementTimeline(String id, MeasurementTimeline.Snapshot timeline) {
    locked(id, () -> {
      ExperimentRecord record = writable(id);
      if (record.spec().schemaVersion() != 2) throw new IllegalArgumentException("timeline requires schemaVersion 2");
      validateTimeline(record, timeline);
      var updated = new ExperimentRecord(record.schemaVersion(), id, record.spec(), record.state(),
          record.plannedOutcome(), record.reason(), record.createdAt(), now(record), utc(timeline.faultConfirmed()),
          utc(timeline.recoveryStarted()), utc(timeline.recoveryFinished()), utc(timeline.measurementStopped()), timeline);
      writeRecord(updated);
      return null;
    });
  }

  @Override
  public void appendMeasurementMarker(String id, Map<String, ?> exchange) {
    locked(id, () -> {
      requireV2(id);
      var tree = json.valueToTree(exchange);
      var marker = io(() -> json.treeToValue(tree.path("sourceMarker"), ru.nsu.replicarecovery.model.SourceMarkerV2.class));
      long before = markerElapsed(tree, "runnerBeforeElapsedNanos");
      long after = markerElapsed(tree, "runnerAfterElapsedNanos");
      long rtt = markerElapsed(tree, "rttNanos");
      if (after < before || rtt != after - before
          || !tree.path("eventId").asText().equals(id + ":" + marker.kind())) {
        throw new IllegalArgumentException("measurement marker requires an event identity and ordered Runner transport bounds");
      }
      Instant.parse(tree.path("runnerBeforeUtc").asText());
      Instant.parse(tree.path("runnerAfterUtc").asText());
      Path sourcePath = directory(id).resolve("control-source.json");
      if (Files.exists(sourcePath) && !io(() -> json.readTree(sourcePath.toFile())).path("loadSessionId").asText()
          .equals(marker.loadSessionId())) throw new IllegalArgumentException("measurement marker session mismatch");
      appendUnique(id, "measurement-markers.jsonl", "eventId", new LinkedHashMap<>(exchange));
      return null;
    });
  }

  private static long markerElapsed(com.fasterxml.jackson.databind.JsonNode tree, String field) {
    var value = tree.path(field);
    if (!value.isIntegralNumber() || !value.canConvertToLong() || value.longValue() < 0) {
      throw new IllegalArgumentException("measurement marker " + field + " must be a non-negative integer");
    }
    return value.longValue();
  }

  private static Instant utc(MeasurementTimeline.Mark mark) { return mark == null ? null : mark.utc(); }

  private static void validateTimeline(ExperimentRecord record, MeasurementTimeline.Snapshot timeline) {
    if (timeline == null || timeline.observedNow() == null || !record.spec().measurement().horizon().equals(timeline.horizon())) {
      throw new IllegalArgumentException("timeline requires the configured horizon and an observed monotonic clock");
    }
    var marks = new MeasurementTimeline.Mark[] {timeline.faultConfirmed(), timeline.recoveryStarted(), timeline.recoveryAccepted(),
        timeline.firstObservedActive(), timeline.recoveryFinished(), timeline.controlPhasesActivated(), timeline.measurementStopped()};
    for (var mark : marks) {
      if (mark != null && mark.elapsedNanos() > timeline.observedNow().elapsedNanos()) {
        throw new IllegalArgumentException("timeline mark must not follow observedNow");
      }
    }
    if (timeline.recoveryStarted() != null && timeline.controlPhasesActivated() != null
        || timeline.recoveryFinished() != null && timeline.recoveryStarted() == null) {
      throw new IllegalArgumentException("timeline recovery and no-recovery anchors must be consistent");
    }
    for (int i = 1; i < 6; i++) {
      if (marks[i] != null && (timeline.faultConfirmed() == null
          || marks[i].elapsedNanos() < timeline.faultConfirmed().elapsedNanos())) {
        throw new IllegalArgumentException("timeline phase marks require a preceding fault");
      }
    }
    for (var mark : new MeasurementTimeline.Mark[] {timeline.recoveryAccepted(), timeline.firstObservedActive(), timeline.recoveryFinished()}) {
      if (mark != null && (timeline.recoveryStarted() == null || mark.elapsedNanos() < timeline.recoveryStarted().elapsedNanos())) {
        throw new IllegalArgumentException("timeline recovery observations require an ordered start");
      }
    }
    if (timeline.measurementStopped() != null && timeline.faultConfirmed() != null
        && timeline.measurementStopped().elapsedNanos() < timeline.faultConfirmed().elapsedNanos()) {
      throw new IllegalArgumentException("timeline measurement stop must not precede the fault");
    }
    timeline.plannedHorizonEndElapsedNanos();
    var previous = record.timeline();
    if (previous != null) {
      var old = new MeasurementTimeline.Mark[] {previous.faultConfirmed(), previous.recoveryStarted(), previous.recoveryAccepted(),
          previous.firstObservedActive(), previous.recoveryFinished(), previous.controlPhasesActivated(), previous.measurementStopped()};
      for (int i = 0; i < marks.length; i++) {
        if (old[i] != null && !old[i].equals(marks[i])) throw new IllegalArgumentException("timeline marks cannot be overwritten");
      }
      if (timeline.observedNow().elapsedNanos() < previous.observedNow().elapsedNanos()) {
        throw new IllegalArgumentException("timeline observed monotonic time must not regress");
      }
    }
  }

  @Override
  public void appendDecision(String id, Map<String, ?> decision) {
    locked(id, () -> {
      writable(id);
      Map<String, Object> fields = new LinkedHashMap<>(decision);
      fields.put("timestamp", clock.instant());
      append(id, "decisions.jsonl", encode(fields));
      return null;
    });
  }

  /** Bind the saved input to the source used in preflight before starting recovery. */
  @Override
  public void recordControlSource(String id, ObservationSnapshotV2 source, Map<String, String> softwareRevisions) {
    locked(id, () -> {
      ExperimentSpec spec = writable(id).spec();
      if (spec.schemaVersion() != 2 || source == null
          || !NormalizedControlConfig.controlHash(spec).equals(source.controlHash())
          || !new ru.nsu.replicarecovery.model.ControlSettingsSnapshot(spec.slo(), spec.recovery()).equals(source.controlSettings())
          || softwareRevisions == null || softwareRevisions.isEmpty()
          || softwareRevisions.values().stream().anyMatch(value -> value == null || value.isBlank())) {
        throw new IllegalArgumentException("matching V2 source and explicit software revisions required");
      }
      Map<String, Object> document = normalized(spec);
      document.put("loadSessionId", source.loadSessionId());
      document.put("sourceInstanceId", source.sourceInstanceId());
      document.put("softwareRevisions", Map.copyOf(softwareRevisions));
      Path path = directory(id).resolve("control-source.json");
      io(() -> {
        String encoded = encode(document);
        if (Files.exists(path)) {
          if (!json.readTree(path.toFile()).equals(json.readTree(encoded))) {
            throw new IllegalArgumentException("control source/configuration cannot be overwritten");
          }
        } else {
          Files.writeString(path, encoded, StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW);
        }
        return null;
      });
      return null;
    });
  }

  @Override
  public void appendAction(String id, ControlStatusV2.Action action) {
    locked(id, () -> {
      requireV2(id);
      Map<String, Object> entry = new LinkedHashMap<>();
      String actionId = action.executionId() + ":" + action.actionGeneration();
      entry.put("actionId", actionId);
      entry.put("eventId", actionId + ":" + action.status());
      entry.put("action", action);
      appendUnique(id, "actions.jsonl", "eventId", entry);
      return null;
    });
  }

  /** Post-cleanup control diagnostic, deliberately outside the measurement sample/time domain. */
  @Override
  public void recordFinalControlStatus(String id, String expectedExecutionId, ControlStatusV2 status) {
    locked(id, () -> {
      ExperimentRecord record = writable(id);
      if (record.spec().schemaVersion() != 2 || record.spec().measurement().noRecoveryControl()
          || record.state() != ExperimentState.STOPPING && record.state() != ExperimentState.CLEANING_UP
          || expectedExecutionId == null || expectedExecutionId.isBlank() || status == null
          || !expectedExecutionId.equals(status.executionId()) || status.phase() != ControlStatusV2.Phase.STOPPED
          || status.applied() != null) {
        throw new IllegalArgumentException("final control status requires own stopped V2 execution during cleanup");
      }
      var counts = status.configWrites();
      if (counts != null && counts.invocationAttempts() - counts.synchronousFailures()
          - counts.asyncCompletedBatches() - counts.asyncFailedBatches() != 0) {
        throw new IllegalArgumentException("final control status must not contain pending config API outcomes");
      }
      Map<String, Object> document = new LinkedHashMap<>();
      document.put("schemaVersion", 1);
      document.put("runnerExperimentId", id);
      document.put("executionId", expectedExecutionId);
      document.put("controlStatus", status);
      document.put("interpretation", "POST_CLEANUP_CONTROL_DIAGNOSTIC_NOT_MEASUREMENT_SAMPLE");
      Path path = directory(id).resolve("control-status-final.json");
      io(() -> {
        String encoded = encode(document);
        if (Files.exists(path)) {
          if (!json.readTree(path.toFile()).equals(json.readTree(encoded))) {
            throw new IllegalArgumentException("final control status cannot be overwritten");
          }
        } else {
          writeAtomic(path, document);
        }
        return null;
      });
      return null;
    });
  }

  @Override
  public void appendObservation(String id, ObservationSnapshotV2 observation) {
    locked(id, () -> {
      ExperimentSpec spec = requireV2(id);
      if (!NormalizedControlConfig.controlHash(spec).equals(observation.controlHash())
          || !new ru.nsu.replicarecovery.model.ControlSettingsSnapshot(spec.slo(), spec.recovery())
              .equals(observation.controlSettings())) {
        throw new IllegalArgumentException("observation controlHash/settings mismatch");
      }
      Path sourcePath = directory(id).resolve("control-source.json");
      if (Files.exists(sourcePath)) {
        var source = io(() -> json.readTree(sourcePath.toFile()));
        if (!source.path("loadSessionId").asText().equals(observation.loadSessionId())) {
          throw new IllegalArgumentException("observation session mismatch");
        }
      }
      Map<String, Object> entry = new LinkedHashMap<>();
      entry.put("observationId", observation.loadSessionId() + ":" + observation.sourceInstanceId()
          + ":" + observation.snapshotSequence());
      entry.put("observation", observation);
      appendUnique(id, "observations.jsonl", "observationId", entry);
      return null;
    });
  }

  @Override
  public void appendEffect(String id, String executionId, ControlStatusV2.Effect effect) {
    locked(id, () -> {
      requireV2(id);
      if (executionId == null || executionId.isBlank() || effect == null) {
        throw new IllegalArgumentException("effect executionId and payload are required");
      }
      Map<String, Object> entry = new LinkedHashMap<>();
      entry.put("eventType", "EFFECT");
      entry.put("executionId", executionId);
      entry.put("eventId", executionId + ":effect:" + effect.eventSequence());
      entry.put("effect", effect);
      appendUnique(id, "actions.jsonl", "eventId", entry);
      return null;
    });
  }

  public List<Map<String, Object>> actions(String id) { return readJournal(id, "actions.jsonl"); }
  public List<Map<String, Object>> observations(String id) { return readJournal(id, "observations.jsonl"); }

  private ExperimentSpec requireV2(String id) {
    ExperimentSpec spec = writable(id).spec();
    if (spec.schemaVersion() != 2) throw new IllegalArgumentException("V2 results require schemaVersion 2");
    return spec;
  }

  private boolean appendUnique(String id, String filename, String key, Map<String, Object> entry) {
    var tree = io(() -> json.readTree(encode(entry)));
    Path path = directory(id).resolve(filename);
    JournalIndex index = journalIndexes.computeIfAbsent(path, ignored -> io(() -> {
      var hydrated = new JournalIndex();
      try (var reader = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
        for (String line; (line = reader.readLine()) != null;) {
          var previous = json.readTree(line);
          hydrated.record(previous, key, journalDigest(previous));
        }
      }
      return hydrated;
    }));
    String eventId = tree.path(key).asText();
    String digest = journalDigest(tree);
    String previousDigest = index.digests.get(eventId);
    boolean effect = "EFFECT".equals(tree.path("eventType").asText());
    boolean metric = filename.equals("metrics-v2.jsonl");
    String executionId = tree.path("executionId").asText();
    long sequence = metric ? tree.path("runnerElapsedNanos").asLong() : tree.path("effect").path("eventSequence").asLong();
    long highWater = metric ? index.metricElapsed : index.effectSequences.getOrDefault(executionId, -1L);
    boolean newerEffect = effect && sequence > highWater
        && (index.effectSequences.containsKey(executionId) || !index.executionOverflow);
    boolean newerMetric = metric && sequence > highWater;
    if (previousDigest == null && !newerEffect && !newerMetric) {
      // Evicted/unknown IDs use a bounded-memory streaming lookup, never readAllLines.
      JournalLookup found = io(() -> {
        String foundDigest = null;
        long foundSequence = -1;
        try (var reader = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
          for (String line; (line = reader.readLine()) != null;) {
            var previous = json.readTree(line);
            if (eventId.equals(previous.path(key).asText())) foundDigest = journalDigest(previous);
            if (effect && "EFFECT".equals(previous.path("eventType").asText())
                && executionId.equals(previous.path("executionId").asText())) {
              foundSequence = Math.max(foundSequence, previous.path("effect").path("eventSequence").asLong());
            }
            if (metric) foundSequence = Math.max(foundSequence, previous.path("runnerElapsedNanos").asLong());
          }
        }
        return new JournalLookup(foundDigest, foundSequence);
      });
      previousDigest = found.digest();
      highWater = Math.max(highWater, found.effectSequence());
      if (effect && highWater >= 0) index.rememberEffectSequence(executionId, highWater);
      if (metric) index.metricElapsed = highWater;
    }
    if (previousDigest != null) {
      if (!digest.equals(previousDigest)) throw new IllegalArgumentException("conflicting duplicate " + key);
      index.record(tree, key, digest);
      return false;
    }
    if (effect && sequence <= highWater) {
      throw new IllegalArgumentException("effect eventSequence must increase within an execution");
    }
    if (metric && sequence <= highWater) throw new IllegalArgumentException("metric elapsed time must strictly increase");
    append(id, filename, encode(entry));
    index.record(tree, key, digest);
    return true;
  }

  private String journalDigest(com.fasterxml.jackson.databind.JsonNode node) {
    try {
      return java.util.HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256")
          .digest(encode(sortedJournal(node)).getBytes(StandardCharsets.UTF_8)));
    } catch (java.security.NoSuchAlgorithmException impossible) { throw new IllegalStateException(impossible); }
  }

  private Object sortedJournal(com.fasterxml.jackson.databind.JsonNode node) {
    if (node.isObject()) {
      var fields = new java.util.TreeMap<String, Object>();
      node.fields().forEachRemaining(field -> fields.put(field.getKey(), sortedJournal(field.getValue())));
      return fields;
    }
    if (node.isArray()) {
      var values = new ArrayList<>();
      node.forEach(value -> values.add(sortedJournal(value)));
      return values;
    }
    return node;
  }

  private record JournalLookup(String digest, long effectSequence) { }

  private static final class JournalIndex {
    private static final int MAX_ENTRIES = 4096;
    private final LinkedHashMap<String, String> digests = new LinkedHashMap<>(16, .75f, true);
    private final LinkedHashMap<String, Long> effectSequences = new LinkedHashMap<>(16, .75f, true);
    private boolean executionOverflow;
    private long metricElapsed = -1;

    private void record(com.fasterxml.jackson.databind.JsonNode entry, String key, String digest) {
      digests.put(entry.path(key).asText(), digest);
      if (digests.size() > MAX_ENTRIES) digests.remove(digests.keySet().iterator().next());
      if (entry.has("runnerElapsedNanos") && entry.has("row")) {
        metricElapsed = Math.max(metricElapsed, entry.path("runnerElapsedNanos").asLong());
      }
      if ("EFFECT".equals(entry.path("eventType").asText())) {
        String executionId = entry.path("executionId").asText();
        long sequence = entry.path("effect").path("eventSequence").asLong();
        rememberEffectSequence(executionId, sequence);
      }
    }

    private void rememberEffectSequence(String executionId, long sequence) {
      effectSequences.put(executionId, Math.max(sequence, effectSequences.getOrDefault(executionId, -1L)));
      if (effectSequences.size() > MAX_ENTRIES) {
        effectSequences.remove(effectSequences.keySet().iterator().next());
        executionOverflow = true;
      }
    }
  }

  private Map<String, Object> normalized(ExperimentSpec spec) {
    Map<String, Object> document = new LinkedHashMap<>();
    document.put("schemaVersion", 2);
    document.put("policyVersion", "coordinated-v2");
    document.put("canonicalInput", NormalizedControlConfig.fullCanonicalJson(spec));
    document.put("configurationHash", NormalizedControlConfig.configurationHash(spec));
    document.put("canonicalControl", NormalizedControlConfig.canonicalJson(spec));
    document.put("controlHash", NormalizedControlConfig.controlHash(spec));
    return document;
  }

  @Override
  public void appendEvent(String id, String source, String severity, String message) {
    locked(id, () -> {
      writable(id);
      event(id, source, severity, message);
      return null;
    });
  }

  @Override
  public ExperimentSummary finish(String id, CleanupResult cleanup) {
    return locked(id, () -> {
      ExperimentRecord record = readRecord(id);
      if (record.terminal()) {
        return io(() -> json.readValue(directory(id).resolve("summary.json").toFile(), ExperimentSummary.class));
      }
      if (record.state() != ExperimentState.CLEANING_UP) {
        throw new IllegalStateException("cleanup state is required before finish");
      }
      if (cleanup == null || !cleanup.attempted()) {
        throw new IllegalArgumentException("cleanup must be attempted before finish");
      }
      for (String file : List.of("experiment.json", "metrics.csv", "decisions.jsonl", "events.log")) {
        if (!Files.isRegularFile(directory(id).resolve(file), LinkOption.NOFOLLOW_LINKS)) {
          throw new IllegalStateException("missing result file: " + file);
        }
      }
      if (record.spec().schemaVersion() == 2) {
        for (String file : List.of("normalized-control.json", "actions.jsonl", "observations.jsonl",
            "metrics-v2.jsonl", "measurement-markers.jsonl")) {
          if (!Files.isRegularFile(directory(id).resolve(file), LinkOption.NOFOLLOW_LINKS)) {
            throw new IllegalStateException("missing V2 result file: " + file);
          }
        }
      }
      Instant finishedAt = now(record);
      if (record.spec().schemaVersion() == 2) return finishV2(record, finishedAt, cleanup);
      List<ExperimentMetricRow> rows;
      boolean dataComplete = true;
      try {
        rows = readMetrics(id);
      } catch (RuntimeException exception) {
        if (record.plannedOutcome() != ExperimentOutcome.FAILED) {
          throw exception;
        }
        dataComplete = false;
        event(id, "runner", "ERROR", "METRICS_UNREADABLE: " + exception.getClass().getSimpleName());
        try {
          rows = readMetrics(id, true);
        } catch (RuntimeException unreadable) {
          rows = List.of();
        }
      }
      ExperimentSummary summary = calculator.calculate(record, rows, finishedAt,
          record.plannedOutcome(), record.reason(), cleanup).withFilesComplete(dataComplete);
      states.transition(record.state(), summary.finalState());
      event(id, "runner", cleanup.success() ? "INFO" : "ERROR", "CLEANUP_ATTEMPTED");
      io(() -> { writeAtomic(directory(id).resolve("summary.json"), summary); return null; });
      ExperimentRecord terminal = new ExperimentRecord(1, id, record.spec(), summary.finalState(),
          record.plannedOutcome(), summary.reason(), record.createdAt(), finishedAt, record.faultAt(),
          record.recoveryStartedAt(), record.recoveryFinishedAt(), record.measurementEndedAt(), record.timeline());
      // The final marker is last: a crash between these writes is recovered as incomplete.
      writeRecord(terminal);
      return summary;
    });
  }

  private ExperimentSummary finishV2(ExperimentRecord record, Instant finishedAt, CleanupResult cleanup) {
    List<V2MetricSample> points;
    boolean complete = true;
    try {
      points = readMetricsV2(record.id(), false);
    } catch (RuntimeException invalid) {
      if (record.plannedOutcome() != ExperimentOutcome.FAILED) throw invalid;
      complete = false;
      points = readMetricsV2(record.id(), true);
      event(record.id(), "runner", "ERROR", "V2_METRICS_UNREADABLE: " + invalid.getClass().getSimpleName());
    }
    try {
      if (!readMetrics(record.id()).equals(points.stream().map(V2MetricSample::row).toList())) {
        complete = false;
        event(record.id(), "runner", "ERROR", "V2_COMPATIBILITY_CSV_INCOMPLETE");
      }
    } catch (RuntimeException invalid) {
      complete = false;
      event(record.id(), "runner", "ERROR", "V2_COMPATIBILITY_CSV_UNREADABLE");
    }
    var result = new MonotonicSummaryCalculator().calculate(record, points, finishedAt,
        record.plannedOutcome(), record.reason(), cleanup, requestOutcomes(record.id()));
    var summary = result.summary().withFilesComplete(complete);
    states.transition(record.state(), summary.finalState());
    event(record.id(), "runner", cleanup.success() ? "INFO" : "ERROR", "CLEANUP_ATTEMPTED");
    io(() -> {
      writeAtomic(directory(record.id()).resolve("measurement-summary.json"), result.measurement());
      writeAtomic(directory(record.id()).resolve("summary.json"), summary);
      return null;
    });
    writeRecord(new ExperimentRecord(1, record.id(), record.spec(), summary.finalState(), record.plannedOutcome(),
        summary.reason(), record.createdAt(), finishedAt, record.faultAt(), record.recoveryStartedAt(),
        record.recoveryFinishedAt(), record.measurementEndedAt(), record.timeline()));
    return summary;
  }

  private List<V2MetricSample> readMetricsV2(String id, boolean tolerateTornTail) {
    return readMetricsV2(id, tolerateTornTail, Integer.MAX_VALUE);
  }

  private List<V2MetricSample> readMetricsV2(String id, boolean tolerateTornTail, int limit) {
    return io(() -> {
      var points = new java.util.ArrayDeque<V2MetricSample>();
      long previous = -1;
      try (var reader = Files.newBufferedReader(directory(id).resolve("metrics-v2.jsonl"), StandardCharsets.UTF_8)) {
        for (String line; (line = reader.readLine()) != null;) {
          try {
            var tree = json.readTree(line);
            if (!tree.path("schemaVersion").isIntegralNumber() || tree.path("schemaVersion").asInt() != 2
                || !tree.path("runnerElapsedNanos").isIntegralNumber() || !tree.path("runnerElapsedNanos").canConvertToLong()) {
              throw new IllegalArgumentException("invalid persisted V2 metric identity");
            }
            // ControlStatusV2 is an additive wire document, not a strict persisted creator schema.
            var statusTree = tree.path("controlStatus");
            ControlStatusV2 status = statusTree.isNull() || statusTree.isMissingNode() ? null
                : json.readerFor(ControlStatusV2.class).without(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES).readValue(statusTree);
            var point = new V2MetricSample(tree.path("schemaVersion").asInt(),
                tree.path("runnerElapsedNanos").asLong(), json.treeToValue(tree.path("row"), ExperimentMetricRow.class), status,
                tree.hasNonNull("observation") ? json.treeToValue(tree.path("observation"), ObservationSnapshotV2.class) : null,
                tree.hasNonNull("sourceAgeNanos") ? tree.path("sourceAgeNanos").longValue() : null);
            if (point.runnerElapsedNanos() <= previous) throw new IllegalArgumentException("V2 metric elapsed times must increase");
            points.add(point);
            if (points.size() > limit) points.removeFirst();
            previous = point.runnerElapsedNanos();
          } catch (RuntimeException | IOException invalid) {
            if (tolerateTornTail) break;
            throw invalid;
          }
        }
      }
      return List.copyOf(points);
    });
  }

  @Override public List<V2MetricSample> metricsV2(String id) {
    return locked(id, () -> {
      if (readRecord(id).spec().schemaVersion() != 2) throw new IllegalArgumentException("V2 results require schemaVersion 2");
      return readMetricsV2(id, false, 512);
    });
  }

  @Override public MeasurementSummaryV2 measurementSummary(String id) {
    return locked(id, () -> {
      ExperimentRecord record = readRecord(id);
      if (record.spec().schemaVersion() != 2) throw new IllegalArgumentException("V2 results require schemaVersion 2");
      if (!record.terminal()) return null;
      return io(() -> json.readerFor(MeasurementSummaryV2.class)
          .without(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
          .readValue(directory(id).resolve("measurement-summary.json").toFile()));
    });
  }

  private RequestOutcomeSummaryV2 requestOutcomes(String id) {
    try {
      ru.nsu.replicarecovery.model.SourceMarkerV2 start = null, end = null;
      boolean uncertain = false;
      try (var reader = Files.newBufferedReader(directory(id).resolve("measurement-markers.jsonl"))) {
        int count = 0;
        for (String line; (line = reader.readLine()) != null;) {
          if (++count > 3) throw new IllegalArgumentException("unexpected measurement marker history");
          var tree = json.readTree(line);
          var marker = json.treeToValue(tree.path("sourceMarker"), ru.nsu.replicarecovery.model.SourceMarkerV2.class);
          if (marker.kind() == ru.nsu.replicarecovery.model.SourceMarkerV2.Kind.H_START) start = marker;
          if (marker.kind() == ru.nsu.replicarecovery.model.SourceMarkerV2.Kind.H_END) end = marker;
          uncertain |= tree.path("rttNanos").longValue() > 0;
        }
      }
      if (start == null || end == null) return RequestOutcomeSummaryV2.unavailable("REQUEST_BOUNDARIES_MISSING");
      if (!start.loadSessionId().matches("[a-zA-Z0-9][a-zA-Z0-9_-]{0,127}")) {
        return RequestOutcomeSummaryV2.unavailable("INVALID_SOURCE_ARCHIVE_ID");
      }
      Path source = loadRoot.resolve(start.loadSessionId());
      if (!Files.isDirectory(source, LinkOption.NOFOLLOW_LINKS)) {
        return RequestOutcomeSummaryV2.unavailable("REQUEST_ARCHIVE_MISSING");
      }
      if (!source.toRealPath().getParent().equals(loadRoot.toRealPath())) {
        return RequestOutcomeSummaryV2.unavailable("REQUEST_ARCHIVE_OUTSIDE_CONFIGURED_ROOT");
      }
      for (String file : List.of("source.json", "requests.csv", "completion.json")) {
        if (!Files.isRegularFile(source.resolve(file), LinkOption.NOFOLLOW_LINKS)) {
          return RequestOutcomeSummaryV2.unavailable("REQUEST_ARCHIVE_INCOMPLETE");
        }
      }
      var metadata = json.readTree(source.resolve("source.json").toFile());
      var complete = json.readTree(source.resolve("completion.json").toFile());
      String expectedHash = NormalizedControlConfig.controlHash(readRecord(id).spec());
      for (var document : List.of(metadata, complete)) {
        if (!start.loadSessionId().equals(document.path("loadSessionId").asText())
            || !start.sourceInstanceId().equals(document.path("sourceInstanceId").asText())
            || !expectedHash.equals(document.path("controlHash").asText())) {
          return RequestOutcomeSummaryV2.unavailable("REQUEST_ARCHIVE_IDENTITY_MISMATCH");
        }
      }
      var result = new RequestOutcomeCalculator().calculate(source.resolve("requests.csv"), start, end,
          complete.path("drainComplete").asBoolean(false), uncertain);
      for (var pair : Map.of("requests.csv", "requests.csv", "source.json", "load-source.json",
          "completion.json", "source-completion.json", "producer.json", "producer.json",
          "markers.jsonl", "source-markers.jsonl").entrySet()) {
        Path original = source.resolve(pair.getKey());
        if (!Files.isRegularFile(original, LinkOption.NOFOLLOW_LINKS)) continue;
        Path destination = directory(id).resolve(pair.getValue());
        Path temporary = destination.resolveSibling(destination.getFileName() + ".copying");
        try {
          Files.copy(original, temporary, StandardCopyOption.REPLACE_EXISTING);
          Files.move(temporary, destination, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally { Files.deleteIfExists(temporary); }
      }
      return result;
    } catch (IOException | RuntimeException invalid) {
      return RequestOutcomeSummaryV2.unavailable("REQUEST_ARCHIVE_INVALID:" + invalid.getClass().getSimpleName());
    }
  }

  @Override
  public List<ExperimentMetricRow> metrics(String id) {
    return locked(id, () -> { readRecord(id); return List.copyOf(readMetrics(id)); });
  }

  @Override
  public List<Map<String, Object>> events(String id) {
    return readJournal(id, "events.log");
  }

  @Override
  public List<Map<String, Object>> decisions(String id) {
    return readJournal(id, "decisions.jsonl");
  }

  @Override
  public ExperimentSummary summary(String id) {
    return locked(id, () -> {
      ExperimentRecord record = readRecord(id);
      if (!record.terminal()) throw new IllegalStateException("summary is not final yet");
      return io(() -> json.readValue(directory(id).resolve("summary.json").toFile(), ExperimentSummary.class));
    });
  }

  private List<Map<String, Object>> readJournal(String id, String filename) {
    return locked(id, () -> {
      readRecord(id);
      return io(() -> {
        List<Map<String, Object>> entries = new ArrayList<>();
        for (String line : Files.readAllLines(directory(id).resolve(filename), StandardCharsets.UTF_8)) {
          entries.add(json.readValue(line, new com.fasterxml.jackson.core.type.TypeReference<Map<String, Object>>() { }));
        }
        return List.copyOf(entries);
      });
    });
  }

  private ExperimentRecord saveState(ExperimentRecord record, ExperimentState next,
      ExperimentOutcome outcome, String reason) {
    Instant timestamp = now(record);
    Instant measurementEnd = record.measurementEndedAt();
    if (record.spec().schemaVersion() == 1 && measurementEnd == null
        && (next == ExperimentState.STOPPING || next == ExperimentState.CLEANING_UP)) {
      measurementEnd = timestamp;
      if (reason.equals("RUNNER_RESTART")) {
        // The crash time is unknown: never extrapolate the final sample through downtime.
        try {
          measurementEnd = readMetrics(record.id(), true).stream().map(ExperimentMetricRow::timestamp)
              .filter(value -> !value.isBefore(record.createdAt()) && !value.isAfter(timestamp))
              .max(Comparator.naturalOrder()).orElse(record.createdAt());
        } catch (RuntimeException exception) {
          measurementEnd = record.createdAt();
        }
      }
    }
    ExperimentRecord updated = new ExperimentRecord(1, record.id(), record.spec(), next, outcome,
        reason, record.createdAt(), timestamp, record.faultAt(), record.recoveryStartedAt(),
        record.recoveryFinishedAt(), measurementEnd, record.timeline());
    writeRecord(updated);
    event(record.id(), "runner", "INFO", "STATE_" + next);
    return updated;
  }

  private ExperimentRecord writable(String id) {
    ExperimentRecord record = readRecord(id);
    if (record.terminal()) {
      throw new IllegalStateException("experiment is already terminal: " + id);
    }
    return record;
  }

  private ExperimentRecord readRecord(String id) {
    return io(() -> {
      var tree = json.readTree(directory(id).resolve("experiment.json").toFile());
      if (tree instanceof ObjectNode object && !object.has("timeline")) object.putNull("timeline");
      if (tree.path("spec").path("load") instanceof ObjectNode load && !load.has("clientId")) {
        load.putNull("clientId");
      }
      if (tree.path("spec").path("load") instanceof ObjectNode load) {
        if (!load.has("topic")) load.putNull("topic");
        if (!load.has("targetPartitions")) load.putNull("targetPartitions");
      }
      if (tree.path("spec").path("recovery") instanceof ObjectNode recovery && !recovery.has("execution")) {
        recovery.putNull("execution");
      }
      if (tree.path("spec") instanceof ObjectNode spec && spec.path("schemaVersion").asInt() == 1) {
        if (!spec.has("measurement")) spec.putNull("measurement");
        if (spec.path("recovery") instanceof ObjectNode recovery && !recovery.has("control")) {
          recovery.putNull("control");
        }
      }
      ExperimentRecord record = json.treeToValue(tree, ExperimentRecord.class);
      if (record.schemaVersion() != 1 || !id.equals(record.id()) || record.state() == null
          || record.plannedOutcome() == null || record.createdAt() == null || record.updatedAt() == null
          || record.spec().schemaVersion() == 1 && record.updatedAt().isBefore(record.createdAt())) {
        throw new IllegalArgumentException("invalid persisted experiment: " + id);
      }
      new ExperimentSpecValidator().validate(record.spec());
      if (record.spec().schemaVersion() == 2 && record.timeline() != null) validateTimeline(record, record.timeline());
      if (record.terminal()) {
        ExperimentSummary summary = json.readValue(directory(id).resolve("summary.json").toFile(), ExperimentSummary.class);
        if (summary.schemaVersion() != 1 || !id.equals(summary.experimentId())
            || summary.finalState() != record.state() || summary.cleanup() == null || !summary.cleanup().attempted()) {
          throw new IllegalArgumentException("inconsistent final result: " + id);
        }
        if (record.spec().schemaVersion() == 2
            && !Files.isRegularFile(directory(id).resolve("measurement-summary.json"), LinkOption.NOFOLLOW_LINKS)) {
          throw new IllegalArgumentException("missing V2 measurement summary: " + id);
        }
      }
      return record;
    });
  }

  private List<ExperimentMetricRow> readMetrics(String id) {
    return readMetrics(id, false);
  }

  private List<ExperimentMetricRow> readMetrics(String id, boolean tolerateTornTail) {
    return io(() -> {
      List<String> lines = Files.readAllLines(directory(id).resolve("metrics.csv"), StandardCharsets.UTF_8);
      if (lines.isEmpty() || !(lines.get(0).equals(HEADER.stripTrailing())
          || lines.get(0).equals(LEGACY_HEADER.stripTrailing()))) {
        throw new IllegalArgumentException("invalid metrics CSV header");
      }
      int columns = lines.get(0).equals(HEADER.stripTrailing()) ? 14 : 13;
      List<ExperimentMetricRow> rows = new ArrayList<>();
      for (String line : lines.subList(1, lines.size())) {
        try {
          rows.add(parseMetric(line, columns));
        } catch (RuntimeException exception) {
          if (tolerateTornTail) {
            break;
          }
          throw exception;
        }
      }
      return rows;
    });
  }

  private ExperimentMetricRow parseMetric(String line, int columns) {
    // The first 13 fields are validated numbers/booleans/ISO timestamps and cannot contain commas.
    // Only the final monitoring field is quoted CSV containing compact JSON.
    String[] values = line.split(",", columns);
    if (values.length != columns || !(values[9].isEmpty() || values[9].equals("true") || values[9].equals("false"))) {
      throw new IllegalArgumentException("invalid metrics CSV row");
    }
    return new ExperimentMetricRow(Instant.parse(values[0]), nullable(values[1]),
        Double.parseDouble(values[2]), Double.parseDouble(values[3]), Double.parseDouble(values[4]),
        Long.parseLong(values[5]), values[6].isEmpty() ? null : Long.valueOf(values[6]),
        values[7].isEmpty() ? null : Long.valueOf(values[7]),
        values[8].isEmpty() ? null : Integer.valueOf(values[8]),
        values[9].isEmpty() ? null : Boolean.valueOf(values[9]), nullable(values[10]),
        nullable(values[11]), nullable(values[12]), columns == 14 ? parseMonitoring(values[13]) : null);
  }

  private MonitoringSnapshot parseMonitoring(String field) {
    if (field.isEmpty()) return null;
    if (field.length() < 2 || field.charAt(0) != '"' || field.charAt(field.length() - 1) != '"') {
      throw new IllegalArgumentException("monitoring JSON must be a quoted CSV field");
    }
    StringBuilder decoded = new StringBuilder();
    for (int index = 1; index < field.length() - 1; index++) {
      char value = field.charAt(index);
      if (value == '"') {
        if (index + 1 >= field.length() - 1 || field.charAt(++index) != '"') {
          throw new IllegalArgumentException("invalid quote in monitoring CSV field");
        }
      }
      decoded.append(value);
    }
    return io(() -> json.readValue(decoded.toString(), MonitoringSnapshot.class));
  }

  private void event(String id, String source, String severity, String message) {
    append(id, "events.log", encode(Map.of("timestamp", clock.instant(), "source", source,
        "severity", severity, "message", message)));
  }

  private void append(String id, String file, String line) {
    io(() -> {
      Files.writeString(directory(id).resolve(file), line + "\n", StandardCharsets.UTF_8,
          StandardOpenOption.APPEND);
      return null;
    });
  }

  private void writeRecord(ExperimentRecord record) {
    io(() -> { writeAtomic(directory(record.id()).resolve("experiment.json"), record); return null; });
  }

  private void writeAtomic(Path target, Object value) throws IOException {
    Path temporary = target.resolveSibling(target.getFileName() + ".tmp");
    try {
      Files.writeString(temporary, json.writeValueAsString(value), StandardCharsets.UTF_8);
      Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    } finally {
      Files.deleteIfExists(temporary);
    }
  }

  private String encode(Object value) {
    return io(() -> json.writeValueAsString(value));
  }

  private Path directory(String id) {
    if (id == null || !id.matches("[a-zA-Z0-9][a-zA-Z0-9_-]{0,127}")) {
      throw new IllegalArgumentException("invalid experiment id");
    }
    Path path = root.resolve(id);
    if (Files.isSymbolicLink(path)) {
      throw new IllegalArgumentException("experiment directory must not be a symbolic link");
    }
    return path;
  }

  private <T> T locked(String id, Supplier<T> action) {
    directory(id);
    synchronized (locks.computeIfAbsent(id, ignored -> new Object())) {
      return action.get();
    }
  }

  private Instant now(ExperimentRecord record) {
    Instant timestamp = clock.instant();
    if (record.spec().schemaVersion() == 1 && timestamp.isBefore(record.updatedAt())) {
      throw new IllegalArgumentException("clock moved before the last recorded state");
    }
    return timestamp;
  }

  private void checkTiming(ExperimentRecord record, Instant timestamp) {
    if (record.spec().schemaVersion() == 1 && timestamp != null
        && (timestamp.isBefore(record.createdAt()) || timestamp.isAfter(clock.instant()))) {
      throw new IllegalArgumentException("timing must be within the experiment lifetime");
    }
  }

  private static Double nullable(String value) {
    return value.isEmpty() ? null : Double.valueOf(value);
  }

  private static <T> T io(IoSupplier<T> action) {
    try {
      return action.get();
    } catch (IOException exception) {
      throw new UncheckedIOException(exception);
    }
  }

  private interface IoSupplier<T> { T get() throws IOException; }
}
