package ru.nsu.replicarecovery.load.metrics;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import jakarta.annotation.PreDestroy;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.EnumMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import ru.nsu.replicarecovery.load.core.LoadCommand;
import ru.nsu.replicarecovery.load.core.MessagePublisher;
import ru.nsu.replicarecovery.load.core.OpenLoopLoadEngine;
import ru.nsu.replicarecovery.load.core.RateSchedule;
import ru.nsu.replicarecovery.load.kafka.KafkaMessagePublisher;
import ru.nsu.replicarecovery.load.storage.RawRequestLog;
import ru.nsu.replicarecovery.model.ControlSettingsSnapshot;
import ru.nsu.replicarecovery.model.LoadMetricsSnapshot;
import ru.nsu.replicarecovery.model.MeasurementSpec;
import ru.nsu.replicarecovery.model.ObservationBarrier;
import ru.nsu.replicarecovery.model.ObservationSnapshotV2;
import ru.nsu.replicarecovery.model.SourceMarkerV2;

@Service
public final class LoadMetricsService implements AutoCloseable {
  private static final int DEFAULT_MAX_OBSERVATIONS = 65536;
  private static final ObjectMapper JSON = new ObjectMapper().findAndRegisterModules()
      .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
      .disable(SerializationFeature.WRITE_DURATIONS_AS_TIMESTAMPS);
  private final BiFunction<LoadCommand, Boolean, MessagePublisher> publishers;
  private final Path outputDirectory;
  private final Clock clock;
  private final LogFactory logs;
  private final Duration stopTimeout;
  private final int maxObservations;
  private final String sourceInstanceId = UUID.randomUUID().toString();
  private final ExecutorService finalizer = Executors.newSingleThreadExecutor(action -> {
    Thread thread = new Thread(action, "load-run-finalizer");
    thread.setDaemon(true);
    return thread;
  });
  private final ScheduledExecutorService sampler = newSampler();
  private volatile Session active;
  private boolean closed;

  public LoadMetricsService(String servers, String topic, String output) {
    this(servers, topic, output, DEFAULT_MAX_OBSERVATIONS);
  }

  @Autowired
  public LoadMetricsService(@Value("${load.bootstrap-servers}") String servers,
      @Value("${load.topic}") String topic, @Value("${load.output-directory}") String output,
      @Value("${load.v2.max-observations:65536}") int maxObservations) {
    this((command, v2) -> new KafkaMessagePublisher(servers,
        command.load().topic() == null ? topic : command.load().topic(), command.load().effectiveClientId(v2),
        command.load().targetPartitions()),
        Path.of(output), Clock.systemUTC(),
        RawRequestLog::new, Duration.ofSeconds(10), maxObservations);
  }

  public LoadMetricsService(Supplier<MessagePublisher> publishers, Path output, Clock clock) {
    this(publishers, output, clock, RawRequestLog::new, Duration.ofSeconds(10), DEFAULT_MAX_OBSERVATIONS);
  }

  LoadMetricsService(Supplier<MessagePublisher> publishers, Path output, Clock clock,
      BiFunction<Path, Consumer<RuntimeException>, RawRequestLog> logs) {
    this(publishers, output, clock, logs, Duration.ofSeconds(10));
  }

  LoadMetricsService(Supplier<MessagePublisher> publishers, Path output, Clock clock,
      BiFunction<Path, Consumer<RuntimeException>, RawRequestLog> logs, Duration stopTimeout) {
    this(publishers, output, clock, (path, error, version) -> logs.apply(path, error),
        stopTimeout, DEFAULT_MAX_OBSERVATIONS);
  }

  private LoadMetricsService(Supplier<MessagePublisher> publishers, Path output, Clock clock,
      LogFactory logs, Duration stopTimeout, int maxObservations) {
    this((command, v2) -> publishers.get(), output, clock, logs, stopTimeout, maxObservations);
  }

  private LoadMetricsService(BiFunction<LoadCommand, Boolean, MessagePublisher> publishers,
      Path output, Clock clock, LogFactory logs, Duration stopTimeout, int maxObservations) {
    if (maxObservations <= 0) throw new IllegalArgumentException("load.v2.max-observations must be positive");
    this.publishers = publishers;
    this.outputDirectory = output.toAbsolutePath().normalize();
    this.clock = clock;
    this.logs = logs;
    this.stopTimeout = stopTimeout;
    this.maxObservations = maxObservations;
    sampler.scheduleAtFixedRate(() -> {
      Session session = active;
      if (session != null && !session.completed.isDone()) {
        try {
          sample(session);
        } catch (RuntimeException exception) {
          fail(session, exception);
        }
      }
    }, 1, 1, TimeUnit.SECONDS);
  }

  public synchronized LoadStatus start(LoadCommand command, ControlSettingsSnapshot settings) {
    return start(command, settings, null);
  }

  public synchronized LoadStatus start(LoadCommand command, ControlSettingsSnapshot settings,
      MeasurementSpec measurement) {
    return start(command, settings, measurement, null);
  }

  public synchronized LoadStatus start(LoadCommand command, ControlSettingsSnapshot settings,
      MeasurementSpec measurement, Duration maxRunDuration) {
    if (closed || (active != null && !active.completed.isDone())) {
      throw new RunConflictException("a previous run is active or cleanup has not finished");
    }
    Session session = new Session(command, settings, measurement, maxRunDuration, clock.instant(), outputDirectory);
    active = session;
    try {
      session.raw = logs.open(session.rawPath, error -> fail(session, error), session.v2 ? 2 : 1);
      Consumer<RequestObservation> observer = observation -> {
        session.raw.record(observation);
        if (session.v2) session.accumulator.record(observation);
        else session.window.record(observation);
        if (!session.v2 || observation.outcome() != RequestObservation.Outcome.UNKNOWN) {
          session.count.incrementAndGet();
          if (!observation.success()) session.errors.incrementAndGet();
        }
      };
      Supplier<MessagePublisher> sessionPublisher = () -> {
        session.publisher = publishers.apply(command, session.v2);
        return session.publisher;
      };
      if (session.v2) {
        session.engine = new OpenLoopLoadEngine(sessionPublisher, observer, clock, System::nanoTime,
            session.id, sourceInstanceId, session.measurement.cohortDrainTimeout());
        session.accumulator = new ObservationAccumulator(session.id, sourceInstanceId, settings,
            session.engine.pendingRequests(), session.engine::counters, maxObservations);
        prepareV2Output(session);
      } else {
        session.engine = new OpenLoopLoadEngine(sessionPublisher, observer, clock);
      }
      synchronized (session.lifecycle) {
        if (session.failure.get() != null) {
          throw new IllegalStateException("request log initialization failed", session.failure.get());
        }
        session.engine.start(command, session.v2);
        if (session.v2) writeProducerPassport(session);
        session.startedAt = clock.instant();
        session.state = "RUNNING";
      }
      session.engine.completion().whenCompleteAsync((ignored, error) -> finish(session, error), finalizer);
      if (session.v2) {
        long remaining = Math.max(0, session.maxRunDuration.toNanos() - session.engine.elapsedNanos());
        session.emergencyDeadline = sampler.schedule(() -> {
          if (!session.completed.isDone() && !session.engine.hasCompleted()) {
            fail(session, new IllegalStateException("SOURCE_EMERGENCY_TTL_EXCEEDED"));
          }
        }, remaining, TimeUnit.NANOSECONDS);
      }
      sample(session);
      return status(session);
    } catch (RuntimeException exception) {
      fail(session, exception);
      if (session.engine == null || !session.engine.isRunning()) {
        CompletableFuture.runAsync(() -> finish(session, exception), finalizer);
      } else {
        session.engine.completion().whenCompleteAsync((ignored, error) -> finish(session, error), finalizer);
      }
      throw exception;
    }
  }

  public LoadStatus stop() {
    long stopStarted = System.nanoTime();
    Session session;
    synchronized (this) {
      session = active;
    }
    if (session == null) {
      return status();
    }
    boolean finished;
    synchronized (session.lifecycle) {
      finished = session.completed.isDone();
      if (!finished) {
        session.stopRequested = true;
        if (session.failure.get() == null) {
          session.state = "STOPPING";
        }
      }
    }
    if (finished) {
      return status(session);
    }
    if (session.engine == null) {
      // A failed log constructor is being finalized asynchronously.
      return status(session);
    }
    if (session.v2) {
      requestV2Stop(session);
      return status(session);
    }
    try {
      session.engine.stop();
    } catch (RuntimeException exception) {
      fail(session, exception);
    }
    // The completion handler closes the log after all observations and the producer.
    if (session.engine.completion().isDone()) {
      CompletableFuture.runAsync(() -> finish(session, null), finalizer);
    }
    try {
      long remaining = Math.max(0, stopTimeout.toNanos() - (System.nanoTime() - stopStarted));
      session.completed.get(remaining, TimeUnit.NANOSECONDS);
    } catch (TimeoutException exception) {
      // Keep cleanup in progress and reject a new start until it really finishes.
    } catch (InterruptedException exception) {
      Thread.currentThread().interrupt();
      fail(session, exception);
    } catch (ExecutionException exception) {
      fail(session, exception.getCause());
    }
    return status(session);
  }

  public LoadStatus status() {
    Session session = active;
    return session == null ? new LoadStatus("IDLE", null, null, null, 0, 0, 0, null, null, true)
        : status(session);
  }

  public LoadMetricsSnapshot current() {
    Session session = active;
    return session == null
        ? new SlidingLatencyWindow(Duration.ofSeconds(60)).snapshot(clock.instant(), 0, 0)
        : snapshot(session);
  }

  public ObservationSnapshotV2 currentV2() {
    Session session = requireV2Session();
    ObservationSnapshotV2 snapshot = session.currentV2;
    if (snapshot == null) throw new RunConflictException("the V2 source has not published a snapshot yet");
    return snapshot;
  }

  public ObservationBarrier captureBarrier(String sessionId, String sourceId, long generation) {
    Session session = requireV2Session();
    synchronized (session.lifecycle) {
      if (!session.id.equals(sessionId) || !sourceInstanceId.equals(sourceId)
          || !"RUNNING".equals(session.state) || session.stopRequested || active != session
          || session.engine == null || session.engine.hasCompleted()) {
        throw new RunConflictException("barrier requires the active running source session");
      }
      ObservationBarrier barrier = session.accumulator.captureBarrier(generation, session.engine::elapsedNanos, clock);
      try {
        sample(session);
      } catch (RuntimeException failure) {
        fail(session, failure);
        throw failure;
      }
      return barrier;
    }
  }

  public SourceMarkerV2 activatePhases(String sessionId, String activationId) {
    return captureMarker(sessionId, activationId, SourceMarkerV2.Kind.PHASE_ACTIVATION);
  }

  public SourceMarkerV2 captureMarker(String sessionId, String markerId, SourceMarkerV2.Kind kind) {
    Session session = requireV2Session();
    synchronized (session.lifecycle) {
      if (!session.id.equals(sessionId) || active != session || markerId == null || markerId.isBlank() || markerId.length() > 128) {
        throw new RunConflictException("measurement marker requires the matching active source session and marker identity");
      }
      SourceMarkerV2 previous = session.markers.get(kind);
      if (previous != null) {
        if (!previous.markerId().equals(markerId)) throw new RunConflictException("marker kind already captured by another identity");
        return previous;
      }
      if (kind == null || session.markers.values().stream().anyMatch(marker -> marker.markerId().equals(markerId))
          || !"RUNNING".equals(session.state) || session.stopRequested || session.engine == null || session.engine.hasCompleted()) {
        throw new RunConflictException("new markers require a running session and distinct identity");
      }
      if (kind == SourceMarkerV2.Kind.H_END && !session.markers.containsKey(SourceMarkerV2.Kind.H_START)) {
        throw new RunConflictException("measurement end requires a captured measurement start");
      }
      try {
        OpenLoopLoadEngine.Boundary boundary = kind == SourceMarkerV2.Kind.PHASE_ACTIVATION
            ? session.engine.activatePhases(markerId) : session.engine.captureBoundary(kind == SourceMarkerV2.Kind.H_END);
        var marker = new SourceMarkerV2(2, session.id, sourceInstanceId, markerId, kind,
            boundary.elapsedNanos(), clock.instant(), boundary.plannedBefore(), boundary.actuallySubmitted());
        synchronized (session.observationOutput) {
          session.markerLog.write(JSON.writeValueAsString(marker));
          session.markerLog.newLine();
          session.markerLog.flush();
        }
        session.markers.put(kind, marker);
        if (kind == SourceMarkerV2.Kind.H_END) {
          session.state = "DRAINING";
          session.engine.drainMeasurement();
        }
        return marker;
      } catch (IOException exception) {
        fail(session, exception);
        throw new UncheckedIOException(exception);
      } catch (RuntimeException exception) {
        fail(session, exception);
        throw exception;
      }
    }
  }

  private Session requireV2Session() {
    Session session = active;
    if (session == null || !session.v2 || session.accumulator == null) {
      throw new RunConflictException("no session publishing metrics schemaVersion 2");
    }
    return session;
  }

  public List<LoadMetricsSnapshot> history() {
    Session session = active;
    if (session == null) {
      return List.of();
    }
    synchronized (session.history) {
      return session.history.stream().sorted(Comparator.comparing(LoadMetricsSnapshot::generatedAt)).toList();
    }
  }

  public CompletableFuture<LoadStatus> completion() {
    Session session = active;
    return session == null ? CompletableFuture.completedFuture(status()) : session.completed.copy();
  }

  @PreDestroy
  @Override
  public void close() {
    synchronized (this) {
      if (closed) {
        return;
      }
      closed = true;
    }
    stop();
    sampler.shutdownNow();
    Session session = active;
    if (session == null) {
      finalizer.shutdown();
    } else {
      session.completed.whenComplete((ignored, error) -> finalizer.shutdown());
    }
  }

  private LoadStatus status(Session session) {
    return status(session, session.completed.isDone());
  }

  private LoadStatus status(Session session, boolean cleanupComplete) {
    Throwable failure = session.failure.get();
    return new LoadStatus(session.state, session.id, session.startedAt, session.finishedAt,
        session.count.get(), session.errors.get(),
        session.engine == null ? 0 : session.engine.outstandingRequests(), session.rawPath.toString(),
        failure == null ? null : failure.getClass().getSimpleName() + ": " + failure.getMessage(),
        cleanupComplete);
  }

  private LoadMetricsSnapshot snapshot(Session session) {
    if (session.v2) return legacyProjection(session, session.currentV2);
    Instant end = session.finishedAt == null ? clock.instant() : session.finishedAt;
    Duration elapsed = Duration.between(session.startedAt, end);
    long target = session.state.equals("RUNNING")
        ? session.schedule.targetRps(elapsed.isNegative() ? Duration.ZERO : elapsed) : 0;
    long outstanding = session.engine == null ? 0 : session.engine.outstandingRequests();
    return session.window.snapshot(end, target, outstanding, session.settings);
  }

  private void sample(Session session) {
    if (session.v2) {
      synchronized (session.observationOutput) {
        if (session.outputClosed || session.accumulator == null || session.observationLog == null) return;
        Map<String, Double> producerDiagnostics;
        try {
          producerDiagnostics = session.publisher == null ? Map.of() : session.publisher.diagnostics();
        } catch (RuntimeException unavailable) {
          producerDiagnostics = Map.of();
        }
        session.accumulator.producerDiagnostics(producerDiagnostics);
        ObservationSnapshotV2 next = session.accumulator.snapshot(session.engine::elapsedNanos, clock);
        if (session.currentV2 != null && session.currentV2.snapshotSequence() == next.snapshotSequence()) return;
        try {
          session.observationLog.write(JSON.writeValueAsString(next));
          session.observationLog.newLine();
          session.observationLog.flush();
        } catch (IOException failure) {
          throw new UncheckedIOException("cannot persist source observations", failure);
        }
        session.currentV2 = next;
        synchronized (session.history) {
          session.history.add(legacyProjection(session, next));
          int retained = session.settings.recovery().control().observation().maxRetainedEpochs();
          while (session.history.size() > retained) session.history.remove(0);
        }
      }
      return;
    }
    LoadMetricsSnapshot snapshot = snapshot(session);
    synchronized (session.history) {
      session.history.add(snapshot);
    }
  }

  private void fail(Session session, Throwable error) {
    boolean firstFailure;
    synchronized (session.lifecycle) {
      if (session.completed.isDone()) {
        return;
      }
      firstFailure = session.failure.compareAndSet(null, error);
      session.state = "FAILED";
    }
    OpenLoopLoadEngine engine = session.engine;
    if (firstFailure && engine != null && !session.completed.isDone() && session.v2) {
      requestV2Stop(session);
    } else if (firstFailure && engine != null && !session.completed.isDone()) {
      CompletableFuture.runAsync(() -> {
        try {
          engine.stop();
        } catch (RuntimeException ignored) {
          // The first failure is retained; finalization is tied to engine completion.
        }
      }, finalizer);
    }
  }

  private void finish(Session session, Throwable error) {
    if (!session.finishing.compareAndSet(false, true)) {
      return;
    }
    if (session.emergencyDeadline != null) session.emergencyDeadline.cancel(false);
    if (error != null) {
      session.failure.compareAndSet(null, error);
    }
    try {
      if (session.raw != null) {
        session.raw.close();
      }
    } catch (RuntimeException exception) {
      session.failure.compareAndSet(null, exception);
    }
    try {
      if (session.engine != null) {
        session.engine.close();
      }
    } catch (RuntimeException exception) {
      session.failure.compareAndSet(null, exception);
    }
    synchronized (session.observationOutput) {
      session.finishedAt = clock.instant();
      try {
        sample(session);
      } catch (RuntimeException failure) {
        session.failure.compareAndSet(null, failure);
      }
      try {
        if (session.observationLog != null) session.observationLog.close();
        if (session.markerLog != null) session.markerLog.close();
      } catch (IOException failure) {
        session.failure.compareAndSet(null, failure);
      }
      session.outputClosed = true;
    }
    synchronized (session.lifecycle) {
      session.state = session.failure.get() != null ? "FAILED"
          : session.stopRequested ? "STOPPED" : "COMPLETED";
      if (session.v2) {
        try {
          var completion = new java.util.LinkedHashMap<String, Object>();
          completion.put("schemaVersion", 2);
          completion.put("loadSessionId", session.id);
          completion.put("sourceInstanceId", sourceInstanceId);
          completion.put("controlHash", session.accumulator.controlHash());
          completion.put("state", session.state);
          completion.put("drainComplete", session.failure.get() == null && session.engine.hasCompleted());
          completion.put("finishedAt", session.finishedAt);
          completion.put("counters", session.engine.counters());
          Files.writeString(session.rawPath.getParent().resolve("completion.json"), JSON.writeValueAsString(completion),
              StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW);
        } catch (IOException | RuntimeException failure) {
          session.failure.compareAndSet(null, failure);
          session.state = "FAILED";
        }
      }
      session.completed.complete(status(session, true));
    }
  }

  public record LoadStatus(String state, String runId, Instant startedAt, Instant finishedAt,
      long requestCount, long errorCount, long outstandingRequests, String rawLogPath,
      String error, boolean cleanupComplete) { }

  public static final class RunConflictException extends IllegalStateException {
    public RunConflictException(String message) {
      super(message);
    }
  }

  private void requestV2Stop(Session session) {
    if (!session.stopQueued.compareAndSet(false, true)) return;
    CompletableFuture.runAsync(() -> {
      try {
        session.engine.stop();
      } catch (RuntimeException failure) {
        fail(session, failure);
      }
    }, finalizer);
  }

  private void prepareV2Output(Session session) {
    Path directory = session.rawPath.getParent();
    try {
      Files.createDirectories(directory);
      session.observationLog = Files.newBufferedWriter(directory.resolve("observations.jsonl"),
          StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW);
      session.markerLog = Files.newBufferedWriter(directory.resolve("markers.jsonl"),
          StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW);
      var metadata = new java.util.LinkedHashMap<String, Object>(Map.of(
          "schemaVersion", 2, "loadSessionId", session.id, "sourceInstanceId", sourceInstanceId,
          "maxObservations", maxObservations, "controlHash", session.accumulator.controlHash(),
          "controlSettings", session.settings, "measurement", session.measurement,
          "load", session.command.load(), "seed", session.command.seed()));
      metadata.put("phaseTailPolicy", "HOLD_LAST_UNTIL_H_END");
      metadata.put("maxRunDuration", session.maxRunDuration);
      metadata.put("emergencyOutcome", "FAILED");
      Files.writeString(directory.resolve("source.json"), JSON.writeValueAsString(metadata),
          StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW);
    } catch (IOException failure) {
      throw new UncheckedIOException("cannot initialize V2 source archive", failure);
    }
  }

  private void writeProducerPassport(Session session) {
    var passport = new java.util.LinkedHashMap<String, Object>();
    passport.put("schemaVersion", 2);
    passport.put("loadSessionId", session.id);
    passport.put("sourceInstanceId", sourceInstanceId);
    passport.put("clientId", session.command.load().effectiveClientId(true));
    passport.put("messageSizeBytes", session.command.load().messageSizeBytes());
    passport.put("settings", session.publisher.settings());
    passport.put("settingsAvailable", !session.publisher.settings().isEmpty());
    passport.put("routing", session.publisher.routing());
    passport.put("brokerRoutingVerified", false);
    passport.put("quotaAudit", "SEPARATE_BROKER_AUDIT_REQUIRED");
    try {
      Files.writeString(session.rawPath.getParent().resolve("producer.json"), JSON.writeValueAsString(passport),
          StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW);
    } catch (IOException failure) {
      throw new UncheckedIOException("cannot persist producer passport", failure);
    }
  }

  private LoadMetricsSnapshot legacyProjection(Session session, ObservationSnapshotV2 value) {
    if (value == null) {
      throw new RunConflictException("the V2 source has not published a snapshot yet");
    }
    var slo = value.slo();
    return new LoadMetricsSnapshot(value.generatedAt().minus(session.settings.recovery().control().observation().sloWindow()),
        value.generatedAt(), value.generatedAt(), slo.completed(), slo.p50Ms(), slo.p95Ms(), slo.p99Ms(),
        slo.errors(), slo.completed() == 0 ? 0 : (double) slo.errors() / slo.completed(),
        value.rates().offeredRps(), value.rates().successfulRps(),
        slo.successful() * session.messageSizeBytes, value.pending().count(), session.settings);
  }

  @FunctionalInterface
  private interface LogFactory {
    RawRequestLog open(Path path, Consumer<RuntimeException> failure, int schemaVersion);
  }

  private static ScheduledExecutorService newSampler() {
    var executor = new ScheduledThreadPoolExecutor(1, action -> {
      Thread thread = new Thread(action, "load-metrics-sampler");
      thread.setDaemon(true);
      return thread;
    });
    executor.setRemoveOnCancelPolicy(true);
    return executor;
  }

  private static final class Session {
    private volatile MessagePublisher publisher;
    final String id = UUID.randomUUID().toString();
    final LoadCommand command;
    volatile Instant startedAt;
    final ControlSettingsSnapshot settings;
    final MeasurementSpec measurement;
    final Duration maxRunDuration;
    final boolean v2;
    final int messageSizeBytes;
    final RateSchedule schedule;
    final SlidingLatencyWindow window;
    final Path rawPath;
    final AtomicLong count = new AtomicLong();
    final AtomicLong errors = new AtomicLong();
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final AtomicBoolean finishing = new AtomicBoolean();
    final AtomicBoolean stopQueued = new AtomicBoolean();
    final Object lifecycle = new Object();
    final Object observationOutput = new Object();
    final CompletableFuture<LoadStatus> completed = new CompletableFuture<>();
    final List<LoadMetricsSnapshot> history = new ArrayList<>();
    volatile String state = "STARTING";
    volatile Instant finishedAt;
    volatile boolean stopRequested;
    volatile OpenLoopLoadEngine engine;
    volatile ObservationAccumulator accumulator;
    volatile ObservationSnapshotV2 currentV2;
    BufferedWriter observationLog;
    BufferedWriter markerLog;
    final Map<SourceMarkerV2.Kind, SourceMarkerV2> markers = new EnumMap<>(SourceMarkerV2.Kind.class);
    boolean outputClosed;
    RawRequestLog raw;
    volatile ScheduledFuture<?> emergencyDeadline;

    Session(LoadCommand command, ControlSettingsSnapshot settings, MeasurementSpec measurement, Duration maxRunDuration,
        Instant startedAt, Path output) {
      this.command = command;
      this.startedAt = startedAt;
      this.settings = settings;
      v2 = settings.recovery().control() != null;
      this.measurement = v2 ? measurement == null ? MeasurementSpec.pilotDefaults() : measurement : null;
      if (this.measurement != null) this.measurement.validate();
      if (!v2 && maxRunDuration != null) throw new IllegalArgumentException("maxRunDuration requires schemaVersion 2");
      this.maxRunDuration = v2 ? maxRunDuration == null
          ? this.measurement.horizon().plus(this.measurement.cohortDrainTimeout()).plusMinutes(5) : maxRunDuration : null;
      if (v2) {
        if (this.maxRunDuration.isNegative() || this.maxRunDuration.isZero()) throw new IllegalArgumentException("maxRunDuration must be positive");
        try { this.maxRunDuration.toNanos(); }
        catch (ArithmeticException failure) { throw new IllegalArgumentException("maxRunDuration exceeds monotonic range", failure); }
      }
      messageSizeBytes = command.load().messageSizeBytes();
      schedule = v2 ? null : RateSchedule.of(command.load().schedule());
      window = v2 ? null : new SlidingLatencyWindow(settings.recovery().metricsWindow());
      rawPath = output.resolve(id).resolve("requests.csv");
    }
  }
}
