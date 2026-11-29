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
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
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

@Service
public final class LoadMetricsService implements AutoCloseable {
  private static final int DEFAULT_MAX_OBSERVATIONS = 65536;
  private static final ObjectMapper JSON = new ObjectMapper().findAndRegisterModules()
      .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
      .disable(SerializationFeature.WRITE_DURATIONS_AS_TIMESTAMPS);
  private final Supplier<MessagePublisher> publishers;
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
  private final ScheduledExecutorService sampler = Executors.newSingleThreadScheduledExecutor(action -> {
    Thread thread = new Thread(action, "load-metrics-sampler");
    thread.setDaemon(true);
    return thread;
  });
  private volatile Session active;
  private boolean closed;

  public LoadMetricsService(String servers, String topic, String output) {
    this(servers, topic, output, DEFAULT_MAX_OBSERVATIONS);
  }

  @Autowired
  public LoadMetricsService(@Value("${load.bootstrap-servers}") String servers,
      @Value("${load.topic}") String topic, @Value("${load.output-directory}") String output,
      @Value("${load.v2.max-observations:65536}") int maxObservations) {
    this(() -> new KafkaMessagePublisher(servers, topic), Path.of(output), Clock.systemUTC(),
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
    if (closed || (active != null && !active.completed.isDone())) {
      throw new RunConflictException("a previous run is active or cleanup has not finished");
    }
    Session session = new Session(command, settings, measurement, clock.instant(), outputDirectory);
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
      if (session.v2) {
        session.engine = new OpenLoopLoadEngine(publishers, observer, clock, System::nanoTime,
            session.id, sourceInstanceId, session.measurement.cohortDrainTimeout());
        session.accumulator = new ObservationAccumulator(session.id, sourceInstanceId, settings,
            session.engine.pendingRequests(), session.engine::counters, maxObservations);
        prepareV2Output(session);
      } else {
        session.engine = new OpenLoopLoadEngine(publishers, observer, clock);
      }
      synchronized (session.lifecycle) {
        if (session.failure.get() != null) {
          throw new IllegalStateException("request log initialization failed", session.failure.get());
        }
        session.engine.start(command);
        session.startedAt = clock.instant();
        session.state = "RUNNING";
      }
      session.engine.completion().whenCompleteAsync((ignored, error) -> finish(session, error), finalizer);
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
      } catch (IOException failure) {
        session.failure.compareAndSet(null, failure);
      }
      session.outputClosed = true;
    }
    synchronized (session.lifecycle) {
      session.state = session.failure.get() != null ? "FAILED"
          : session.stopRequested ? "STOPPED" : "COMPLETED";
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
      Files.writeString(directory.resolve("source.json"), JSON.writeValueAsString(Map.of(
          "schemaVersion", 2, "loadSessionId", session.id, "sourceInstanceId", sourceInstanceId,
          "maxObservations", maxObservations, "controlHash", session.accumulator.controlHash(),
          "controlSettings", session.settings, "measurement", session.measurement,
          "load", session.command.load(), "seed", session.command.seed())),
          StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW);
    } catch (IOException failure) {
      throw new UncheckedIOException("cannot initialize V2 source archive", failure);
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

  private static final class Session {
    final String id = UUID.randomUUID().toString();
    final LoadCommand command;
    volatile Instant startedAt;
    final ControlSettingsSnapshot settings;
    final MeasurementSpec measurement;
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
    boolean outputClosed;
    RawRequestLog raw;

    Session(LoadCommand command, ControlSettingsSnapshot settings, MeasurementSpec measurement,
        Instant startedAt, Path output) {
      this.command = command;
      this.startedAt = startedAt;
      this.settings = settings;
      v2 = settings.recovery().control() != null;
      this.measurement = v2 ? measurement == null ? MeasurementSpec.pilotDefaults() : measurement : null;
      if (this.measurement != null) this.measurement.validate();
      messageSizeBytes = command.load().messageSizeBytes();
      schedule = RateSchedule.of(command.load().schedule());
      window = v2 ? null : new SlidingLatencyWindow(settings.recovery().metricsWindow());
      rawPath = output.resolve(id).resolve("requests.csv");
    }
  }
}
