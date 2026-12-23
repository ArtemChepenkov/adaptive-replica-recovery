package ru.nsu.replicarecovery.runner.lifecycle;

import jakarta.annotation.PreDestroy;
import java.io.FileNotFoundException;
import java.io.UncheckedIOException;
import java.nio.file.NoSuchFileException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;
import ru.nsu.replicarecovery.model.*;
import ru.nsu.replicarecovery.runner.client.*;
import ru.nsu.replicarecovery.runner.domain.ExperimentOutcome;
import ru.nsu.replicarecovery.runner.domain.ExperimentRecord;
import ru.nsu.replicarecovery.runner.lab.*;
import ru.nsu.replicarecovery.runner.results.*;
import ru.nsu.replicarecovery.runner.config.NormalizedControlConfig;
import static ru.nsu.replicarecovery.runner.lifecycle.ExperimentStateMachine.MeasurementStage;

/** One worker owns the external operations. Admission is locked only by its owning caller. */
public final class ExperimentCoordinator implements AutoCloseable {
  private final ExperimentResultStore store;
  private final LoadGeneratorClient load;
  private final CruiseControlClient cruise;
  private final PrometheusClient monitor;
  private final LabController lab;
  private final Clock clock;
  private final Duration pollInterval;
  private final Duration cleanupTimeout;
  private final LongSupplier nanos;
  private final Pause pause;
  private final boolean simulated;
  private final ReentrantLock admission = new ReentrantLock();
  private final ExecutorService worker = Executors.newSingleThreadExecutor(action -> daemon(action, "experiment-worker"));
  private final ScheduledExecutorService deadlines = Executors.newSingleThreadScheduledExecutor(action -> daemon(action, "experiment-deadline"));
  private final ConcurrentHashMap<String, CompletableFuture<ExperimentRecord>> completions = new ConcurrentHashMap<>();
  private volatile Run active;
  private volatile boolean blocked;
  private boolean closed;

  public ExperimentCoordinator(ExperimentResultStore store, LoadGeneratorClient load,
      CruiseControlClient cruise, PrometheusClient monitor, LabController lab, Clock clock,
      Duration pollInterval, Duration cleanupTimeout) {
    this(store, load, cruise, monitor, lab, clock, pollInterval, cleanupTimeout,
        System::nanoTime, duration -> TimeUnit.NANOSECONDS.sleep(duration.toNanos()), false);
  }

  public ExperimentCoordinator(ExperimentResultStore store, LoadGeneratorClient load,
      CruiseControlClient cruise, PrometheusClient monitor, LabController lab, Clock clock,
      Duration pollInterval, Duration cleanupTimeout, LongSupplier nanos, Pause pause, boolean simulated) {
    if (pollInterval.isZero() || pollInterval.isNegative() || cleanupTimeout.isZero() || cleanupTimeout.isNegative()) {
      throw new IllegalArgumentException("poll and cleanup intervals must be positive");
    }
    this.store = store; this.load = load; this.cruise = cruise; this.monitor = monitor;
    this.lab = lab; this.clock = clock; this.pollInterval = pollInterval;
    this.cleanupTimeout = cleanupTimeout; this.nanos = nanos; this.pause = pause; this.simulated = simulated;
  }

  public ExperimentRecord start(ExperimentSpec spec) {
    if (!admission.tryLock()) throw new BusyException("another experiment or reset is in progress");
    try {
      if (closed || blocked || (active != null && !active.done.isDone())) {
        throw new BusyException("experiment active, cleanup pending, or reset required");
      }
      new ExperimentSpecValidator().validate(spec);
      if (spec.schemaVersion() == 2) validateMeasurementBudget(spec);
      long timeout;
      try { timeout = spec.timeout().toNanos(); }
      catch (ArithmeticException exception) { throw new IllegalArgumentException("timeout exceeds nanosecond range", exception); }
      ExperimentRecord record = store.create(spec);
      Run run = new Run(record, nanos.getAsLong(), spec.schemaVersion() == 2
          ? new MeasurementTimeline(spec.measurement().horizon(), nanos, clock) : null);
      active = run;
      completions.put(record.id(), run.done);
      run.deadline = deadlines.schedule(() -> {
        synchronized (run.control) {
          if (!run.cleaning && !run.done.isDone()) {
            run.timedOut = true;
            Thread owner = run.owner;
            if (owner != null) owner.interrupt();
          }
        }
      }, timeout, TimeUnit.NANOSECONDS);
      worker.execute(() -> execute(run));
      return record;
    } finally { admission.unlock(); }
  }

  public ExperimentRecord get(String id) {
    try { return store.get(id); }
    catch (UncheckedIOException exception) {
      if (exception.getCause() instanceof NoSuchFileException || exception.getCause() instanceof FileNotFoundException) {
        throw new UnknownExperimentException(id);
      }
      throw exception;
    }
  }

  public List<ExperimentRecord> list() { return store.list(); }
  public List<ExperimentMetricRow> metrics(String id) { get(id); return store.metrics(id); }
  public List<V2MetricSample> metricsV2(String id) { get(id); return store.metricsV2(id); }
  public MeasurementSummaryV2 measurementSummary(String id) {
    if (!get(id).terminal()) throw new ResultNotReadyException();
    return store.measurementSummary(id);
  }
  public List<Map<String, Object>> events(String id) { get(id); return store.events(id); }
  public List<Map<String, Object>> decisions(String id) { get(id); return store.decisions(id); }
  public ExperimentSummary summary(String id) {
    if (!get(id).terminal()) throw new ResultNotReadyException();
    return store.summary(id);
  }

  public ExperimentRecord stop(String id) {
    ExperimentRecord record = get(id);
    Run run = active;
    if (!record.terminal() && run != null && run.record.id().equals(id)) {
      synchronized (run.control) {
        if (!run.cleaning && !run.done.isDone()) {
          run.stopRequested.set(true);
          Thread owner = run.owner;
          if (owner != null) owner.interrupt();
        }
      }
    }
    return get(id);
  }

  public CompletableFuture<ExperimentRecord> completion(String id) {
    return completions.containsKey(id) ? completions.get(id).copy() : CompletableFuture.completedFuture(get(id));
  }

  public CleanupResult reset() {
    if (!admission.tryLock()) throw new BusyException("reset or admission in progress");
    try {
      if (closed || (active != null && !active.done.isDone())) throw new BusyException("experiment or cleanup is active");
      CleanupResult result = cleanup(null);
      if (result.success() && active != null) {
        try {
          ExperimentRecord previous = store.get(active.record.id());
          if (!previous.terminal()) {
            store.planOutcome(previous.id(), ExperimentOutcome.FAILED, "FINALIZATION_FAILED");
            store.finish(previous.id(), result);
          }
        } catch (RuntimeException exception) {
          result = new CleanupResult(true, false, List.of("RESULT_FINALIZATION_FAILED: " + exception.getMessage()));
        }
      }
      blocked = !result.success();
      return result;
    } finally { admission.unlock(); }
  }

  private void execute(Run run) {
    if (run.timeline != null) {
      executeV2(run);
      return;
    }
    synchronized (run.control) { run.owner = Thread.currentThread(); }
    ExperimentOutcome outcome = ExperimentOutcome.COMPLETED;
    String reason = "RECOVERY_COMPLETED";
    EarlyTelemetry earlyTelemetry = null;
    try {
      lab.beginExperiment(run.record.id(), (severity, message) ->
          store.appendEvent(run.record.id(), "lab", severity, message));
      if (simulated) store.appendEvent(run.record.id(), "runner", "WARNING", "SIMULATED_TEST_LAB_NO_PHYSICAL_INFRASTRUCTURE");
      checkpoint(run);
      store.transition(run.record.id(), ExperimentState.VALIDATING);
      LabValidation validation = lab.validate(run.record.spec());
      checkpoint(run);
      if (!validation.valid()) throw new IllegalStateException("LAB_VALIDATION_FAILED: " + validation.errors());
      store.transition(run.record.id(), ExperimentState.PREPARING);
      checkpoint(run);
      lab.prepare(run.record.spec());
      checkpoint(run);
      run.loadAttempted = true;
      LoadGeneratorClient.LoadStatus started = load.start(run.record.spec());
      run.loadId = started.runId();
      checkLoad(run, started);
      long warmingAt = nanos.getAsLong();
      lab.loadStarted();
      checkpoint(run);
      store.transition(run.record.id(), ExperimentState.WARMING_UP);
      while (nanos.getAsLong() - warmingAt < run.record.spec().fault().at().toNanos()) {
        checkpoint(run);
        checkLoad(run, load.status());
        long remaining = run.record.spec().fault().at().toNanos() - (nanos.getAsLong() - warmingAt);
        pause.await(Duration.ofNanos(Math.min(pollInterval.toNanos(), Math.max(1, remaining))));
      }
      checkpoint(run);
      store.transition(run.record.id(), ExperimentState.RUNNING);
      checkpoint(run);
      RecoveryControlStatus initialObservation = cruise.observeBeforeRecovery(run.record.spec());
      if (initialObservation != null) {
        appendEarlyMetric(run, initialObservation);
        store.appendEvent(run.record.id(), "runner", "INFO", "EARLY_TELEMETRY_STARTED pollInterval=" + pollInterval
            + " throttle=requested_initial_limit");
        earlyTelemetry = new EarlyTelemetry(run);
      }
      Instant faultAt = clock.instant();
      lab.injectFault(run.record.spec().fault());
      Instant observedFault = lab.observedFaultAt();
      if (observedFault != null) {
        if (observedFault.isBefore(faultAt) || observedFault.isAfter(clock.instant())) {
          throw new IllegalStateException("LAB_FAULT_OBSERVATION_OUTSIDE_REQUEST_INTERVAL");
        }
        faultAt = observedFault;
      }
      store.recordTimings(run.record.id(), faultAt, null);
      checkpoint(run);
      Instant recoveryAt = clock.instant();
      store.recordTimings(run.record.id(), faultAt, recoveryAt);
      run.recoveryAttempted = true;
      String task = cruise.startRecovery(run.record.spec());
      store.appendEvent(run.record.id(), "cruise-control", "INFO", "RECOVERY_TASK " + task);
      if (earlyTelemetry != null) {
        earlyTelemetry.close();
        earlyTelemetry = null;
      }
      while (true) {
        checkpoint(run);
        checkLoad(run, load.status());
        LoadMetricsSnapshot sample = load.metrics();
        checkpoint(run);
        validateMetrics(run, sample);
        RecoveryControlStatus status = cruise.status();
        Instant statusObservedAt = clock.instant();
        run.lastRecovery = status;
        checkpoint(run);
        if (status.failed()) throw new IllegalStateException("RECOVERY_FAILED: " + status.reason());
        PrometheusClient.ResourceMetrics resources;
        try {
          resources = monitor.current();
        } catch (RuntimeException exception) {
          checkpoint(run);
          resources = new PrometheusClient.ResourceMetrics(null, null, null);
          if (!run.monitoringWarning) {
            store.appendEvent(run.record.id(), "monitoring", "WARNING", "MONITORING_UNAVAILABLE");
            run.monitoringWarning = true;
          }
        }
        if (resources == null) resources = new PrometheusClient.ResourceMetrics(null, null, null);
        if (!run.monitoringWarning && (resources.brokerCpuPercent() == null
            || resources.brokerNetworkOutBytesPerSecond() == null || resources.brokerDiskWriteBytesPerSecond() == null
            || (resources.monitoring() != null && !resources.monitoring().available()))) {
          store.appendEvent(run.record.id(), "monitoring", "WARNING", "MONITORING_UNAVAILABLE");
          run.monitoringWarning = true;
        }
        checkpoint(run);
        Instant timestamp = clock.instant();
        appendMetric(run, new ExperimentMetricRow(timestamp, sample.p99Ms(), sample.errorRate(),
            sample.offeredRps(), sample.achievedRps(), status.throttleBytesPerSecond(), status.remainingBytes(),
            status.progressBytesPerSecond(), status.criticalPartitions(), status.safeState(),
            resources.brokerCpuPercent(), resources.brokerNetworkOutBytesPerSecond(), resources.brokerDiskWriteBytesPerSecond(),
            resources.monitoring()));
        Map<String, Object> decision = status.decision().isEmpty()
            ? Map.of("reason", status.reason(), "throttleBytesPerSecond", status.throttleBytesPerSecond()) : status.decision();
        if (!decision.equals(run.lastDecision)) {
          store.appendDecision(run.record.id(), decision);
          run.lastDecision = decision;
        }
        if (status.completed() && !status.active()) {
          store.recordRecoveryFinished(run.record.id(), statusObservedAt);
          break;
        }
        pause.await(pollInterval);
      }
    } catch (Exception exception) {
      if (run.timedOut || nanos.getAsLong() - run.startedNanos >= run.record.spec().timeout().toNanos()) {
        outcome = ExperimentOutcome.FAILED; reason = "TIMEOUT";
      } else if (run.stopRequested.get()) {
        outcome = ExperimentOutcome.CANCELLED; reason = "USER_STOP";
      } else {
        outcome = ExperimentOutcome.FAILED; reason = "EXECUTION_FAILED";
      }
      try { store.appendEvent(run.record.id(), "runner", "ERROR", exception.getClass().getSimpleName() + ": " + exception.getMessage()); }
      catch (RuntimeException ignored) { /* Cleanup is mandatory even when storage is unavailable. */ }
    } finally {
      if (earlyTelemetry != null) {
        try { earlyTelemetry.close(); }
        catch (RuntimeException exception) {
          outcome = ExperimentOutcome.FAILED;
          reason = "EARLY_TELEMETRY_FAILED";
          try { store.appendEvent(run.record.id(), "runner", "ERROR", exception.getMessage()); }
          catch (RuntimeException ignored) { /* Cleanup still owns finalization. */ }
        }
      }
      synchronized (run.control) {
        run.cleaning = true;
        if (run.deadline != null) run.deadline.cancel(false);
        Thread.interrupted();
        if (run.timedOut) { outcome = ExperimentOutcome.FAILED; reason = "TIMEOUT"; }
        else if (run.stopRequested.get()) { outcome = ExperimentOutcome.CANCELLED; reason = "USER_STOP"; }
      }
      RuntimeException persistenceFailure = null;
      try { store.planOutcome(run.record.id(), outcome, reason); }
      catch (RuntimeException exception) { persistenceFailure = exception; }
      // Stop requests and ambiguity are handled before releasing the one-experiment gate.
      CleanupResult cleanup = cleanup(run);
      try {
        if (persistenceFailure == null) {
          ExperimentRecord current = store.get(run.record.id());
          if (current.state() == ExperimentState.STOPPING) store.transition(current.id(), ExperimentState.CLEANING_UP);
          store.finish(current.id(), cleanup);
        }
      } catch (RuntimeException exception) { persistenceFailure = exception; }
      admission.lock();
      try {
        ExperimentRecord terminal = null;
        if (persistenceFailure == null) {
          try { terminal = store.get(run.record.id()); }
          catch (RuntimeException exception) { persistenceFailure = exception; }
        }
        blocked = !cleanup.success() || persistenceFailure != null;
        if (persistenceFailure == null) run.done.complete(terminal);
        else run.done.completeExceptionally(persistenceFailure);
      } finally { admission.unlock(); }
      synchronized (run.control) { run.owner = null; Thread.interrupted(); }
    }
  }

  private void validateMeasurementBudget(ExperimentSpec spec) {
    try {
      Duration minimum = spec.fault().at().plus(spec.measurement().horizon()).plus(spec.measurement().cohortDrainTimeout())
          .plusSeconds(2).plus(cleanupTimeout);
      if (spec.timeout().compareTo(minimum) <= 0) throw new IllegalArgumentException("timeout must cover preparation, warmup, H, drain and cleanup");
      long phaseNanos = 0;
      for (var segment : spec.load().schedule()) phaseNanos = Math.addExact(phaseNanos, segment.duration().toNanos());
      if (phaseNanos < spec.measurement().horizon().toNanos()) throw new IllegalArgumentException("V2 load phases must cover measurement.horizon");
      minimum.toNanos();
    } catch (ArithmeticException exception) {
      throw new IllegalArgumentException("V2 measurement budget exceeds monotonic range", exception);
    }
  }

  private void executeV2(Run run) {
    synchronized (run.control) { run.owner = Thread.currentThread(); }
    ExperimentOutcome outcome = ExperimentOutcome.COMPLETED;
    String reason = "MEASUREMENT_HORIZON_COMPLETED";
    EarlyTelemetry early = null;
    try {
      v2Stage(run, MeasurementStage.PREPARING);
      lab.beginExperiment(run.record.id(), (severity, message) -> store.appendEvent(run.record.id(), "lab", severity, message));
      if (simulated) store.appendEvent(run.record.id(), "runner", "WARNING", "SIMULATED_TEST_LAB_NO_PHYSICAL_INFRASTRUCTURE");
      checkpoint(run);
      store.transition(run.record.id(), ExperimentState.VALIDATING);
      var validation = lab.validate(run.record.spec());
      if (!validation.valid()) throw new IllegalStateException("LAB_VALIDATION_FAILED: " + validation.errors());
      store.transition(run.record.id(), ExperimentState.PREPARING);
      lab.prepare(run.record.spec());
      Duration remainingBudget = run.record.spec().timeout().minusNanos(nanos.getAsLong() - run.startedNanos);
      Duration needed = run.record.spec().fault().at().plus(run.record.spec().measurement().horizon())
          .plus(run.record.spec().measurement().cohortDrainTimeout()).plusSeconds(2).plus(cleanupTimeout);
      if (remainingBudget.compareTo(needed) <= 0) throw new IllegalStateException("INSUFFICIENT_MEASUREMENT_BUDGET_AFTER_PREPARATION");
      checkpoint(run);
      run.loadAttempted = true;
      var started = load.start(run.record.spec());
      run.loadId = started.runId();
      checkLoad(run, started);
      var source = v2Source(run);
      Map<String, String> revisions = softwareRevisions();
      store.recordControlSource(run.record.id(), source, revisions);
      if (revisions.values().stream().anyMatch(value -> value.equals("UNAVAILABLE"))) {
        store.appendEvent(run.record.id(), "runner", "WARNING", "SOFTWARE_REVISION_UNKNOWN " + revisions);
      }
      lab.loadStarted();
      store.transition(run.record.id(), ExperimentState.WARMING_UP);
      v2Stage(run, MeasurementStage.WARMING_UP);
      long warmingAt = nanos.getAsLong();
      while (nanos.getAsLong() - warmingAt < run.record.spec().fault().at().toNanos()) {
        checkpoint(run);
        checkLoad(run, load.status());
        v2Source(run);
        pause.await(Duration.ofNanos(Math.min(pollInterval.toNanos(), run.record.spec().fault().at().toNanos()
            - (nanos.getAsLong() - warmingAt))));
      }
      checkpoint(run);
      store.transition(run.record.id(), ExperimentState.RUNNING);
      if (run.record.spec().measurement().noRecoveryControl()) cruise.verifyNoRecoveryControl();
      lab.injectFault(run.record.spec().fault());
      run.timeline.faultConfirmed();
      persistTimeline(run);
      v2Stage(run, MeasurementStage.FAULT_CONFIRMED);
      markerExchange(run, SourceMarkerV2.Kind.H_START);
      run.hStartCaptured = true;
      if (run.record.spec().measurement().noRecoveryControl()) {
        cruise.verifyNoRecoveryControl();
        run.timeline.controlPhasesActivated();
        activateV2Phases(run);
        v2Stage(run, MeasurementStage.MEASURING);
      } else {
        early = new EarlyTelemetry(run);
        run.recoveryAttempted = true;
        String task = cruise.startRecovery(run.record.spec(), () -> {
          checkpoint(run);
          if (run.timeline.horizonReached()) throw new RunAborted("HORIZON_REACHED_BEFORE_OPERATION_REQUEST");
          run.timeline.recoveryStarted();
          persistTimeline(run);
          v2Stage(run, MeasurementStage.RECOVERY_REQUESTED);
          activateV2Phases(run);
          checkpoint(run);
          if (run.timeline.horizonReached()) throw new RunAborted("HORIZON_REACHED_DURING_PHASE_ACTIVATION");
        });
        run.recoveryTaskId = task;
        run.timeline.recoveryAccepted();
        persistTimeline(run);
        store.appendEvent(run.record.id(), "cruise-control", "INFO", "RECOVERY_REQUEST_ACCEPTED " + task);
        early.close();
        early = null;
        v2Stage(run, MeasurementStage.MEASURING);
      }
      while (!run.timeline.horizonReached()) {
        checkpoint(run);
        checkLoad(run, load.status());
        RecoveryControlStatus status;
        if (run.record.spec().measurement().noRecoveryControl()) {
          cruise.verifyNoRecoveryControl();
          status = new RecoveryControlStatus(false, false, false, 0, null, null, null, null, "NO_RECOVERY_CONTROL", Map.of());
        } else {
          status = cruise.status();
          run.lastRecovery = status;
          if (status.active()) run.timeline.firstObservedActive();
          if (status.failed() || status.controlV2() != null && status.controlV2().phase() == ControlStatusV2.Phase.CONTROL_ERROR) {
            throw new IllegalStateException("RECOVERY_FAILED: " + status.reason());
          }
          if (status.completed() && !status.active()) run.timeline.recoveryFinished();
        }
        persistTimeline(run);
        if (run.timeline.horizonReached()) break;
        collectV2Metric(run, status);
        long left = run.timeline.snapshot().plannedHorizonEndElapsedNanos() - run.timeline.snapshot().observedNow().elapsedNanos();
        if (left > 0) pause.await(Duration.ofNanos(Math.min(pollInterval.toNanos(), left)));
      }
      if (!run.record.spec().measurement().noRecoveryControl() && run.timeline.snapshot().recoveryFinished() == null) {
        outcome = ExperimentOutcome.FAILED;
        reason = "RECOVERY_UNCONFIRMED_BY_HORIZON";
      }
    } catch (Exception exception) {
      if (run.timedOut || nanos.getAsLong() - run.startedNanos >= run.record.spec().timeout().toNanos()) {
        outcome = ExperimentOutcome.FAILED; reason = "TIMEOUT";
      } else if (run.stopRequested.get()) {
        outcome = ExperimentOutcome.CANCELLED; reason = "USER_STOP";
      } else {
        outcome = ExperimentOutcome.FAILED;
        reason = exception instanceof RunAborted ? exception.getMessage() : "EXECUTION_FAILED";
      }
      try { store.appendEvent(run.record.id(), "runner", "ERROR", exception.getClass().getSimpleName() + ": " + exception.getMessage()); }
      catch (RuntimeException ignored) { }
    } finally {
      if (early != null) {
        try { early.close(); }
        catch (RuntimeException failure) { outcome = ExperimentOutcome.FAILED; reason = "EARLY_TELEMETRY_FAILED"; }
      }
      synchronized (run.control) {
        run.cleaning = true;
        if (run.deadline != null) run.deadline.cancel(false);
        Thread.interrupted();
        if (run.timedOut) { outcome = ExperimentOutcome.FAILED; reason = "TIMEOUT"; }
        else if (run.stopRequested.get()) { outcome = ExperimentOutcome.CANCELLED; reason = "USER_STOP"; }
      }
      RuntimeException persistenceFailure = null;
      try {
        run.timeline.measurementStopped();
        persistTimeline(run);
        if (run.timeline.snapshot().faultConfirmed() != null) v2Stage(run, MeasurementStage.H_END);
        if (run.loadAttempted) stopAndDrainV2(run);
      } catch (Exception failure) {
        Thread.interrupted();
        if (outcome == ExperimentOutcome.COMPLETED) { outcome = ExperimentOutcome.FAILED; reason = "MEASUREMENT_DRAIN_FAILED"; }
        try { store.appendEvent(run.record.id(), "runner", "ERROR", "V2_STOP_OR_DRAIN_FAILED: " + failure.getMessage()); }
        catch (RuntimeException ignored) { }
      }
      try {
        v2Stage(run, MeasurementStage.CLEANUP);
        store.planOutcome(run.record.id(), outcome, reason);
      } catch (RuntimeException failure) { persistenceFailure = failure; }
      CleanupResult cleaned = cleanup(run);
      try {
        if (persistenceFailure == null) {
          ExperimentRecord current = store.get(run.record.id());
          if (current.state() == ExperimentState.STOPPING) store.transition(current.id(), ExperimentState.CLEANING_UP);
          persistTimeline(run);
          store.finish(run.record.id(), cleaned);
          run.measurementStage = new ExperimentStateMachine().measurementTransition(run.measurementStage, MeasurementStage.TERMINAL);
        }
      } catch (RuntimeException failure) { persistenceFailure = failure; }
      admission.lock();
      try {
        blocked = !cleaned.success() || persistenceFailure != null;
        if (persistenceFailure == null) run.done.complete(store.get(run.record.id()));
        else run.done.completeExceptionally(persistenceFailure);
      } catch (RuntimeException failure) { blocked = true; run.done.completeExceptionally(failure); }
      finally { admission.unlock(); }
      synchronized (run.control) { run.owner = null; Thread.interrupted(); }
    }
  }

  private void v2Stage(Run run, MeasurementStage stage) {
    if (run.measurementStage == stage) return;
    run.measurementStage = new ExperimentStateMachine().measurementTransition(run.measurementStage, stage);
    store.appendEvent(run.record.id(), "runner", "INFO", "MEASUREMENT_STAGE_" + stage
        + " runnerElapsedNanos=" + run.timeline.snapshot().observedNow().elapsedNanos());
  }

  private void persistTimeline(Run run) { store.recordMeasurementTimeline(run.record.id(), run.timeline.snapshot()); }

  private void activateV2Phases(Run run) {
    markerExchange(run, SourceMarkerV2.Kind.PHASE_ACTIVATION);
    lab.activatePhases();
    persistTimeline(run);
  }

  private void markerExchange(Run run, SourceMarkerV2.Kind kind) {
    var before = run.timeline.snapshot().observedNow();
    String id = run.record.id() + ":" + kind;
    SourceMarkerV2 source = kind == SourceMarkerV2.Kind.PHASE_ACTIVATION ? load.activatePhases(id) : load.captureMeasurementMarker(id, kind);
    var after = run.timeline.snapshot().observedNow();
    if (!run.loadId.equals(source.loadSessionId()) || !run.sourceId.equals(source.sourceInstanceId())
        || kind != source.kind() || !id.equals(source.markerId())) {
      throw new IllegalStateException("MEASUREMENT_MARKER_SOURCE_CHANGED");
    }
    store.appendMeasurementMarker(run.record.id(), Map.of("eventId", id, "sourceMarker", source,
        "runnerBeforeElapsedNanos", before.elapsedNanos(), "runnerAfterElapsedNanos", after.elapsedNanos(),
        "runnerBeforeUtc", before.utc(), "runnerAfterUtc", after.utc(), "rttNanos", after.elapsedNanos() - before.elapsedNanos()));
  }

  private void stopAndDrainV2(Run run) throws InterruptedException {
    if (run.hStartCaptured) {
      markerExchange(run, SourceMarkerV2.Kind.H_END);
      v2Stage(run, MeasurementStage.COHORT_DRAIN);
    } else {
      load.stop();
    }
    long start = nanos.getAsLong();
    long maximum = run.record.spec().measurement().cohortDrainTimeout().plusSeconds(2).toNanos();
    while (true) {
      var status = load.status();
      if (status.cleanupComplete() && status.outstandingRequests() == 0) {
        if ("FAILED".equals(status.state())) throw new IllegalStateException("LOAD_FAILED_DURING_DRAIN");
        return;
      }
      if (nanos.getAsLong() - start >= maximum) throw new IllegalStateException("COHORT_DRAIN_TIMEOUT");
      pause.await(Duration.ofNanos(Math.min(pollInterval.toNanos(), maximum - (nanos.getAsLong() - start))));
    }
  }

  private ObservationSnapshotV2 v2Source(Run run) {
    var sample = load.observationsV2();
    if (sample == null || !run.loadId.equals(sample.loadSessionId())
        || !NormalizedControlConfig.controlHash(run.record.spec()).equals(sample.controlHash())
        || !new ControlSettingsSnapshot(run.record.spec().slo(), run.record.spec().recovery()).equals(sample.controlSettings())) {
      throw new IllegalStateException("LOAD_V2_SOURCE_SETTINGS_OR_SESSION_CHANGED");
    }
    if (run.lastSource != null && (!run.sourceId.equals(sample.sourceInstanceId())
        || sample.snapshotSequence() < run.lastSource.snapshotSequence() || sample.sourceElapsedNanos() < run.lastSource.sourceElapsedNanos()
        || sample.rates().planned() < run.lastSource.rates().planned()
        || sample.rates().actuallySubmitted() < run.lastSource.rates().actuallySubmitted()
        || sample.rates().completed() < run.lastSource.rates().completed()
        || sample.rates().successful() < run.lastSource.rates().successful()
        || sample.snapshotSequence() == run.lastSource.snapshotSequence() && !sample.equals(run.lastSource))) {
      throw new IllegalStateException("LOAD_V2_SOURCE_RESET_OR_PAYLOAD_CHANGED");
    }
    if (run.lastSource == null || sample.snapshotSequence() > run.lastSource.snapshotSequence()
        && sample.sourceElapsedNanos() > run.lastSource.sourceElapsedNanos()) run.lastSourceAdvanceNanos = nanos.getAsLong();
    if (nanos.getAsLong() - run.lastSourceAdvanceNanos > run.record.spec().recovery().control().observation().maxSnapshotAge().toNanos()) {
      throw new IllegalStateException("LOAD_V2_SOURCE_STALE");
    }
    run.sourceId = sample.sourceInstanceId();
    run.lastSource = sample;
    store.appendObservation(run.record.id(), sample);
    return sample;
  }

  private void collectV2Metric(Run run, RecoveryControlStatus status) {
    var source = v2Source(run);
    PrometheusClient.ResourceMetrics resources;
    try { resources = monitor.current(); }
    catch (RuntimeException unavailable) { resources = null; }
    if (resources == null) resources = new PrometheusClient.ResourceMetrics(null, null, null);
    long elapsed = run.timeline.snapshot().observedNow().elapsedNanos();
    if (run.timeline.horizonReached() || elapsed <= run.lastV2MetricNanos) return;
    var aggregate = source.slo();
    Long progress = status.progressBytesPerSecond() != null && status.progressBytesPerSecond() >= 0 ? status.progressBytesPerSecond() : null;
    var row = new ExperimentMetricRow(clock.instant(), aggregate.p99Ms(), aggregate.completed() == 0 ? 0
        : (double) aggregate.errors() / aggregate.completed(), source.rates().offeredRps(), source.rates().successfulRps(),
        status.throttleBytesPerSecond(), status.remainingBytes(), progress, status.criticalPartitions(), status.safeState(),
        resources.brokerCpuPercent(), resources.brokerNetworkOutBytesPerSecond(), resources.brokerDiskWriteBytesPerSecond(), resources.monitoring());
    store.appendMetricV2(run.record.id(), row, elapsed, status.controlV2(), source,
        Math.max(0, nanos.getAsLong() - run.lastSourceAdvanceNanos));
    run.lastV2MetricNanos = elapsed;
    if (status.controlV2() != null) {
      var control = status.controlV2();
      if (control.lastAction() != null) store.appendAction(run.record.id(), control.lastAction());
      for (var effect : control.effects()) store.appendEffect(run.record.id(), control.executionId(), effect);
    }
  }

  private static Map<String, String> softwareRevisions() {
    var values = new java.util.LinkedHashMap<String, String>();
    for (String component : List.of("runner", "loadGenerator", "cruiseControl")) {
      String value = System.getProperty("replica." + component + ".revision");
      if (value == null || value.isBlank()) value = System.getenv("REPLICA_" + component.toUpperCase(java.util.Locale.ROOT) + "_REVISION");
      values.put(component + ".gitRevision", value == null || value.isBlank() ? "UNAVAILABLE" : value);
    }
    String version = ExperimentCoordinator.class.getPackage().getImplementationVersion();
    values.put("runner.packageVersion", version == null ? "UNAVAILABLE" : version);
    return Map.copyOf(values);
  }

  private void checkpoint(Run run) {
    checkCancellation(run);
    lab.tick();
    checkCancellation(run);
  }

  private void appendEarlyMetric(Run run, RecoveryControlStatus observation) {
    checkCancellation(run);
    checkLoad(run, load.status());
    if (run.timeline != null) {
      collectV2Metric(run, observation);
      return;
    }
    LoadMetricsSnapshot sample = load.metrics();
    validateMetrics(run, sample);
    checkCancellation(run);
    appendMetric(run, new ExperimentMetricRow(clock.instant(), sample.p99Ms(), sample.errorRate(),
        sample.offeredRps(), sample.achievedRps(), observation.throttleBytesPerSecond(), null, null,
        observation.criticalPartitions(), observation.safeState(), null, null, null, null));
  }

  private void appendMetric(Run run, ExperimentMetricRow row) {
    if (run.lastMetricAt != null && !row.timestamp().isAfter(run.lastMetricAt)) {
      throw new IllegalStateException("metric clock did not advance after the previous observation: previous="
          + run.lastMetricAt + ", current=" + row.timestamp() + ", thread=" + Thread.currentThread().getName());
    }
    store.appendMetric(run.record.id(), row);
    run.lastMetricAt = row.timestamp();
  }

  /** Observes actual Kafka risk while fault confirmation and the recovery POST block the worker. */
  private final class EarlyTelemetry implements AutoCloseable {
    private final Run run;
    private final Thread thread;
    private volatile boolean stopping;
    private volatile Exception failure;

    EarlyTelemetry(Run run) {
      this.run = run;
      thread = daemon(this::collect, "experiment-early-telemetry");
      thread.start();
    }

    private void collect() {
      try {
        while (!stopping) {
          TimeUnit.NANOSECONDS.sleep(pollInterval.toNanos());
          if (stopping) break;
          RecoveryControlStatus observation = cruise.observeBeforeRecovery(run.record.spec());
          if (observation == null && run.timeline != null) {
            observation = new RecoveryControlStatus(false, false, false, 0, null, null, null, null,
                "PRE_RECOVERY_OBSERVATION_UNAVAILABLE", Map.of());
          }
          if (observation == null) throw new IllegalStateException("early Kafka observation is unavailable");
          if (!stopping) appendEarlyMetric(run, observation);
        }
      } catch (Exception exception) {
        if (!stopping) {
          failure = exception;
          run.owner.interrupt();
        }
      }
    }

    @Override public void close() {
      stopping = true;
      thread.interrupt();
      boolean interrupted = Thread.interrupted();
      while (thread.isAlive()) {
        try { thread.join(); }
        catch (InterruptedException exception) { interrupted = true; }
      }
      if (interrupted) Thread.currentThread().interrupt();
      if (failure != null) throw new IllegalStateException("EARLY_TELEMETRY_FAILED: " + failure.getMessage(), failure);
    }
  }

  private void checkCancellation(Run run) {
    if (run.timedOut || nanos.getAsLong() - run.startedNanos >= run.record.spec().timeout().toNanos()) {
      run.timedOut = true;
      throw new RunAborted("TIMEOUT");
    }
    if (run.stopRequested.get()) throw new RunAborted("USER_STOP");
  }

  private void checkLoad(Run run, LoadGeneratorClient.LoadStatus status) {
    if (!"RUNNING".equals(status.state()) || (run.loadId != null && !run.loadId.equals(status.runId()))) {
      throw new IllegalStateException("LOAD_GENERATOR_NOT_RUNNING_OR_REPLACED: " + status.state());
    }
  }

  private void validateMetrics(Run run, LoadMetricsSnapshot sample) {
    if (sample == null || sample.generatedAt() == null || sample.controlSettings() == null
        || !sample.controlSettings().equals(new ControlSettingsSnapshot(run.record.spec().slo(), run.record.spec().recovery()))
        || sample.generatedAt().isAfter(clock.instant().plusSeconds(5))
        || Duration.between(sample.generatedAt(), clock.instant()).compareTo(run.record.spec().recovery().staleGrace()) > 0) {
      throw new IllegalStateException("LOAD_METRICS_STALE_OR_WRONG_RUN");
    }
  }

  private CleanupResult cleanup(Run run) {
    List<String> errors = new ArrayList<>();
    ControlStatusV2 finalControl = null;
    if (run == null || run.loadAttempted) {
      try {
        var stopped = load.stop();
        long begin = nanos.getAsLong();
        while (!stopped.cleanupComplete() || stopped.outstandingRequests() != 0) {
          if (nanos.getAsLong() - begin >= cleanupTimeout.toNanos()) throw new IllegalStateException("LOAD_CLEANUP_TIMEOUT");
          pause.await(pollInterval);
          stopped = load.status();
        }
        if (!List.of("IDLE", "STOPPED", "COMPLETED", "FAILED").contains(stopped.state())
            || (run != null && "FAILED".equals(stopped.state()))) {
          errors.add("LOAD_CLEANUP_STATE: " + stopped.state());
        }
      } catch (Exception exception) { errors.add("LOAD_STOP: " + exception.getMessage()); Thread.interrupted(); }
    }
    if (run == null || run.recoveryAttempted) {
      try {
        if (run == null || run.lastRecovery == null || run.lastRecovery.active() || !run.lastRecovery.completed()) {
          cruise.stopRecovery();
          long begin = nanos.getAsLong();
          RecoveryControlStatus status = cruise.status();
          while (status.active()) {
            if (nanos.getAsLong() - begin >= cleanupTimeout.toNanos()) throw new IllegalStateException("RECOVERY_CLEANUP_TIMEOUT");
            pause.await(pollInterval);
            status = cruise.status();
          }
        }
        cruise.restoreRecoverySettings();
        if (run != null && run.record.spec().schemaVersion() == 2 && run.recoveryTaskId != null && errors.isEmpty()) {
          try {
            finalControl = finalControlStatus(run);
            if (finalControl == null) {
              store.appendEvent(run.record.id(), "runner", "WARNING", "FINAL_CONTROL_STATUS_UNAVAILABLE");
            }
          } catch (Exception unavailable) {
            Thread.interrupted();
            store.appendEvent(run.record.id(), "runner", "WARNING",
                "FINAL_CONTROL_STATUS_UNAVAILABLE: " + unavailable.getMessage());
          }
        }
      } catch (Exception exception) { errors.add("RECOVERY_STOP: " + exception.getMessage()); Thread.interrupted(); }
    }
    try {
      CleanupResult result = lab.cleanup();
      if (result == null || !result.attempted()) errors.add("LAB_CLEANUP_NOT_ATTEMPTED");
      else if (!result.success()) errors.addAll(result.errors().isEmpty() ? List.of("LAB_CLEANUP_FAILED") : result.errors());
    } catch (RuntimeException exception) { errors.add("LAB_CLEANUP: " + exception.getMessage()); }
    if (run != null && errors.isEmpty() && finalControl != null) {
      try { store.recordFinalControlStatus(run.record.id(), run.recoveryTaskId, finalControl); }
      catch (RuntimeException failure) { errors.add("FINAL_CONTROL_STATUS_PERSISTENCE: " + failure.getMessage()); }
    }
    return new CleanupResult(true, errors.isEmpty(), errors);
  }

  private ControlStatusV2 finalControlStatus(Run run) throws InterruptedException {
    long begin = nanos.getAsLong();
    while (true) {
      RecoveryControlStatus observed = cruise.status();
      ControlStatusV2 control = observed.controlV2();
      if (observed.active() || observed.failed() || control == null || !run.recoveryTaskId.equals(control.executionId())) return null;
      if (control.phase() == ControlStatusV2.Phase.STOPPED) {
        var counts = control.configWrites();
        boolean settled = counts == null || counts.invocationAttempts() - counts.synchronousFailures()
            - counts.asyncCompletedBatches() - counts.asyncFailedBatches() == 0;
        return control.applied() == null && settled ? control : null;
      }
      if (control.phase() != ControlStatusV2.Phase.STOPPING || nanos.getAsLong() - begin >= cleanupTimeout.toNanos()) return null;
      pause.await(pollInterval);
    }
  }

  @PreDestroy
  @Override
  public void close() {
    Run closing;
    admission.lock();
    try {
      if (closed) return;
      closed = true;
      closing = active;
      if (closing != null) {
        synchronized (closing.control) {
          if (!closing.done.isDone() && !closing.cleaning) {
            closing.stopRequested.set(true);
            if (closing.owner != null) closing.owner.interrupt();
          }
        }
      }
    } finally { admission.unlock(); }
    worker.shutdown();
    deadlines.shutdownNow();
    if (closing != null && closing.owner != Thread.currentThread()) {
      try { closing.done.get(cleanupTimeout.toNanos(), TimeUnit.NANOSECONDS); }
      catch (InterruptedException exception) { Thread.currentThread().interrupt(); blocked = true; }
      catch (Exception exception) { blocked = true; }
    }
  }

  private static Thread daemon(Runnable action, String name) {
    Thread thread = new Thread(action, name); thread.setDaemon(true); return thread;
  }
  @FunctionalInterface public interface Pause { void await(Duration duration) throws InterruptedException; }
  public static class BusyException extends RuntimeException { public BusyException(String message) { super(message); } }
  public static class UnknownExperimentException extends RuntimeException { public UnknownExperimentException(String id) { super("unknown experiment: " + id); } }
  public static class ResultNotReadyException extends RuntimeException {
    public ResultNotReadyException() { super("experiment results are not final yet"); }
  }
  private static final class RunAborted extends RuntimeException { RunAborted(String reason) { super(reason); } }
  private static final class Run {
    final ExperimentRecord record;
    final long startedNanos;
    final MeasurementTimeline timeline;
    MeasurementStage measurementStage;
    boolean hStartCaptured;
    String sourceId;
    ObservationSnapshotV2 lastSource;
    long lastSourceAdvanceNanos;
    long lastV2MetricNanos = -1;
    final AtomicBoolean stopRequested = new AtomicBoolean();
    final Object control = new Object();
    final CompletableFuture<ExperimentRecord> done = new CompletableFuture<>();
    volatile Thread owner;
    volatile boolean timedOut;
    volatile boolean cleaning;
    boolean loadAttempted;
    boolean recoveryAttempted;
    String recoveryTaskId;
    boolean monitoringWarning;
    String loadId;
    RecoveryControlStatus lastRecovery;
    Instant lastMetricAt;
    Map<String, Object> lastDecision;
    ScheduledFuture<?> deadline;
    Run(ExperimentRecord record, long startedNanos, MeasurementTimeline timeline) {
      this.record = record; this.startedNanos = startedNanos; this.timeline = timeline;
    }
  }
}
