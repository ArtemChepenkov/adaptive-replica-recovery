package ru.nsu.replicarecovery.load.core;

import java.time.Clock;
import java.time.Duration;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import ru.nsu.replicarecovery.load.metrics.RequestObservation;
import ru.nsu.replicarecovery.load.metrics.PendingRequestTracker;

/** A single scheduling thread issues sends without waiting for their callbacks. */
public final class OpenLoopLoadEngine implements AutoCloseable {
  private static final Duration FINALIZATION_GRACE = Duration.ofSeconds(2);
  private final Supplier<MessagePublisher> publishers;
  private final Consumer<RequestObservation> observations;
  private final ScheduledExecutorService scheduler;
  private final ExecutorService finisher = Executors.newSingleThreadExecutor(action -> {
    Thread thread = new Thread(action, "open-loop-load-finish");
    thread.setDaemon(true);
    return thread;
  });
  private final LongSupplier nanoTime;
  private final Clock clock;
  private final Duration drainTimeout;
  private final String loadSessionId;
  private final String sourceInstanceId;
  private final PendingRequestTracker pendingTracker = new PendingRequestTracker();
  private volatile Run active;
  private boolean closed;

  public OpenLoopLoadEngine(
      Supplier<MessagePublisher> publishers, Consumer<RequestObservation> observations) {
    this(publishers, observations, Clock.systemUTC());
  }

  public OpenLoopLoadEngine(Supplier<MessagePublisher> publishers,
      Consumer<RequestObservation> observations, Clock clock) {
    this(publishers, observations, newScheduler(), System::nanoTime, clock, Duration.ofSeconds(10));
  }

  public OpenLoopLoadEngine(Supplier<MessagePublisher> publishers, Consumer<RequestObservation> observations,
      Clock clock, LongSupplier nanoTime, String loadSessionId, String sourceInstanceId, Duration drainTimeout) {
    this(publishers, observations, newScheduler(), nanoTime, clock, drainTimeout, loadSessionId, sourceInstanceId);
  }

  // Virtual scheduling and short drain deadlines keep unit tests independent of wall time.
  OpenLoopLoadEngine(Supplier<MessagePublisher> publishers,
      Consumer<RequestObservation> observations, ScheduledExecutorService scheduler,
      LongSupplier nanoTime, Clock clock, Duration drainTimeout) {
    this(publishers, observations, scheduler, nanoTime, clock, drainTimeout, null, null, false);
  }

  OpenLoopLoadEngine(Supplier<MessagePublisher> publishers, Consumer<RequestObservation> observations,
      ScheduledExecutorService scheduler, LongSupplier nanoTime, Clock clock, Duration drainTimeout,
      String loadSessionId, String sourceInstanceId) {
    this(publishers, observations, scheduler, nanoTime, clock, drainTimeout, loadSessionId, sourceInstanceId, true);
  }

  private OpenLoopLoadEngine(Supplier<MessagePublisher> publishers, Consumer<RequestObservation> observations,
      ScheduledExecutorService scheduler, LongSupplier nanoTime, Clock clock, Duration drainTimeout,
      String loadSessionId, String sourceInstanceId, boolean versionTwo) {
    int maxDrainSeconds = versionTwo ? 30 : 10;
    if (drainTimeout == null || drainTimeout.isNegative()
        || drainTimeout.compareTo(Duration.ofSeconds(maxDrainSeconds)) > 0) {
      throw new IllegalArgumentException("drainTimeout must be in [0, " + maxDrainSeconds + " seconds]");
    }
    if (versionTwo && (loadSessionId == null || loadSessionId.isBlank()
        || sourceInstanceId == null || sourceInstanceId.isBlank())) {
      throw new IllegalArgumentException("version-two loadSessionId and sourceInstanceId are required");
    }
    this.publishers = publishers;
    this.observations = observations;
    this.scheduler = scheduler;
    this.nanoTime = nanoTime;
    this.clock = clock;
    this.drainTimeout = drainTimeout;
    this.loadSessionId = loadSessionId;
    this.sourceInstanceId = sourceInstanceId;
  }

  public synchronized void start(LoadCommand command) {
    start(command, false);
  }

  public synchronized void start(LoadCommand command, boolean deferPhases) {
    if (closed || (active != null && !active.completion.isDone())) {
      throw new IllegalStateException("engine is closed or a previous run has not finished");
    }
    RateSchedule schedule = deferPhases ? RateSchedule.awaitingActivation(command.load().schedule()) : RateSchedule.of(command.load().schedule());
    byte[] payload = new byte[command.load().messageSizeBytes()];
    new Random(command.seed()).nextBytes(payload);
    active = new Run(command, schedule, payload, publishers.get(), nanoTime.getAsLong());
    scheduleNext(active);
  }

  public synchronized boolean isRunning() {
    return active != null && !active.completion.isDone();
  }

  /** Read without taking the send monitor, including while archive finalization is pending. */
  public boolean hasCompleted() {
    Run run = active;
    return run != null && run.completion.isDone();
  }

  public synchronized int outstandingRequests() {
    return active == null ? 0 : active.pending.size();
  }

  /** Reads the same source-local clock used by request timestamps without the send monitor. */
  public long elapsedNanos() {
    Run run = active;
    return run == null ? 0 : Math.max(0, nanoTime.getAsLong() - run.startedAt);
  }

  /** This stable tracker is usable before start; only epoch closure should consume its sample. */
  public PendingRequestTracker pendingRequests() { return pendingTracker; }

  public Counters counters() {
    Run run = active;
    if (run == null) return new Counters(0, 0, 0, 0, 0);
    synchronized (run.counterMonitor) {
      long elapsed = Math.max(0, nanoTime.getAsLong() - run.startedAt);
      long plannedUntil = run.stoppedElapsedNanos < 0 ? elapsed : Math.min(elapsed, run.stoppedElapsedNanos);
      return new Counters(Math.max(run.submitted, run.schedule.plannedCount(plannedUntil)),
          run.submitted, run.completed, run.successful, elapsed);
    }
  }

  public record Counters(long planned, long actuallySubmitted, long completed, long successful, long elapsedNanos) { }

  public synchronized Boundary activatePhases(String id) {
    Run run = requireAccepting();
    long elapsed = run.schedule.activate(id, elapsedNanos());
    if (run.next != null) run.next.cancel(false);
    scheduleNext(run);
    synchronized (run.counterMonitor) {
      return new Boundary(elapsed, run.schedule.plannedBefore(elapsed), run.submitted);
    }
  }

  /** The source marker is captured under the send monitor; draining never blocks the marker caller. */
  public synchronized Boundary captureBoundary(boolean stopScheduling) {
    Run run = requireAccepting();
    long elapsed;
    if (stopScheduling) {
      stopScheduling(run);
      elapsed = run.stoppedElapsedNanos;
    } else {
      elapsed = elapsedNanos();
    }
    synchronized (run.counterMonitor) {
      return new Boundary(elapsed, run.schedule.plannedBefore(elapsed), run.submitted);
    }
  }

  private Run requireAccepting() {
    Run run = active;
    if (run == null || !run.accepting || run.completion.isDone()) throw new IllegalStateException("load is no longer scheduling");
    return run;
  }

  public record Boundary(long elapsedNanos, long plannedBefore, long actuallySubmitted) { }

  /** Start the bounded finisher after the caller has durably recorded the stop boundary. */
  public synchronized void drainMeasurement() {
    Run run = active;
    if (run == null || run.accepting) throw new IllegalStateException("measurement must stop scheduling before drain");
    requestFinish(run);
  }

  public synchronized CompletableFuture<Void> completion() {
    return active == null ? CompletableFuture.completedFuture(null) : active.completion.copy();
  }

  public void stop() {
    long stopStarted = System.nanoTime();
    Run run;
    synchronized (this) {
      run = active;
      if (run == null) {
        return;
      }
      stopScheduling(run);
    }
    requestFinish(run);
    try {
      // The finisher may use the full drain timeout before recording unanswered
      // requests and closing the producer. Its completion needs a separate,
      // bounded grace; the request drain deadline itself is unchanged.
      long remaining = Math.max(0, drainTimeout.plus(FINALIZATION_GRACE).toNanos()
          - (System.nanoTime() - stopStarted));
      run.completion.get(remaining, TimeUnit.NANOSECONDS);
    } catch (TimeoutException exception) {
      IllegalStateException failure = new IllegalStateException("load did not finish before stop deadline", exception);
      run.failure = failure;
      throw failure;
    } catch (InterruptedException exception) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("interrupted while stopping the load", exception);
    } catch (ExecutionException exception) {
      throw new CompletionException(exception.getCause());
    }
  }

  @Override
  public void close() {
    synchronized (this) {
      if (closed) {
        return;
      }
      closed = true;
    }
    try {
      stop();
    } finally {
      scheduler.shutdownNow();
      finisher.shutdown();
    }
  }

  private void scheduleNext(Run run) {
    long deadline = run.schedule.deadlineNanos(run.sequence);
    long delay = Math.max(0, deadline - (nanoTime.getAsLong() - run.startedAt));
    try {
      long generation = ++run.schedulingGeneration;
      run.next = scheduler.schedule(() -> submit(run, generation), delay, TimeUnit.NANOSECONDS);
    } catch (RuntimeException exception) {
      run.failure = exception;
      stopScheduling(run);
      requestFinish(run);
    }
  }

  private synchronized void submit(Run run, long generation) {
    if (active != run || !run.accepting || generation != run.schedulingGeneration) {
      return;
    }
    long deadline = run.schedule.deadlineNanos(run.sequence);
    if (deadline == run.schedule.duration().toNanos()) {
      stopScheduling(run);
      // Draining must not block the scheduling thread or Kafka's callback thread.
      requestFinish(run);
      return;
    }
    long sequence = run.sequence++;
    long submittedElapsed = Math.max(0, nanoTime.getAsLong() - run.startedAt);
    Pending request = new Pending(deadline, submittedElapsed);
    run.pending.put(sequence, request);
    pendingTracker.planned(sequence, deadline);
    pendingTracker.submitted(sequence, submittedElapsed);
    synchronized (run.counterMonitor) {
      run.submitted++;
    }
    try {
      run.publisher.send(run.command.seed(), sequence, run.payload,
          error -> complete(run, sequence, request, error));
    } catch (RuntimeException exception) {
      complete(run, sequence, request, exception);
    }
    if (run.accepting) {
      scheduleNext(run);
    }
  }

  private void complete(Run run, long sequence, Pending request, Exception error) {
    complete(run, sequence, request, error,
        error == null ? RequestObservation.Outcome.SUCCESS : RequestObservation.Outcome.ERROR);
  }

  private void complete(Run run, long sequence, Pending request, Exception error, RequestObservation.Outcome outcome) {
    if (!request.completed.compareAndSet(false, true)) {
      return;
    }
    long elapsed = nanoTime.getAsLong() - run.startedAt;
    synchronized (run.counterMonitor) {
      // A local drain deadline does not establish the producer's eventual outcome.
      // Legacy observers retain their original locally-timed-out request semantics.
      if (loadSessionId == null || outcome != RequestObservation.Outcome.UNKNOWN) {
        run.completed++;
        if (error == null) run.successful++;
      }
    }
    pendingTracker.complete(sequence);
    try {
      observations.accept(new RequestObservation(clock.instant(), sequence,
          Math.max(0, elapsed - request.deadline) / 1_000,
          error == null, error == null ? null : error.getClass().getName(), run.payload.length,
          loadSessionId == null ? null : request.deadline,
          loadSessionId == null ? null : request.submittedElapsedNanos,
          loadSessionId == null ? null : elapsed, loadSessionId, sourceInstanceId, outcome));
    } catch (RuntimeException exception) {
      synchronized (this) {
        run.failure = exception;
        stopScheduling(run);
      }
      requestFinish(run);
    } finally {
      run.pending.remove(sequence, request);
      synchronized (run.drainMonitor) {
        run.drainMonitor.notifyAll();
      }
      completeRunIfDrained(run);
    }
  }

  // Called with the engine monitor held, so no send can begin after it returns.
  private void stopScheduling(Run run) {
    run.accepting = false;
    synchronized (run.counterMonitor) {
      if (run.stoppedElapsedNanos < 0) run.stoppedElapsedNanos = Math.max(0, nanoTime.getAsLong() - run.startedAt);
    }
    if (run.next != null) {
      run.next.cancel(false);
    }
  }

  private void requestFinish(Run run) {
    if (run.completion.isDone() || !run.finishRequested.compareAndSet(false, true)) {
      return;
    }
    // A dedicated executor prevents ForkJoinPool timed waits from executing a
    // blocking close inline via CompletableFuture's helpAsyncBlocker path.
    finisher.execute(() -> finish(run));
  }

  private void finish(Run run) {
    boolean interrupted = false;
    try {
      long started = System.nanoTime();
      synchronized (run.drainMonitor) {
        long remaining = drainTimeout.toNanos();
        while (!run.pending.isEmpty() && remaining > 0) {
          try {
            TimeUnit.NANOSECONDS.timedWait(run.drainMonitor, remaining);
          } catch (InterruptedException exception) {
            interrupted = true;
            break;
          }
          remaining = drainTimeout.toNanos() - (System.nanoTime() - started);
        }
      }
      run.pending.forEach((sequence, request) -> complete(run, sequence, request,
          new TimeoutException("request did not complete before the stop deadline"), RequestObservation.Outcome.UNKNOWN));
      if (!run.pending.isEmpty()) {
        run.failure = new IllegalStateException("observation processing exceeded the stop deadline");
      }
      run.publisher.close(Duration.ZERO);
    } catch (RuntimeException exception) {
      run.failure = exception;
    } finally {
      run.publisherClosed = true;
      completeRunIfDrained(run);
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private void completeRunIfDrained(Run run) {
    if (run.publisherClosed && run.pending.isEmpty()) {
      if (run.failure == null) {
        run.completion.complete(null);
      } else {
        run.completion.completeExceptionally(run.failure);
      }
    }
  }

  private static final class Pending {
    final long deadline;
    final long submittedElapsedNanos;
    final AtomicBoolean completed = new AtomicBoolean();

    Pending(long deadline, long submittedElapsedNanos) {
      this.deadline = deadline;
      this.submittedElapsedNanos = submittedElapsedNanos;
    }
  }

  private static final class Run {
    final LoadCommand command;
    final RateSchedule schedule;
    final byte[] payload;
    final MessagePublisher publisher;
    final long startedAt;
    final ConcurrentHashMap<Long, Pending> pending = new ConcurrentHashMap<>();
    final Object drainMonitor = new Object();
    final Object counterMonitor = new Object();
    final AtomicBoolean finishRequested = new AtomicBoolean();
    final CompletableFuture<Void> completion = new CompletableFuture<>();
    volatile RuntimeException failure;
    volatile boolean publisherClosed;
    ScheduledFuture<?> next;
    boolean accepting = true;
    long sequence;
    long submitted;
    long completed;
    long successful;
    long stoppedElapsedNanos = -1;
    long schedulingGeneration;

    Run(LoadCommand command, RateSchedule schedule, byte[] payload,
        MessagePublisher publisher, long startedAt) {
      this.command = command;
      this.schedule = schedule;
      this.payload = payload;
      this.publisher = publisher;
      this.startedAt = startedAt;
    }
  }

  private static ScheduledExecutorService newScheduler() {
    return Executors.newSingleThreadScheduledExecutor(action -> {
      Thread thread = new Thread(action, "open-loop-load");
      thread.setDaemon(true);
      return thread;
    });
  }

}
