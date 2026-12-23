package ru.nsu.replicarecovery.runner.lifecycle;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.function.LongSupplier;

/** Runner-local measurement bounds. UTC is retained for correlation, never used as a duration clock. */
public final class MeasurementTimeline {
  private final Duration horizon;
  private final long horizonNanos;
  private final LongSupplier nanos;
  private final Clock utc;
  private final long origin;
  private long lastElapsed;
  private Mark faultConfirmed;
  private Mark recoveryStarted;
  private Mark recoveryAccepted;
  private Mark firstObservedActive;
  private Mark recoveryFinished;
  private Mark controlPhasesActivated;
  private Mark measurementStopped;

  public MeasurementTimeline(Duration horizon, LongSupplier nanos, Clock utc) {
    if (horizon == null || horizon.isZero() || horizon.isNegative()) {
      throw new IllegalArgumentException("measurement horizon must be positive");
    }
    try {
      horizonNanos = horizon.toNanos();
    } catch (ArithmeticException exception) {
      throw new IllegalArgumentException("measurement horizon must fit in monotonic nanoseconds", exception);
    }
    this.horizon = horizon;
    this.nanos = Objects.requireNonNull(nanos);
    this.utc = Objects.requireNonNull(utc);
    origin = nanos.getAsLong();
  }

  public synchronized void faultConfirmed() {
    if (faultConfirmed == null) {
      Mark captured = mark();
      try {
        Math.addExact(captured.elapsedNanos(), horizonNanos);
      } catch (ArithmeticException exception) {
        throw new IllegalArgumentException("fault plus horizon exceeds the monotonic range", exception);
      }
      faultConfirmed = captured;
    }
  }

  /** Operation-request/phase anchor, not evidence of copying or acknowledgement. */
  public synchronized void recoveryStarted() {
    requireFault();
    if (controlPhasesActivated != null) {
      throw new IllegalStateException("a no-recovery control cannot acquire a recovery-start marker");
    }
    if (recoveryStarted == null) recoveryStarted = mark();
  }

  public synchronized void recoveryAccepted() {
    if (recoveryStarted == null) throw new IllegalStateException("recovery acceptance requires a request");
    if (recoveryAccepted == null) recoveryAccepted = mark();
  }

  /** First observed active operation/movement, whose observation time is independent of request acceptance. */
  public synchronized void firstObservedActive() {
    if (recoveryStarted == null) throw new IllegalStateException("active recovery requires a request");
    if (firstObservedActive == null) firstObservedActive = mark();
  }

  public synchronized void recoveryFinished() {
    requireFault();
    if (controlPhasesActivated != null) {
      throw new IllegalStateException("a no-recovery control cannot acquire a recovery-finish marker");
    }
    if (recoveryFinished == null) recoveryFinished = mark();
  }

  public synchronized void controlPhasesActivated() {
    requireFault();
    if (recoveryStarted != null || recoveryFinished != null) {
      throw new IllegalStateException("recovery and no-recovery control phase anchors are mutually exclusive");
    }
    if (controlPhasesActivated == null) controlPhasesActivated = mark();
  }

  /** Freeze actual coverage before drain/cleanup; an early failure never fills the missing tail. */
  public synchronized void measurementStopped() {
    if (measurementStopped == null) measurementStopped = mark();
  }

  public synchronized boolean horizonReached() {
    return faultConfirmed != null && elapsed() - faultConfirmed.elapsedNanos() >= horizonNanos;
  }

  public synchronized Snapshot snapshot() {
    return new Snapshot(horizon, faultConfirmed, recoveryStarted, recoveryAccepted, firstObservedActive, recoveryFinished,
        controlPhasesActivated, measurementStopped, mark());
  }

  private Mark mark() {
    long elapsed = elapsed();
    return new Mark(utc.instant(), elapsed);
  }

  private long elapsed() {
    long elapsed = nanos.getAsLong() - origin;
    if (elapsed < lastElapsed) throw new IllegalStateException("measurement monotonic clock moved backwards");
    lastElapsed = elapsed;
    return elapsed;
  }

  private void requireFault() {
    if (faultConfirmed == null) throw new IllegalStateException("measurement requires confirmed fault first");
  }

  public record Mark(Instant utc, long elapsedNanos) {
    public Mark {
      Objects.requireNonNull(utc);
      if (elapsedNanos < 0) throw new IllegalArgumentException("elapsed time must be non-negative");
    }
  }

  public record Snapshot(Duration horizon, Mark faultConfirmed, Mark recoveryStarted, Mark recoveryAccepted,
                         Mark firstObservedActive, Mark recoveryFinished, Mark controlPhasesActivated,
                         Mark measurementStopped, Mark observedNow) {
    public Long plannedHorizonEndElapsedNanos() {
      return faultConfirmed == null ? null : Math.addExact(faultConfirmed.elapsedNanos(), horizon.toNanos());
    }

    /** Duration observed by lifecycle, not a claim that individual metric samples cover that duration. */
    public Duration coveredDuration() {
      if (faultConfirmed == null) return Duration.ZERO;
      Mark through = measurementStopped == null ? observedNow : measurementStopped;
      return Duration.ofNanos(Math.min(horizon.toNanos(), Math.max(0, through.elapsedNanos() - faultConfirmed.elapsedNanos())));
    }

    public Duration missingDuration() {
      return horizon.minus(coveredDuration());
    }
  }
}
