package ru.nsu.replicarecovery.runner.lab;

import java.util.List;
import java.time.Clock;
import java.time.Instant;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import ru.nsu.replicarecovery.model.ResourceProfileChange;

/** The experiment worker applies predefined changes; no background mutator survives cleanup. */
public final class ResourceProfileScheduler {
  private final List<ResourceProfileChange> changes;
  private final Consumer<String> apply;
  private final LongSupplier nanos;
  private boolean started;
  private boolean cancelled;
  private long startedAt;
  private int next;
  private final Clock utc;
  private final Consumer<Application> applied;

  public ResourceProfileScheduler(List<ResourceProfileChange> changes, Consumer<String> apply, LongSupplier nanos) {
    this(changes, apply, nanos, Clock.systemUTC(), event -> { });
  }

  public ResourceProfileScheduler(List<ResourceProfileChange> changes, Consumer<String> apply, LongSupplier nanos,
      Clock utc, Consumer<Application> applied) {
    if (changes == null || apply == null || nanos == null) throw new IllegalArgumentException("schedule arguments required");
    long previous = 0;
    for (var change : changes) {
      if (change == null || change.at() == null || change.at().isNegative() || change.profile() == null
          || !change.profile().matches("[a-z0-9][a-z0-9-]{0,63}")) throw new IllegalArgumentException("invalid profile schedule");
      long offset;
      try { offset = change.at().toNanos(); }
      catch (ArithmeticException exception) { throw new IllegalArgumentException("profile schedule exceeds nanosecond range", exception); }
      if (offset < previous) throw new IllegalArgumentException("profile schedule must be ordered");
      previous = offset;
    }
    this.changes = List.copyOf(changes); this.apply = apply; this.nanos = nanos;
    this.utc = java.util.Objects.requireNonNull(utc);
    this.applied = java.util.Objects.requireNonNull(applied);
  }
  public void start() {
    if (started || cancelled) throw new IllegalStateException("profile schedule cannot be restarted");
    startedAt = nanos.getAsLong(); started = true;
  }
  public void tick() {
    if (!started || cancelled) return;
    long elapsed = nanos.getAsLong() - startedAt;
    if (elapsed < 0) throw new IllegalStateException("monotonic clock moved backwards");
    while (next < changes.size() && changes.get(next).at().toNanos() <= elapsed) {
      var change = changes.get(next++);
      long requestedElapsed = nanos.getAsLong() - startedAt;
      Instant requestedAt = utc.instant();
      try {
        apply.accept(change.profile());
        applied.accept(new Application(change.profile(), change.at().toNanos(), requestedElapsed,
            nanos.getAsLong() - startedAt, requestedAt, utc.instant(), true));
      } catch (RuntimeException exception) {
        cancelled = true;
        applied.accept(new Application(change.profile(), change.at().toNanos(), requestedElapsed, null, requestedAt, null, false));
        throw exception;
      }
    }
  }
  public void cancel() { cancelled = true; }
  public record Application(String profile, long plannedOffsetNanos, long requestedElapsedNanos,
                             Long actuallyAppliedElapsedNanos, Instant requestedAt, Instant actuallyAppliedAt, boolean success) { }
}
