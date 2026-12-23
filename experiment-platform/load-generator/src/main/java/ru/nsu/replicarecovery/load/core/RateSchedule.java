package ru.nsu.replicarecovery.load.core;

import java.math.BigInteger;
import java.time.Duration;
import java.util.List;
import java.util.ArrayList;
import ru.nsu.replicarecovery.model.LoadSegment;

/** All load modes arrive as segments; each segment occupies [start, end). */
public final class RateSchedule {
  private static final long NANOS_PER_SECOND = 1_000_000_000L;
  private static final BigInteger BILLION = BigInteger.valueOf(NANOS_PER_SECOND);
  private final List<LoadSegment> segments;
  private final long durationNanos;
  private final boolean deferred;
  private volatile Activation activation;

  private RateSchedule(List<LoadSegment> segments, boolean deferred) {
    if (segments == null || segments.isEmpty()) {
      throw new IllegalArgumentException("load schedule must not be empty");
    }
    this.segments = List.copyOf(segments);
    long total = 0;
    for (LoadSegment segment : segments) {
      if (segment.duration() == null || segment.duration().isNegative()
          || segment.duration().isZero()) {
        throw new IllegalArgumentException("segment duration must be positive");
      }
      if (segment.requestsPerSecond() <= 0 || segment.requestsPerSecond() > NANOS_PER_SECOND) {
        throw new IllegalArgumentException("requestsPerSecond must be in [1, 1000000000]");
      }
      try {
        total = Math.addExact(total, segment.duration().toNanos());
      } catch (ArithmeticException exception) {
        throw new IllegalArgumentException("schedule duration exceeds nanosecond range", exception);
      }
    }
    durationNanos = total;
    this.deferred = deferred;
    activation = deferred ? null : new Activation(null, 0, this.segments, total);
  }

  public static RateSchedule of(List<LoadSegment> segments) {
    return new RateSchedule(segments, false);
  }

  public static RateSchedule awaitingActivation(List<LoadSegment> segments) {
    return new RateSchedule(segments, true);
  }

  public synchronized long activate(String id, long elapsedNanos) {
    if (!deferred || id == null || id.isBlank() || elapsedNanos < 0) {
      throw new IllegalArgumentException("activation requires a deferred schedule, identity and non-negative source elapsed");
    }
    if (activation != null) {
      if (!id.equals(activation.id())) throw new IllegalStateException("load phases already activated by another ID");
      return activation.elapsedNanos();
    }
    long end;
    try { end = Math.addExact(elapsedNanos, durationNanos); }
    catch (ArithmeticException exception) { throw new IllegalArgumentException("activated schedule exceeds nanosecond range", exception); }
    List<LoadSegment> effective = new ArrayList<>();
    if (elapsedNanos > 0) effective.add(new LoadSegment(Duration.ofNanos(elapsedNanos), segments.get(0).requestsPerSecond()));
    effective.addAll(segments);
    activation = new Activation(id, elapsedNanos, List.copyOf(effective), end);
    return elapsedNanos;
  }

  public long targetRps(Duration elapsed) {
    if (elapsed.isNegative()) {
      throw new IllegalArgumentException("elapsed time must not be negative");
    }
    Activation active = activation;
    if (active == null) return segments.get(0).requestsPerSecond();
    for (LoadSegment segment : active.segments()) {
      if (elapsed.compareTo(segment.duration()) < 0) {
        return segment.requestsPerSecond();
      }
      elapsed = elapsed.minus(segment.duration());
    }
    return deferred ? segments.get(segments.size() - 1).requestsPerSecond() : 0;
  }

  public boolean isFinished(Duration elapsed) {
    return targetRps(elapsed) == 0;
  }

  public Duration duration() {
    Activation active = activation;
    return Duration.ofNanos(deferred ? Long.MAX_VALUE : active.durationNanos());
  }

  public Duration declaredDuration() {
    Activation active = activation;
    return Duration.ofNanos(active == null ? durationNanos : active.durationNanos());
  }

  // Emit at each whole request of integrated demand, starting with request 0.
  // Exact arithmetic carries fractional demand across segment boundaries.
  long deadlineNanos(long sequence) {
    if (sequence < 0) throw new IllegalArgumentException("request sequence must be non-negative");
    Activation active = activation;
    if (active == null) {
      return ceil(BigInteger.valueOf(sequence).multiply(BILLION), BigInteger.valueOf(segments.get(0).requestsPerSecond()));
    }
    long start = 0;
    BigInteger work = BigInteger.ZERO;
    BigInteger target = BigInteger.valueOf(sequence).multiply(BILLION);
    for (LoadSegment segment : active.segments()) {
      long duration = segment.duration().toNanos();
      BigInteger rate = BigInteger.valueOf(segment.requestsPerSecond());
      BigInteger endWork = work.add(BigInteger.valueOf(duration).multiply(rate));
      if (target.compareTo(endWork) < 0) {
        BigInteger[] offset = target.subtract(work).divideAndRemainder(rate);
        return start + offset[0].longValueExact() + (offset[1].signum() == 0 ? 0 : 1);
      }
      work = endWork;
      start += duration;
    }
    return deferred ? start + ceil(target.subtract(work), BigInteger.valueOf(segments.get(segments.size() - 1).requestsPerSecond()))
        : active.durationNanos();
  }

  long plannedCount(long elapsedNanos) {
    if (elapsedNanos < 0) throw new IllegalArgumentException("source elapsed must be non-negative");
    Activation active = activation;
    if (active == null) {
      return BigInteger.valueOf(elapsedNanos).multiply(BigInteger.valueOf(segments.get(0).requestsPerSecond()))
          .divide(BILLION).add(BigInteger.ONE).longValueExact();
    }
    BigInteger integrated = BigInteger.ZERO;
    BigInteger total = BigInteger.ZERO;
    long remaining = elapsedNanos;
    for (var segment : active.segments()) {
      long length = segment.duration().toNanos();
      BigInteger rate = BigInteger.valueOf(segment.requestsPerSecond());
      total = total.add(BigInteger.valueOf(length).multiply(rate));
      long observed = Math.min(remaining, length);
      integrated = integrated.add(BigInteger.valueOf(observed).multiply(rate));
      remaining -= observed;
    }
    if (deferred && remaining > 0) integrated = integrated.add(BigInteger.valueOf(remaining)
        .multiply(BigInteger.valueOf(segments.get(segments.size() - 1).requestsPerSecond())));
    BigInteger count = integrated.divide(BILLION).add(BigInteger.ONE);
    if (deferred) return count.longValueExact();
    BigInteger full = total.add(BILLION.subtract(BigInteger.ONE)).divide(BILLION);
    return count.min(full).longValueExact();
  }

  long plannedBefore(long elapsedNanos) {
    if (elapsedNanos < 0) throw new IllegalArgumentException("source elapsed must be non-negative");
    return elapsedNanos == 0 ? 0 : plannedCount(elapsedNanos - 1);
  }

  private static long ceil(BigInteger value, BigInteger divisor) {
    BigInteger[] parts = value.divideAndRemainder(divisor);
    return parts[0].add(parts[1].signum() == 0 ? BigInteger.ZERO : BigInteger.ONE).longValueExact();
  }

  private record Activation(String id, long elapsedNanos, List<LoadSegment> segments, long durationNanos) { }
}
