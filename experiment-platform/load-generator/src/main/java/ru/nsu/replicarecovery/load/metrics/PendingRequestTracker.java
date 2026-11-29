package ru.nsu.replicarecovery.load.metrics;

import java.util.HashMap;
import java.util.Map;

/** Active requests only; sampling consumes newly overdue crossings once per closed epoch. */
public final class PendingRequestTracker {
  private final Map<Long, Pending> requests = new HashMap<>();

  public synchronized void planned(long sequence, long plannedNanos) {
    if (sequence < 0 || plannedNanos < 0 || requests.containsKey(sequence)) {
      throw new IllegalArgumentException("sequence must be distinct and planned time non-negative");
    }
    requests.put(sequence, new Pending(plannedNanos));
  }

  public synchronized void submitted(long sequence, long submittedNanos) {
    Pending request = requests.get(sequence);
    if (request == null || submittedNanos < request.plannedNanos || request.submitted) {
      throw new IllegalArgumentException("submission requires an unsubmitted pending request and a valid planned time");
    }
    request.submitted = true;
  }

  public synchronized void complete(long sequence) {
    requests.remove(sequence);
  }

  /** Read-only status sampling; never consumes a crossing needed by a later epoch. */
  public synchronized Sample peek(long nowNanos) {
    if (nowNanos < 0) throw new IllegalArgumentException("sample time must be non-negative");
    Long oldest = null;
    for (Pending request : requests.values()) {
      long age = Math.max(0, nowNanos - request.plannedNanos);
      if (oldest == null || age > oldest) oldest = age;
    }
    return new Sample(requests.size(), oldest, 0);
  }

  /**
   * Count and oldest age cover all pending requests. Newly-overdue covers only requests
   * planned strictly after the supplied barrier; -1 means no barrier and includes time zero.
   * A crossing is consumed even when excluded by the barrier, so moving the barrier cannot
   * make an old crossing new. This mutating sample belongs to epoch closure, not HTTP GET.
   */
  public synchronized Sample sample(long nowNanos, long plannedAfterNanos, long targetAgeNanos) {
    if (nowNanos < 0 || plannedAfterNanos < -1 || targetAgeNanos <= 0) {
      throw new IllegalArgumentException("sample requires non-negative time, barrier >= -1 and a positive target age");
    }
    Long oldest = null;
    long newlyOverdue = 0;
    for (Pending request : requests.values()) {
      long age = Math.max(0, nowNanos - request.plannedNanos);
      if (oldest == null || age > oldest) oldest = age;
      if (!request.crossed && age > targetAgeNanos) {
        request.crossed = true;
        if (request.plannedNanos > plannedAfterNanos) newlyOverdue++;
      }
    }
    return new Sample(requests.size(), oldest, newlyOverdue);
  }

  public record Sample(long count, Long oldestAgeNanos, long newlyOverdue) { }

  private static final class Pending {
    final long plannedNanos;
    boolean submitted;
    boolean crossed;

    Pending(long plannedNanos) {
      this.plannedNanos = plannedNanos;
    }
  }
}
