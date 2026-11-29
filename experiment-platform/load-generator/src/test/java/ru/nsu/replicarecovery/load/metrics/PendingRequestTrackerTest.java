package ru.nsu.replicarecovery.load.metrics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class PendingRequestTrackerTest {
  @Test
  void pendingCrossingDoesNotNeedCompletionOrRepeat() {
    var tracker = new PendingRequestTracker();
    tracker.planned(1, 1_000_000_000L);
    tracker.submitted(1, 1_100_000_000L);
    assertThat(tracker.sample(4_000_000_000L, 0, 2_500_000_000L).newlyOverdue()).isEqualTo(1);
    assertThat(tracker.sample(5_000_000_000L, 0, 2_500_000_000L).newlyOverdue()).isZero();
    tracker.complete(1);
    assertThat(tracker.sample(6_000_000_000L, 0, 2_500_000_000L).count()).isZero();
  }

  @Test
  void noBarrierSentinelIncludesTheFirstRequestPlannedAtZero() {
    var tracker = new PendingRequestTracker();
    tracker.planned(0, 0);
    assertThat(tracker.sample(3_000_000_000L, -1, 2_500_000_000L).newlyOverdue()).isEqualTo(1);
    assertThatThrownBy(() -> tracker.sample(3_000_000_000L, -2, 2_500_000_000L))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void peekingAtPendingMetricsDoesNotConsumeTheNextEpochCrossing() {
    var tracker = new PendingRequestTracker();
    tracker.planned(0, 0);
    var peek = tracker.peek(3_000_000_000L);
    assertThat(peek.count()).isEqualTo(1);
    assertThat(peek.oldestAgeNanos()).isEqualTo(3_000_000_000L);
    assertThat(peek.newlyOverdue()).isZero();
    assertThat(tracker.sample(3_000_000_000L, -1, 2_500_000_000L).newlyOverdue()).isEqualTo(1);
  }

  @Test
  void simultaneousSamplesConsumeACrossingExactlyOnce() {
    var tracker = new PendingRequestTracker();
    tracker.planned(0, 0);
    var first = java.util.concurrent.CompletableFuture.supplyAsync(
        () -> tracker.sample(3_000_000_000L, -1, 2_500_000_000L).newlyOverdue());
    var second = java.util.concurrent.CompletableFuture.supplyAsync(
        () -> tracker.sample(3_000_000_000L, -1, 2_500_000_000L).newlyOverdue());
    assertThat(first.join() + second.join()).isEqualTo(1);
    tracker.complete(0);
    assertThat(tracker.peek(3_000_000_000L).count()).isZero();
  }

  @Test
  void lateSubmissionDoesNotMoveAnOldRequestPastTheBarrier() {
    var tracker = new PendingRequestTracker();
    tracker.planned(1, 1_000_000_000L);
    tracker.submitted(1, 10_000_000_000L);
    var sample = tracker.sample(11_000_000_000L, 5_000_000_000L, 2_500_000_000L);
    assertThat(sample.count()).isEqualTo(1);
    assertThat(sample.oldestAgeNanos()).isEqualTo(10_000_000_000L);
    assertThat(sample.newlyOverdue()).isZero();
  }

  @Test
  void aNewBarrierDoesNotRecountAnOldCrossing() {
    var tracker = new PendingRequestTracker();
    tracker.planned(1, 1_000_000_000L);
    assertThat(tracker.sample(4_000_000_000L, 0, 2_500_000_000L).newlyOverdue()).isEqualTo(1);
    assertThat(tracker.sample(7_000_000_000L, 5_000_000_000L, 2_500_000_000L).newlyOverdue()).isZero();
    tracker.planned(2, 6_000_000_000L);
    assertThat(tracker.sample(9_000_000_000L, 5_000_000_000L, 2_500_000_000L).newlyOverdue()).isEqualTo(1);
  }

  @Test
  void sampleCountsAllPendingButOnlyNewCrossingsStrictlyAfterBarrier() {
    var tracker = new PendingRequestTracker();
    tracker.planned(1, 5_000_000_000L);
    tracker.planned(2, 6_000_000_000L);
    var sample = tracker.sample(9_000_000_000L, 5_000_000_000L, 2_500_000_000L);
    assertThat(sample.count()).isEqualTo(2);
    assertThat(sample.newlyOverdue()).isEqualTo(1);
    tracker.complete(1);
    tracker.complete(2);
    tracker.complete(2);
    assertThat(tracker.sample(10_000_000_000L, 5_000_000_000L, 2_500_000_000L).oldestAgeNanos()).isNull();
  }

  @Test
  void rejectsInvalidTimesAndDuplicatePendingIds() {
    var tracker = new PendingRequestTracker();
    tracker.planned(1, 10);
    assertThatThrownBy(() -> tracker.planned(1, 10)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> tracker.submitted(1, 9)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> tracker.sample(20, -1, 0)).isInstanceOf(IllegalArgumentException.class);
  }
}
