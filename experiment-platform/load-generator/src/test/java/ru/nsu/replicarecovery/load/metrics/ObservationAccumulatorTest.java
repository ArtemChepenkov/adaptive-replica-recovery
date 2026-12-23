package ru.nsu.replicarecovery.load.metrics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import ru.nsu.replicarecovery.load.core.OpenLoopLoadEngine;
import ru.nsu.replicarecovery.model.ControlSettingsSnapshot;
import ru.nsu.replicarecovery.model.ObservationSnapshotV2;
import ru.nsu.replicarecovery.model.RecoveryControlSpec;
import ru.nsu.replicarecovery.model.RecoverySpec;
import ru.nsu.replicarecovery.model.SloSpec;

class ObservationAccumulatorTest {
  private static final Instant START = Instant.parse("2026-11-29T00:00:00Z");

  @Test
  void tenThousandEpochsKeepOnlyBoundedTailsAndActivePendingRequests() {
    var harness = new Harness(100);
    harness.plan(0, 0);
    ObservationSnapshotV2 last = null;
    for (int epoch = 1; epoch <= 10_000; epoch++) {
      long elapsed = epoch * 2L;
      harness.record(epoch, elapsed - 1, elapsed - 1, elapsed, true);
      if (epoch % 3 == 0) harness.accumulator.captureBarrier(epoch, seconds(elapsed), START.plusSeconds(elapsed));
      last = harness.snapshot(elapsed);
    }
    assertThat(last.epochs()).hasSize(64);
    assertThat(last.postBarrierEpochs()).hasSizeLessThanOrEqualTo(64);
    assertThat(last.pending().count()).isEqualTo(1);
    assertThat(harness.accumulator.retainedBarrierCount()).isEqualTo(8);
    assertThat(harness.accumulator.retainedObservationCount()).isLessThanOrEqualTo(100);
    harness.pending.complete(0);
    assertThat(harness.snapshot(20_001).pending().count()).isZero();
  }

  @Test
  void publishesMeasuredClientDiagnosticsAndLeavesUnavailableValuesAbsent() {
    var harness = new Harness(100);
    assertThat(harness.snapshot(1).producerDiagnostics()).isEmpty();
    harness.accumulator.producerDiagnostics(java.util.Map.of("produce-throttle-time-avg", 12.5));
    assertThat(harness.snapshot(2).producerDiagnostics()).containsEntry("produce-throttle-time-avg", 12.5)
        .doesNotContainKey("buffer-available-bytes");
    assertThatThrownBy(() -> harness.accumulator.producerDiagnostics(java.util.Map.of("buffer-available-bytes", Double.NaN)))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void cohortUsesPlannedTimeRatherThanLateSubmissionOrCompletion() {
    var harness = new Harness(100);
    harness.now.set(seconds(10));
    harness.accumulator.captureBarrier(7, seconds(10), START.plusSeconds(10));
    harness.record(1, 5, 11, 12, true);
    harness.record(2, 10, 12, 13, true);
    harness.record(3, 11, 12, 14, true);
    var snapshot = harness.snapshot(14);
    assertThat(snapshot.slo().completed()).isEqualTo(3);
    assertThat(snapshot.postBarrierSlo().completed()).isEqualTo(1);
    assertThat(snapshot.barrier().actionGeneration()).isEqualTo(7);
    // Closed epochs use [start,end); the completion at exactly14 belongs to the next epoch.
    assertThat(snapshot.postBarrierEpochs()).singleElement()
        .satisfies(epoch -> assertThat(epoch.aggregates().completed()).isZero());
    assertThat(harness.snapshot(16).postBarrierEpochs().get(1).aggregates().completed()).isEqualTo(1);
  }

  @Test
  void captureIsIdempotentAndDoesNotCountAnOldGenerationAgain() {
    var harness = new Harness(100);
    var first = harness.accumulator.captureBarrier(7, seconds(1), START.plusSeconds(1));
    var repeated = harness.accumulator.captureBarrier(7, seconds(2), START.plusSeconds(2));
    assertThat(repeated).isEqualTo(first);
    assertThatThrownBy(() -> harness.accumulator.captureBarrier(6, seconds(3), START.plusSeconds(3)))
        .isInstanceOf(ObservationAccumulator.BarrierConflictException.class);
  }

  @Test
  void onlyClosedNonOverlappingEpochsArePublishedAndRepeatedReadIsNotNew() {
    var harness = new Harness(100);
    harness.record(1, 0, 0, 1, true);
    var atOne = harness.snapshot(1);
    assertThat(atOne.epochs()).isEmpty();
    var atTwo = harness.snapshot(2);
    assertThat(atTwo.epochs()).hasSize(1);
    assertThat(atTwo.epochs().get(0).startElapsedNanos()).isZero();
    assertThat(atTwo.epochs().get(0).endElapsedNanos()).isEqualTo(seconds(2));
    assertThat(harness.snapshot(2)).isSameAs(atTwo);
    assertThat(harness.snapshot(3).epochs()).hasSize(1);
    var atFour = harness.snapshot(4);
    assertThat(atFour.epochs()).hasSize(2);
    assertThat(atFour.epochs().get(1).startElapsedNanos()).isEqualTo(seconds(2));
    assertThat(atFour.snapshotSequence()).isGreaterThan(atOne.snapshotSequence());
  }

  @Test
  void pendingCrossingsAreSampledOnlyWhenAnEpochCloses() {
    var harness = new Harness(100);
    harness.plan(1, 0);
    harness.snapshot(2);
    harness.now.set(seconds(3));
    assertThat(harness.snapshot(3).pending().oldestAgeNanos()).isEqualTo(seconds(3));
    assertThat(harness.snapshot(4).epochs().get(1).newlyOverdue()).isEqualTo(1);
    assertThat(harness.snapshot(6).epochs().get(2).newlyOverdue()).isZero();
    harness.accumulator.captureBarrier(7, seconds(6), START.plusSeconds(6));
    assertThat(harness.snapshot(8).postBarrierEpochs().get(0).newlyOverdue()).isZero();
  }

  @Test
  void overflowIsBoundedAndRemainsVisibleUntilDroppedDataLeavesTheWindow() {
    var harness = new Harness(2);
    harness.record(1, 0, 0, 1, true);
    harness.record(2, 1, 1, 2, true);
    harness.record(3, 2, 2, 3, true);
    var overflow = harness.snapshot(3);
    assertThat(harness.accumulator.retainedObservationCount()).isEqualTo(2);
    assertThat(overflow.slo().completed()).isEqualTo(2);
    assertThat(overflow.rates().completed()).isEqualTo(3);
    assertThat(overflow.qualityFlags()).contains("OBSERVATION_BUFFER_OVERFLOW");
    assertThat(harness.snapshot(18).qualityFlags()).doesNotContain("OBSERVATION_BUFFER_OVERFLOW");
  }

  @Test
  void normalEpochAndBarrierRetentionDoesNotBecomeAnOverflow() {
    var harness = new Harness(100);
    for (int index = 1; index <= 100; index++) {
      harness.snapshot(index * 2L);
      harness.accumulator.captureBarrier(index, seconds(index * 2L), START.plusSeconds(index * 2L));
    }
    assertThat(harness.accumulator.retainedEpochCount()).isLessThanOrEqualTo(64);
    assertThat(harness.accumulator.retainedBarrierCount()).isLessThanOrEqualTo(8);
    assertThat(harness.snapshot(202).qualityFlags())
        .doesNotContain("OBSERVATION_BUFFER_OVERFLOW", "BARRIER_HISTORY_OVERFLOW", "EPOCH_HISTORY_GAP");
  }

  @Test
  void allErrorsAndEmptyEpochsKeepSuccessfulLatencyUnknown() {
    var harness = new Harness(100);
    harness.record(1, 0, 0, 1, false);
    var snapshot = harness.snapshot(2);
    assertThat(snapshot.slo().completed()).isEqualTo(1);
    assertThat(snapshot.slo().errors()).isEqualTo(1);
    assertThat(snapshot.slo().p99Ms()).isNull();
    assertThat(snapshot.epochs().get(0).aggregates().meanSuccessfulMs()).isNull();
    assertThat(snapshot.qualityFlags()).contains("INSUFFICIENT_OBSERVATIONS");
    assertThat(harness.snapshot(20).slo().p99Ms()).isNull();
  }

  @Test
  void localDrainUnknownIsNotAnObservedClientCompletionOrError() {
    var harness = new Harness(100);
    harness.plan(1, 0);
    harness.pending.complete(1);
    harness.now.set(seconds(2));
    harness.accumulator.record(new RequestObservation(START.plusSeconds(2), 1, 2_000_000,
        false, "DrainDeadlineExceeded", 1024, 0L, 0L, seconds(2), "session-1", "source-1",
        RequestObservation.Outcome.UNKNOWN));
    var snapshot = harness.snapshot(2);
    assertThat(snapshot.slo().completed()).isZero();
    assertThat(snapshot.slo().errors()).isZero();
    assertThat(snapshot.rates().completed()).isZero();
    assertThat(snapshot.rates().actuallySubmitted()).isEqualTo(1);
  }

  @Test
  void utcCorrectionDoesNotChangeTheElapsedWindow() {
    var harness = new Harness(100);
    harness.record(1, 0, 0, 1, true);
    assertThat(harness.snapshot(2).slo().completed()).isEqualTo(1);
    harness.now.set(seconds(20));
    var corrected = harness.accumulator.snapshot(seconds(20), START.minusSeconds(3600));
    assertThat(corrected.slo().completed()).isZero();
    assertThat(corrected.generatedAt()).isEqualTo(START.minusSeconds(3600));
  }

  @Test
  void grosslyLateCompletionIsKeptInTheGlobalWindowAndFlagEventuallyExpires() {
    var harness = new Harness(100);
    harness.snapshot(6);
    harness.record(1, 0, 0, 1, false);
    assertThat(harness.snapshot(7).slo().errors()).isEqualTo(1);
    assertThat(harness.snapshot(7).qualityFlags()).contains("LATE_OBSERVATIONS");
    assertThat(harness.snapshot(20).qualityFlags()).doesNotContain("LATE_OBSERVATIONS");
  }

  @Test
  void sourceHashMatchesTheIndependentProtocolFixture() {
    var snapshot = new Harness(100).snapshot(0);
    assertThat(snapshot.controlHash())
        .isEqualTo("9f07b50e6b5defd5e886e72e11927391979b6b33ad4e882f1643c7eebccdd586");
  }

  @Test
  void barrierPublicationDoesNotTurnStableOfferedRateIntoZero() {
    var harness = new Harness(100);
    harness.snapshot(0);
    harness.planned = 400;
    harness.submitted = 400;
    assertThat(harness.snapshot(2).rates().offeredRps()).isEqualTo(200);
    harness.now.set(seconds(2) + 1_000);
    harness.accumulator.captureBarrier(7, harness.now.get(), START.plusSeconds(2));
    var after = harness.accumulator.snapshot(harness.now.get(), START.plusSeconds(2));
    assertThat(after.rates().offeredRps()).isEqualTo(200);
    assertThat(after.rates().submittedRps()).isEqualTo(200);
  }

  @Test
  void expiredOutOfOrderObservationCannotEvictAStillValidCompletion() {
    var harness = new Harness(2);
    harness.record(1, 0, 0, 10, true);
    harness.record(2, 0, 0, 5, true);
    harness.snapshot(21);
    harness.record(3, 20, 20, 22, true);
    var after = harness.snapshot(22);
    assertThat(after.slo().completed()).isEqualTo(2);
    assertThat(after.qualityFlags()).doesNotContain("OBSERVATION_BUFFER_OVERFLOW");
  }

  static ControlSettingsSnapshot settings() {
    var control = RecoveryControlSpec.pilotDefaults(RecoveryControlSpec.Mode.COORDINATED);
    return new ControlSettingsSnapshot(new SloSpec(2500, .03, Duration.ofSeconds(90), 180000),
        new RecoverySpec("FIXED", false, false, 1, 1, 4, 1, 2, .7,
            Duration.ofSeconds(2), Duration.ofSeconds(15), Duration.ofSeconds(6), 1, .85, 2, 100,
            Duration.ofSeconds(4), 1, 1, 3, 3, 3, null, control));
  }

  private static long seconds(long value) {
    return Duration.ofSeconds(value).toNanos();
  }

  private static final class Harness {
    final AtomicLong now = new AtomicLong();
    final PendingRequestTracker pending = new PendingRequestTracker();
    final ObservationAccumulator accumulator;
    long planned;
    long submitted;
    long completed;
    long successful;

    Harness(int maxObservations) {
      accumulator = new ObservationAccumulator("session-1", "source-1", settings(), pending,
          () -> new OpenLoopLoadEngine.Counters(planned, submitted, completed, successful, now.get()),
          maxObservations);
    }

    void plan(long sequence, long plannedSeconds) {
      planned++;
      submitted++;
      pending.planned(sequence, seconds(plannedSeconds));
      pending.submitted(sequence, seconds(plannedSeconds));
    }

    void record(long sequence, long plannedSeconds, long submittedSeconds, long completedSeconds,
        boolean success) {
      planned++;
      submitted++;
      completed++;
      if (success) successful++;
      now.accumulateAndGet(seconds(completedSeconds), Math::max);
      accumulator.record(new RequestObservation(START.plusSeconds(completedSeconds), sequence,
          (completedSeconds - plannedSeconds) * 1_000_000L, success,
          success ? null : "TimeoutException", 1024, seconds(plannedSeconds), seconds(submittedSeconds),
          seconds(completedSeconds), "session-1", "source-1",
          success ? RequestObservation.Outcome.SUCCESS : RequestObservation.Outcome.ERROR));
    }

    ObservationSnapshotV2 snapshot(long elapsedSeconds) {
      now.set(seconds(elapsedSeconds));
      return accumulator.snapshot(now.get(), START.plusSeconds(elapsedSeconds));
    }
  }
}
