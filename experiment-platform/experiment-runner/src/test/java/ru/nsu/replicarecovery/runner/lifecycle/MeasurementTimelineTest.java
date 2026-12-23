package ru.nsu.replicarecovery.runner.lifecycle;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class MeasurementTimelineTest {
  private final AtomicLong nano = new AtomicLong();
  private final MutableClock utc = new MutableClock();

  @Test
  void recoveryFinishDoesNotShortenHorizon() {
    var timeline = timeline();
    timeline.faultConfirmed();
    nano.set(Duration.ofSeconds(60).toNanos());
    timeline.recoveryFinished();
    assertThat(timeline.horizonReached()).isFalse();
    nano.set(Duration.ofSeconds(90).toNanos());
    assertThat(timeline.horizonReached()).isFalse();
    assertThat(timeline.snapshot().coveredDuration()).isEqualTo(Duration.ofSeconds(90));
    nano.set(Duration.ofSeconds(120).toNanos());
    assertThat(timeline.horizonReached()).isTrue();
  }

  @Test
  void actualFailureCoverageIsFrozenBeforeCleanupAndNeverFillsTheMissingTail() {
    var timeline = timeline();
    timeline.faultConfirmed();
    nano.set(Duration.ofSeconds(40).toNanos());
    timeline.measurementStopped();
    nano.set(Duration.ofSeconds(200).toNanos());
    assertThat(timeline.snapshot().coveredDuration()).isEqualTo(Duration.ofSeconds(40));
    assertThat(timeline.snapshot().missingDuration()).isEqualTo(Duration.ofSeconds(80));
  }

  @Test
  void horizonStartsAtFaultConfirmationRatherThanConstructionOrRecoveryRequest() {
    var timeline = timeline();
    nano.set(Duration.ofSeconds(30).toNanos());
    assertThat(timeline.horizonReached()).isFalse();
    timeline.faultConfirmed();
    nano.set(Duration.ofSeconds(50).toNanos());
    timeline.recoveryStarted();
    nano.set(Duration.ofSeconds(149).toNanos());
    assertThat(timeline.horizonReached()).isFalse();
    nano.set(Duration.ofSeconds(150).toNanos());
    assertThat(timeline.horizonReached()).isTrue();
    assertThat(timeline.snapshot().plannedHorizonEndElapsedNanos()).isEqualTo(Duration.ofSeconds(150).toNanos());
  }

  @Test
  void observedUtcRollbackIsPreservedAndDoesNotChangeMonotonicDurations() {
    var timeline = timeline();
    timeline.faultConfirmed();
    Instant faultUtc = utc.instant();
    utc.value = faultUtc.minusSeconds(3600);
    nano.set(Duration.ofSeconds(10).toNanos());
    timeline.recoveryStarted();
    assertThat(timeline.snapshot().recoveryStarted().utc()).isBefore(faultUtc);
    utc.value = faultUtc.plusSeconds(7200);
    nano.set(Duration.ofSeconds(120).toNanos());
    timeline.measurementStopped();
    assertThat(timeline.snapshot().coveredDuration()).isEqualTo(Duration.ofSeconds(120));
    assertThat(timeline.snapshot().measurementStopped().utc()).isEqualTo(faultUtc.plusSeconds(7200));
  }

  @Test
  void noRecoveryControlHasItsOwnPhaseAnchorAndNoInventedRecoveryTiming() {
    var timeline = timeline();
    timeline.faultConfirmed();
    nano.set(1_000_000_000L);
    timeline.controlPhasesActivated();
    assertThat(timeline.snapshot().controlPhasesActivated()).isNotNull();
    assertThat(timeline.snapshot().recoveryStarted()).isNull();
    assertThat(timeline.snapshot().recoveryAccepted()).isNull();
    assertThat(timeline.snapshot().recoveryFinished()).isNull();
    assertThatThrownBy(timeline::recoveryStarted).isInstanceOf(IllegalStateException.class);
  }

  @Test
  void duplicateMarkersAreIdempotentAndAcknowledgementIsNotCopying() {
    var timeline = timeline();
    timeline.faultConfirmed();
    timeline.recoveryStarted();
    nano.set(1_000_000_000L);
    timeline.recoveryStarted();
    timeline.recoveryAccepted();
    assertThat(timeline.snapshot().recoveryStarted().elapsedNanos()).isZero();
    assertThat(timeline.snapshot().recoveryAccepted().elapsedNanos()).isEqualTo(1_000_000_000L);
    assertThat(timeline.snapshot().firstObservedActive()).isNull();
    nano.set(2_000_000_000L);
    timeline.firstObservedActive();
    assertThat(timeline.snapshot().firstObservedActive().elapsedNanos()).isEqualTo(2_000_000_000L);
  }

  @Test
  void invalidIntervalsAndMonotonicRegressionsAreRejected() {
    assertThatThrownBy(() -> new MeasurementTimeline(Duration.ZERO, nano::get, utc)).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new MeasurementTimeline(Duration.ofSeconds(Long.MAX_VALUE), nano::get, utc))
        .isInstanceOf(IllegalArgumentException.class);
    var timeline = timeline();
    assertThatThrownBy(timeline::recoveryStarted).isInstanceOf(IllegalStateException.class);
    nano.set(10);
    timeline.faultConfirmed();
    nano.set(9);
    assertThatThrownBy(timeline::snapshot).isInstanceOf(IllegalStateException.class);
  }

  private MeasurementTimeline timeline() {
    return new MeasurementTimeline(Duration.ofSeconds(120), nano::get, utc);
  }

  private static final class MutableClock extends Clock {
    private Instant value = Instant.parse("2026-11-30T00:00:00Z");
    @Override public ZoneId getZone() { return ZoneOffset.UTC; }
    @Override public Clock withZone(ZoneId zone) { return this; }
    @Override public Instant instant() { return value; }
  }
}
