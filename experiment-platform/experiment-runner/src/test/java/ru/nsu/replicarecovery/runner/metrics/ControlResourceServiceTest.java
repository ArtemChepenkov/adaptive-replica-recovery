package ru.nsu.replicarecovery.runner.metrics;

import static org.assertj.core.api.Assertions.*;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ControlResourceServiceTest {
  private final ControlResourceService resources = new ControlResourceService();
  private final Instant now = Instant.parse("2026-11-29T00:00:20Z");

  @Test void unknownCapacityStaysUnknownAndRepeatedReadsDoNotPublishNewSamples() {
    resources.bindSession("load-1");
    resources.publish(snapshot(now), "load-1", Map.of(1, Map.of("CPU", 2.0)));
    var first = resources.latest();
    assertThat(first.complete()).isFalse();
    assertThat(first.samples()).allSatisfy(sample -> {
      assertThat(sample.capacity()).isNull();
      assertThat(sample.ratio()).isNull();
      assertThat(sample.capacityVerified()).isFalse();
    });
    resources.publish(snapshot(now), "load-1", Map.of());
    resources.publish(snapshot(now.plusSeconds(1)), "foreign-session", Map.of());
    assertThat(resources.latest()).isSameAs(first);
    resources.bindSession("load-2");
    assertThat(resources.latest()).isNull();
  }

  @Test void usesCoresAndCalibratedBytesPerSecondWithExplicitEvidence() {
    resources.bindSession("load-1");
    resources.bindVerifiedCapacities("load-1", Map.of(1, Map.of(
        "CPU", new ControlResourceService.VerifiedCapacity(2, "CPU_QUOTA", "effective-profile.json:cpu"),
        "NETWORK", new ControlResourceService.VerifiedCapacity(1000, "CALIBRATION:NETWORK:profile-1", "calibration.json"),
        "DISK", new ControlResourceService.VerifiedCapacity(2000, "CALIBRATION:DISK:profile-1", "calibration.json"))));
    resources.publish(snapshot(now));
    assertThat(resources.latest().complete()).isTrue();
    assertThat(resources.latest().samples()).extracting(ControlResourceService.ResourceSample::ratio)
        .containsExactly(.75, .5, .25);
    assertThat(resources.latest().samples().get(0).usage()).isEqualTo(1.5);
    resources.bindSession("load-2");
    resources.publish(snapshot(now.plusSeconds(1)));
    assertThat(resources.latest().samples()).allSatisfy(sample -> assertThat(sample.capacity()).isNull());
  }

  private MonitoringSnapshot snapshot(Instant at) {
    return new MonitoringSnapshot(at, true, Map.of(1, 150.0), Map.of(1, 1024.0),
        Map.of(1, 500.0), Map.of(1, 500.0), 0.0, 1.0, "ACTIVE", List.of());
  }
}
