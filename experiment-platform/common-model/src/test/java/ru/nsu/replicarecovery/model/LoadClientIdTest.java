package ru.nsu.replicarecovery.model;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

class LoadClientIdTest {
  @Test void keepsLegacyAutomaticIdAndMakesVersionTwoIdentityExplicit() {
    var load = new LoadSpec(LoadMode.CONSTANT, 1024,
        List.of(new LoadSegment(Duration.ofSeconds(10), 20)));
    assertThat(load.effectiveClientId(false)).isNull();
    assertThat(load.effectiveClientId(true)).isEqualTo("replica-recovery-v2");
    assertThat(new LoadSpec(load.mode(), 1024, load.schedule(), "experiment-writer")
        .effectiveClientId(true)).isEqualTo("experiment-writer");
  }

  @Test void rejectsBlankOrUnsafeClientIds() {
    for (String id : new String[] {"", " ", "writer\nother"}) {
      assertThatThrownBy(() -> new LoadSpec(LoadMode.CONSTANT, 1024, List.of(), id))
          .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("clientId");
    }
  }

  @Test void validatesExplicitLiveWriteDestinations() {
    var schedule = List.of(new LoadSegment(Duration.ofSeconds(10), 20));
    var routed = new LoadSpec(LoadMode.CONSTANT, 1024, schedule, null, "recovery-data", List.of(0, 3));
    assertThat(routed.targetPartitions()).containsExactly(0, 3);
    assertThat(routed.topic()).isEqualTo("recovery-data");
    for (List<Integer> ids : List.of(List.of(-1), List.of(1, 1), List.<Integer>of())) {
      assertThatThrownBy(() -> new LoadSpec(LoadMode.CONSTANT, 1024, schedule, null, "recovery-data", ids))
          .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("targetPartitions");
    }
  }
}
