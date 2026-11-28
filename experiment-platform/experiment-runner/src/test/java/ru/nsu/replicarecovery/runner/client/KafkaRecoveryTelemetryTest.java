package ru.nsu.replicarecovery.runner.client;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.*;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigsResult;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.DescribeConfigsResult;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.junit.jupiter.api.Test;
import ru.nsu.replicarecovery.runner.config.ExperimentSpecLoader;

class KafkaRecoveryTelemetryTest {
  private static final ConfigResource TOPIC = new ConfigResource(ConfigResource.Type.TOPIC, "recovering");
  private static final String LEADER = "leader.replication.throttled.replicas";
  private static final String FOLLOWER = "follower.replication.throttled.replicas";

  @Test
  void restoresOriginalTopicThrottlesAndLeavesExcludedTopicsAndOtherSettingsAlone() {
    Admin admin = mock(Admin.class);
    stubTopics(admin);
    var before = configs("0:9", null);
    var during = configs("0:9,0:1", "0:2");
    when(admin.describeConfigs(anyCollection())).thenReturn(before, during, before);
    AlterConfigsResult altered = mock(AlterConfigsResult.class);
    when(altered.all()).thenReturn(KafkaFuture.completedFuture(null));
    when(admin.incrementalAlterConfigs(anyMap())).thenAnswer(invocation -> {
      Map<ConfigResource, Collection<AlterConfigOp>> changes = invocation.getArgument(0);
      assertThat(changes).containsOnlyKeys(TOPIC);
      assertThat(changes.get(TOPIC)).anySatisfy(operation -> {
        assertThat(operation.configEntry().name()).isEqualTo(LEADER);
        assertThat(operation.configEntry().value()).isEqualTo("0:9");
        assertThat(operation.opType()).isEqualTo(AlterConfigOp.OpType.SET);
      }).anySatisfy(operation -> {
        assertThat(operation.configEntry().name()).isEqualTo(FOLLOWER);
        assertThat(operation.opType()).isEqualTo(AlterConfigOp.OpType.DELETE);
      }).hasSize(2);
      return altered;
    });
    var telemetry = new KafkaRecoveryTelemetry(admin);
    var recovery = new ExperimentSpecLoader().load(HttpClientsTest.yaml().replace(
        "maxThrottleMiBps: 100}", "maxThrottleMiBps: 100, execution: {excludedTopics: '^excluded$'}}")).recovery();

    telemetry.captureThrottleSettings(recovery);
    assertThatThrownBy(() -> telemetry.captureThrottleSettings(recovery)).isInstanceOf(IllegalStateException.class);
    telemetry.restoreThrottleSettings();
    assertThat(telemetry.hasPendingThrottleSettings()).isFalse();
    telemetry.restoreThrottleSettings();
    verify(admin, times(1)).incrementalAlterConfigs(anyMap());
    verify(admin, times(3)).describeConfigs(argThat(topics -> topics.size() == 1 && topics.contains(TOPIC)));
  }

  @Test
  void waitsForTopicThrottleChangesToBecomeVisibleWithoutRepeatingTheMutation() {
    Admin admin = mock(Admin.class);
    stubTopics(admin);
    var before = configs(null, null);
    var during = configs("0:1", "0:2");
    when(admin.describeConfigs(anyCollection())).thenReturn(before, during, during, during, before);
    AlterConfigsResult altered = mock(AlterConfigsResult.class);
    when(altered.all()).thenReturn(KafkaFuture.completedFuture(null));
    when(admin.incrementalAlterConfigs(anyMap())).thenReturn(altered);
    var telemetry = new KafkaRecoveryTelemetry(admin);
    var recovery = new ExperimentSpecLoader().load(HttpClientsTest.yaml().replace(
        "maxThrottleMiBps: 100}", "maxThrottleMiBps: 100, execution: {excludedTopics: '^excluded$'}}")).recovery();
    telemetry.captureThrottleSettings(recovery);

    telemetry.restoreThrottleSettings();

    assertThat(telemetry.hasPendingThrottleSettings()).isFalse();
    verify(admin, times(1)).incrementalAlterConfigs(anyMap());
    verify(admin, times(5)).describeConfigs(anyCollection());
  }

  @Test
  void failedReadbackRetainsOriginalSettingsForCleanupRetry() {
    Admin admin = mock(Admin.class);
    stubTopics(admin);
    var before = configs(null, null);
    var during = configs("0:1", "0:2");
    when(admin.describeConfigs(anyCollection())).thenReturn(before, during);
    AlterConfigsResult altered = mock(AlterConfigsResult.class);
    when(altered.all()).thenReturn(KafkaFuture.completedFuture(null));
    when(admin.incrementalAlterConfigs(anyMap())).thenReturn(altered);
    var telemetry = new KafkaRecoveryTelemetry(admin);
    var recovery = new ExperimentSpecLoader().load(HttpClientsTest.yaml().replace(
        "maxThrottleMiBps: 100}", "maxThrottleMiBps: 100, execution: {excludedTopics: '^excluded$'}}")).recovery();
    telemetry.captureThrottleSettings(recovery);

    org.junit.jupiter.api.Assertions.assertTimeoutPreemptively(java.time.Duration.ofSeconds(5), () ->
        assertThatThrownBy(telemetry::restoreThrottleSettings).isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("not restored"));
    assertThat(telemetry.hasPendingThrottleSettings()).isTrue();
    verify(admin, times(1)).incrementalAlterConfigs(anyMap());
    when(admin.describeConfigs(anyCollection())).thenReturn(during, before);
    telemetry.restoreThrottleSettings();
    assertThat(telemetry.hasPendingThrottleSettings()).isFalse();
    verify(admin, times(2)).incrementalAlterConfigs(anyMap());
  }

  @Test
  void interruptedVerificationKeepsOriginalSettingsAndPreservesInterrupt() {
    Admin admin = mock(Admin.class);
    stubTopics(admin);
    var before = configs(null, null);
    var during = configs("0:1", "0:2");
    when(admin.describeConfigs(anyCollection())).thenReturn(before, during);
    AlterConfigsResult altered = mock(AlterConfigsResult.class);
    when(altered.all()).thenReturn(KafkaFuture.completedFuture(null));
    when(admin.incrementalAlterConfigs(anyMap())).thenReturn(altered);
    var telemetry = new KafkaRecoveryTelemetry(admin);
    var recovery = new ExperimentSpecLoader().load(HttpClientsTest.yaml().replace(
        "maxThrottleMiBps: 100}", "maxThrottleMiBps: 100, execution: {excludedTopics: '^excluded$'}}")).recovery();
    telemetry.captureThrottleSettings(recovery);
    try {
      Thread.currentThread().interrupt();
      assertThatThrownBy(telemetry::restoreThrottleSettings).isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("interrupted");
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
      assertThat(telemetry.hasPendingThrottleSettings()).isTrue();
    } finally {
      Thread.interrupted();
    }
  }

  private static void stubTopics(Admin admin) {
    ListTopicsResult topics = mock(ListTopicsResult.class);
    when(topics.names()).thenReturn(KafkaFuture.completedFuture(Set.of("recovering", "excluded")));
    when(admin.listTopics(any(ListTopicsOptions.class))).thenReturn(topics);
  }

  private static DescribeConfigsResult configs(String leader, String follower) {
    ConfigEntry first = entry(LEADER, leader);
    ConfigEntry second = entry(FOLLOWER, follower);
    Config config = new Config(List.of(first, second));
    DescribeConfigsResult result = mock(DescribeConfigsResult.class);
    when(result.all()).thenReturn(KafkaFuture.completedFuture(Map.of(TOPIC, config)));
    return result;
  }

  private static ConfigEntry entry(String name, String value) {
    ConfigEntry entry = mock(ConfigEntry.class);
    when(entry.name()).thenReturn(name);
    when(entry.value()).thenReturn(value);
    when(entry.source()).thenReturn(value == null ? ConfigEntry.ConfigSource.DEFAULT_CONFIG
        : ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG);
    return entry;
  }

  @Test
  void countsOnlyLiveReplicasAndRequiresIndependentRacks() {
    Node a = new Node(1, "broker-1", 9092, "a");
    Node sameRack = new Node(4, "broker-4", 9092, "a");
    Node b = new Node(2, "broker-2", 9092, "b");
    Node c = new Node(3, "broker-3", 9092, "c");
    var live = List.of(a, sameRack, b);
    var replicas = List.of(a, sameRack, b, c);
    var before = new TopicDescription("recovering", false,
        List.of(new TopicPartitionInfo(0, a, replicas, List.of(a, sameRack, c))));

    assertThat(KafkaRecoveryTelemetry.summarize(live, List.of(before), HttpClientsTest.spec().recovery()))
        .isEqualTo(new KafkaRecoveryTelemetry.RiskObservation(1, false));

    var after = new TopicDescription("recovering", false,
        List.of(new TopicPartitionInfo(0, a, replicas, List.of(a, sameRack, b, c))));
    assertThat(KafkaRecoveryTelemetry.summarize(replicas, List.of(after), HttpClientsTest.spec().recovery()))
        .isEqualTo(new KafkaRecoveryTelemetry.RiskObservation(0, true));
  }

  @Test
  void absentRackDoesNotFabricateHealthyTelemetry() {
    Node withoutRack = new Node(1, "broker-1", 9092);
    var replicas = List.of(withoutRack);
    var topic = new TopicDescription("recovering", false,
        List.of(new TopicPartitionInfo(0, withoutRack, replicas, replicas)));

    assertThat(KafkaRecoveryTelemetry.summarize(replicas, List.of(topic), HttpClientsTest.spec().recovery())).isNull();
  }
}
