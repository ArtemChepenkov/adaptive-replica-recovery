package ru.nsu.replicarecovery.runner.client;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.config.ConfigResource;
import ru.nsu.replicarecovery.model.RecoverySpec;

/** Reads observed replica risk and preserves the topic throttle settings used by one recovery operation. */
final class KafkaRecoveryTelemetry implements AutoCloseable {
  private static final int TIMEOUT_MS = 3000;
  private static final List<String> TOPIC_THROTTLES = List.of(
      "leader.replication.throttled.replicas", "follower.replication.throttled.replicas");
  private final Admin admin;
  private Map<ConfigResource, Map<String, String>> originalTopicThrottles;

  KafkaRecoveryTelemetry(String bootstrapServers) {
    this(Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
        AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, TIMEOUT_MS,
        AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, TIMEOUT_MS)));
  }

  KafkaRecoveryTelemetry(Admin admin) { this.admin = admin; }

  boolean hasPendingThrottleSettings() { return originalTopicThrottles != null; }

  void captureThrottleSettings(RecoverySpec spec) {
    if (hasPendingThrottleSettings()) {
      throw new IllegalStateException("previous topic throttle settings have not been restored");
    }
    try {
      Pattern excluded = spec.execution() == null || spec.execution().excludedTopics() == null
          ? null : Pattern.compile(spec.execution().excludedTopics());
      var topics = admin.listTopics(new ListTopicsOptions().listInternal(true)).names()
          .get(TIMEOUT_MS, TimeUnit.MILLISECONDS).stream()
          .filter(name -> excluded == null || !excluded.matcher(name).matches())
          .map(name -> new ConfigResource(ConfigResource.Type.TOPIC, name)).toList();
      originalTopicThrottles = throttleSettings(topics);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("interrupted while capturing topic throttle settings", interrupted);
    } catch (ExecutionException | TimeoutException unavailable) {
      throw new IllegalStateException("cannot capture topic throttle settings", unavailable);
    }
  }

  void restoreThrottleSettings() {
    if (!hasPendingThrottleSettings()) return;
    try {
      Map<ConfigResource, Map<String, String>> current = throttleSettings(originalTopicThrottles.keySet());
      Map<ConfigResource, Collection<AlterConfigOp>> changes = new LinkedHashMap<>();
      originalTopicThrottles.forEach((topic, settings) -> {
        List<AlterConfigOp> operations = settings.entrySet().stream()
            .filter(entry -> !java.util.Objects.equals(entry.getValue(), current.get(topic).get(entry.getKey())))
            .map(entry -> new AlterConfigOp(new ConfigEntry(entry.getKey(), entry.getValue()),
                entry.getValue() == null ? AlterConfigOp.OpType.DELETE : AlterConfigOp.OpType.SET))
            .toList();
        if (!operations.isEmpty()) changes.put(topic, operations);
      });
      if (!changes.isEmpty()) {
        admin.incrementalAlterConfigs(changes).all().get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
      }
      // The controller acknowledgement can precede the brokers' config update.
      long verificationStarted = System.nanoTime();
      while (!throttleSettings(originalTopicThrottles.keySet()).equals(originalTopicThrottles)) {
        if (System.nanoTime() - verificationStarted >= TimeUnit.MILLISECONDS.toNanos(TIMEOUT_MS)) {
          throw new IllegalStateException("topic throttle settings were not restored");
        }
        TimeUnit.MILLISECONDS.sleep(100);
      }
      originalTopicThrottles = null;
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("interrupted while restoring topic throttle settings", interrupted);
    } catch (ExecutionException | TimeoutException unavailable) {
      throw new IllegalStateException("cannot restore topic throttle settings", unavailable);
    }
  }

  private Map<ConfigResource, Map<String, String>> throttleSettings(Collection<ConfigResource> topics)
      throws InterruptedException, ExecutionException, TimeoutException {
    if (topics.isEmpty()) return Map.of();
    Map<ConfigResource, Config> configs = admin.describeConfigs(topics).all().get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
    Map<ConfigResource, Map<String, String>> values = new LinkedHashMap<>();
    for (ConfigResource topic : topics) {
      Map<String, String> settings = new LinkedHashMap<>();
      for (String name : TOPIC_THROTTLES) {
        ConfigEntry entry = configs.get(topic).get(name);
        settings.put(name, entry != null && entry.source() == ConfigEntry.ConfigSource.DYNAMIC_TOPIC_CONFIG
            ? entry.value() : null);
      }
      values.put(topic, settings);
    }
    return values;
  }

  RiskObservation current(RecoverySpec spec) {
    try {
      var brokers = admin.describeCluster().nodes();
      Pattern excluded = spec.execution() == null || spec.execution().excludedTopics() == null
          ? null : Pattern.compile(spec.execution().excludedTopics());
      var topics = admin.listTopics().names().get(TIMEOUT_MS, TimeUnit.MILLISECONDS).stream()
          .filter(name -> !name.startsWith("__") && (excluded == null || !excluded.matcher(name).matches()))
          .toList();
      if (topics.isEmpty()) return null;
      var descriptions = admin.describeTopics(topics).allTopicNames().get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
      return summarize(brokers.get(TIMEOUT_MS, TimeUnit.MILLISECONDS), descriptions.values(), spec);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      return null;
    } catch (ExecutionException | TimeoutException unavailable) {
      return null;
    }
  }

  static RiskObservation summarize(Collection<Node> brokers, Collection<TopicDescription> topics, RecoverySpec spec) {
    if (brokers.isEmpty() || topics.isEmpty()) return null;
    Map<Integer, Node> live = new HashMap<>();
    brokers.forEach(node -> live.put(node.id(), node));
    int critical = 0;
    int partitions = 0;
    boolean safe = true;
    for (TopicDescription topic : topics) {
      for (var partition : topic.partitions()) {
        partitions++;
        int copies = 0;
        var racks = new HashSet<String>();
        for (Node member : partition.isr()) {
          Node broker = live.get(member.id());
          if (broker != null) {
            copies++;
            if (broker.rack() == null || broker.rack().isBlank()) return null;
            racks.add(broker.rack());
          }
        }
        if (copies <= 1 || racks.size() == 1) critical++;
        safe &= copies >= spec.requiredCopies() && racks.size() >= spec.requiredDomains();
      }
    }
    return partitions == 0 ? null : new RiskObservation(critical, safe);
  }

  @Override public void close() { admin.close(Duration.ofSeconds(1)); }

  record RiskObservation(int criticalPartitions, boolean safe) { }
}
