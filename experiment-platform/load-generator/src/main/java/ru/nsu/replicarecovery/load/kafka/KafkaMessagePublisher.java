package ru.nsu.replicarecovery.load.kafka;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.LinkedHashMap;
import java.util.Set;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import ru.nsu.replicarecovery.load.core.MessagePublisher;

public final class KafkaMessagePublisher implements MessagePublisher {
  private final String topic;
  private final Producer<byte[], byte[]> producer;
  private final Map<String, Object> settings;
  private final List<Integer> targetPartitions;

  public KafkaMessagePublisher(String bootstrapServers, String topic) {
    this(bootstrapServers, topic, null);
  }

  public KafkaMessagePublisher(String bootstrapServers, String topic, String clientId) {
    this(bootstrapServers, topic, clientId, null);
  }

  public KafkaMessagePublisher(String bootstrapServers, String topic, String clientId, List<Integer> partitions) {
    this(topic, createProducer(bootstrapServers, topic, clientId, partitions),
        producerPassport(producerSettings(bootstrapServers, clientId)), partitions);
  }

  KafkaMessagePublisher(String topic, Producer<byte[], byte[]> producer) {
    this(topic, producer, Map.of(), null);
  }

  KafkaMessagePublisher(String topic, Producer<byte[], byte[]> producer, List<Integer> partitions) {
    this(topic, producer, Map.of(), partitions);
  }

  private KafkaMessagePublisher(String topic, Producer<byte[], byte[]> producer, Map<String, Object> settings,
      List<Integer> partitions) {
    if (topic == null || topic.isBlank()) {
      throw new IllegalArgumentException("topic must not be blank");
    }
    this.topic = topic;
    this.producer = Objects.requireNonNull(producer);
    this.settings = Map.copyOf(settings);
    this.targetPartitions = validateTargets(partitions);
  }

  static Map<String, Object> producerSettings(String bootstrapServers) {
    return producerSettings(bootstrapServers, null);
  }

  static Map<String, Object> producerSettings(String bootstrapServers, String clientId) {
    var result = new LinkedHashMap<String, Object>(Map.of(
        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
        ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
        ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
        ProducerConfig.ACKS_CONFIG, "all",
        ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true,
        ProducerConfig.COMPRESSION_TYPE_CONFIG, "none",
        ProducerConfig.LINGER_MS_CONFIG, 0,
        ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30_000,
        // Avoid blocking the scheduling thread when metadata or buffer space is unavailable.
        // Such attempts are recorded as errors; later attempts can succeed after metadata arrives.
        ProducerConfig.MAX_BLOCK_MS_CONFIG, 0));
    if (clientId != null) {
      if (!clientId.matches("[a-zA-Z0-9._-]{1,249}")) throw new IllegalArgumentException("invalid clientId");
      result.put(ProducerConfig.CLIENT_ID_CONFIG, clientId);
    }
    return Map.copyOf(result);
  }

  static Map<String, Object> producerPassport(Map<String, Object> settings) {
    var config = new ProducerConfig(settings);
    var result = new LinkedHashMap<String, Object>();
    for (String name : new String[] {ProducerConfig.ACKS_CONFIG, ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG,
        ProducerConfig.RETRIES_CONFIG, ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG,
        ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, ProducerConfig.BUFFER_MEMORY_CONFIG,
        ProducerConfig.BATCH_SIZE_CONFIG, ProducerConfig.LINGER_MS_CONFIG, ProducerConfig.COMPRESSION_TYPE_CONFIG,
        ProducerConfig.MAX_BLOCK_MS_CONFIG, ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION}) {
      result.put(name, config.values().get(name));
    }
    if (settings.containsKey(ProducerConfig.CLIENT_ID_CONFIG)) {
      result.put(ProducerConfig.CLIENT_ID_CONFIG, settings.get(ProducerConfig.CLIENT_ID_CONFIG));
    }
    return Map.copyOf(result);
  }

  private static Producer<byte[], byte[]> createProducer(String bootstrapServers, String topic, String clientId,
      List<Integer> partitions) {
    if (topic == null || topic.isBlank()) {
      throw new IllegalArgumentException("topic must not be blank");
    }
    validateTargets(partitions);
    return new KafkaProducer<>(producerSettings(bootstrapServers, clientId));
  }

  private static List<Integer> validateTargets(List<Integer> partitions) {
    if (partitions == null) return List.of();
    if (partitions.isEmpty() || partitions.stream().anyMatch(id -> id == null || id < 0)
        || partitions.stream().distinct().count() != partitions.size()) {
      throw new IllegalArgumentException("targetPartitions must contain distinct non-negative IDs");
    }
    return List.copyOf(partitions);
  }

  @Override public Map<String, Object> settings() { return settings; }
  @Override public Map<String, Object> routing() {
    return Map.of("topic", topic, "partitionPolicy", targetPartitions.isEmpty() ? "KAFKA_PARTITIONER" : "EXPLICIT_ROUND_ROBIN",
        "targetPartitions", targetPartitions);
  }

  @Override public Map<String, Double> diagnostics() {
    var result = new LinkedHashMap<String, Double>();
    Set<String> names = Set.of("produce-throttle-time-avg", "produce-throttle-time-max",
        "buffer-available-bytes", "buffer-total-bytes", "buffer-exhausted-rate", "waiting-threads",
        "record-queue-time-avg", "record-queue-time-max");
    producer.metrics().forEach((name, metric) -> {
      if (name.group().equals("producer-metrics") && names.contains(name.name())) {
        Object raw = metric.metricValue();
        if (raw instanceof Number number && Double.isFinite(number.doubleValue()) && number.doubleValue() >= 0) {
          result.put(name.name(), number.doubleValue());
        }
      }
    });
    return Map.copyOf(result);
  }

  @Override
  public void send(long seed, long sequence, byte[] payload, Consumer<Exception> callback) {
    byte[] key = (seed + ":" + sequence).getBytes(StandardCharsets.UTF_8);
    Integer partition = targetPartitions.isEmpty() ? null : targetPartitions.get(Math.floorMod(sequence, targetPartitions.size()));
    producer.send(new ProducerRecord<>(topic, partition, key, Arrays.copyOf(payload, payload.length)),
        (metadata, error) -> callback.accept(error));
  }

  @Override
  public void close(Duration timeout) {
    producer.close(timeout);
  }
}
