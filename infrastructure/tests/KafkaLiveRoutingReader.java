import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/** Read-only bounded topic snapshot, no group membership or offset commits. */
public final class KafkaLiveRoutingReader {
  private KafkaLiveRoutingReader() { }

  public static void main(String[] args) {
    if (args.length != 4 || !args[1].matches("[a-zA-Z0-9._-]{1,249}")) {
      throw new IllegalArgumentException("bootstrap topic timeoutSeconds maxRecords required");
    }
    int seconds = Integer.parseInt(args[2]), maximum = Integer.parseInt(args[3]);
    if (seconds < 1 || seconds > 600 || maximum < 1 || maximum > 1000000) {
      throw new IllegalArgumentException("timeout <=600s and records <=1000000 required");
    }
    Properties properties = new Properties();
    properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, args[0]);
    properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
    properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
    properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    properties.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
    properties.put(ConsumerConfig.CLIENT_ID_CONFIG, "live-routing-readonly-audit");
    properties.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "128");
    properties.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "10000");
    properties.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");
    int records = 0;
    boolean complete = false;
    long deadline = System.nanoTime() + Duration.ofSeconds(seconds).toNanos();
    try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(properties)) {
      List<TopicPartition> partitions = new ArrayList<>();
      consumer.partitionsFor(args[1], Duration.ofSeconds(10)).forEach(
          partition -> partitions.add(new TopicPartition(args[1], partition.partition())));
      partitions.sort(Comparator.comparingInt(TopicPartition::partition));
      if (partitions.isEmpty() || partitions.size() > 256) throw new IllegalStateException("bounded nonempty topic required");
      consumer.assign(partitions);
      Map<TopicPartition, Long> starts = consumer.beginningOffsets(partitions, Duration.ofSeconds(10));
      Map<TopicPartition, Long> ends = consumer.endOffsets(partitions, Duration.ofSeconds(10));
      StringBuilder snapshot = new StringBuilder();
      for (TopicPartition partition : partitions) {
        if (snapshot.length() != 0) snapshot.append(',');
        snapshot.append('"').append(partition.partition()).append("\":{\"start\":")
            .append(starts.get(partition)).append(",\"end\":").append(ends.get(partition)).append('}');
        consumer.seek(partition, starts.get(partition));
      }
      System.out.println("{\"type\":\"begin\",\"schemaVersion\":1,\"topic\":\"" + args[1]
          + "\",\"offsets\":{" + snapshot + "}}");
      while (System.nanoTime() < deadline) {
        complete = true;
        for (TopicPartition partition : partitions) {
          if (consumer.position(partition, Duration.ofSeconds(5)) < ends.get(partition)) complete = false;
        }
        if (complete) break;
        for (var record : consumer.poll(Duration.ofMillis(250))) {
          TopicPartition partition = new TopicPartition(record.topic(), record.partition());
          if (record.offset() >= ends.get(partition)) continue;
          if (records == maximum) throw new IllegalStateException("record cap reached before snapshot completion");
          String key = record.key() == null ? "null" : "\"" + Base64.getEncoder().encodeToString(record.key()) + "\"";
          System.out.println("{\"type\":\"record\",\"topic\":\"" + args[1] + "\",\"partition\":"
              + record.partition() + ",\"offset\":" + record.offset() + ",\"keyBase64\":" + key + "}");
          records++;
        }
      }
    }
    System.out.println("{\"type\":\"end\",\"complete\":" + complete + ",\"records\":" + records + "}");
    if (!complete) throw new IllegalStateException("snapshot deadline expired");
  }
}
