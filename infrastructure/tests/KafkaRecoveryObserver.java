import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.DescribeConfigsOptions;
import org.apache.kafka.clients.admin.DescribeLogDirsOptions;
import org.apache.kafka.clients.admin.LogDirDescription;
import org.apache.kafka.clients.admin.ReplicaInfo;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;

/** Read-only JSONL helper. The caller owns timestamps and causal attribution. */
public final class KafkaRecoveryObserver {
  static final int MAX_LINE_BYTES = 1024 * 1024;
  static final int QUERY_TIMEOUT_MS = 1000;
  static final ObjectMapper JSON = new ObjectMapper(new JsonFactory()
      .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION));
  private static final String LEADER = "leader.replication.throttled.rate";
  private static final String FOLLOWER = "follower.replication.throttled.rate";
  private final Admin admin;
  private long lastRequestId;

  KafkaRecoveryObserver(Admin admin) { this.admin = admin; }
  record Replica(int brokerId, String topic, int partition) { }

  Map<String, Object> request(byte[] line) {
    Long id = null;
    try {
      JsonNode input = JSON.readTree(line);
      require(input != null && input.isObject(), "object required");
      JsonNode number = input.get("requestId");
      require(number != null && number.isIntegralNumber() && number.canConvertToLong()
          && number.longValue() > lastRequestId, "positive increasing requestId required");
      id = number.longValue();
      lastRequestId = id;
      require(input.path("schemaVersion").isIntegralNumber()
          && input.path("schemaVersion").intValue() == 1, "schemaVersion 1 required");
      JsonNode brokerNodes = input.get("brokerIds"), replicaNodes = input.get("replicas");
      require(brokerNodes != null && brokerNodes.isArray() && brokerNodes.size() <= 6, "bounded brokerIds required");
      require(replicaNodes != null && replicaNodes.isArray() && replicaNodes.size() <= 64, "bounded replicas required");
      var brokers = new LinkedHashSet<Integer>();
      for (JsonNode broker : brokerNodes) require(brokers.add(brokerId(broker)), "duplicate broker");
      var replicas = new LinkedHashSet<Replica>();
      for (JsonNode node : replicaNodes) {
        require(node.isObject(), "replica object required");
        String topic = node.path("topic").isTextual() ? node.path("topic").textValue() : "";
        JsonNode partition = node.path("partition");
        require(topic.matches("[a-zA-Z0-9._-]{1,249}") && !topic.equals(".") && !topic.equals(".."), "invalid topic");
        require(partition.isIntegralNumber() && partition.canConvertToInt() && partition.intValue() >= 0, "invalid partition");
        require(replicas.add(new Replica(brokerId(node.path("brokerId")), topic, partition.intValue())), "duplicate replica");
      }
      return observe(id, brokers, replicas);
    } catch (Exception failure) {
      return response(id, Map.of(), List.of(), List.of(failure.getClass().getSimpleName() + ": " + failure.getMessage()));
    }
  }

  private static int brokerId(JsonNode node) {
    require(node != null && node.isIntegralNumber() && node.canConvertToInt()
        && node.intValue() >= 1 && node.intValue() <= 6, "brokerId 1..6 required");
    return node.intValue();
  }

  Map<String, Object> observe(long id, Collection<Integer> brokers, Collection<Replica> requested) {
    var resources = brokers.stream().map(b -> new ConfigResource(ConfigResource.Type.BROKER, b.toString())).toList();
    var replicaBrokers = new LinkedHashSet<Integer>();
    requested.forEach(r -> replicaBrokers.add(r.brokerId()));
    var errors = new ArrayList<String>();
    KafkaFuture<Map<ConfigResource, Config>> configs = null;
    KafkaFuture<Map<Integer, Map<String, LogDirDescription>>> directories = null;
    long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(QUERY_TIMEOUT_MS);
    // Both independent requests start before waiting for either result.
    try {
      if (!resources.isEmpty()) configs = admin.describeConfigs(resources,
          new DescribeConfigsOptions().timeoutMs(QUERY_TIMEOUT_MS)).all();
    } catch (Exception e) { errors.add("CONFIG_REQUEST: " + e.getClass().getSimpleName()); }
    try {
      if (!replicaBrokers.isEmpty()) directories = admin.describeLogDirs(replicaBrokers,
          new DescribeLogDirsOptions().timeoutMs(QUERY_TIMEOUT_MS)).allDescriptions();
    } catch (Exception e) { errors.add("LOGDIR_REQUEST: " + e.getClass().getSimpleName()); }
    var values = new LinkedHashMap<String, Object>();
    var sizes = new ArrayList<Map<String, Object>>();
    try {
      Map<ConfigResource, Config> actual = configs == null ? Map.of() : await(configs, deadline);
      for (ConfigResource resource : resources) {
        Config config = actual.get(resource);
        require(config != null, "missing broker config " + resource.name());
        ConfigEntry leader = config.get(LEADER), follower = config.get(FOLLOWER);
        var entry = new LinkedHashMap<String, Object>();
        entry.put("leaderRate", rate(leader)); entry.put("followerRate", rate(follower));
        entry.put("leaderSource", leader == null ? null : leader.source().name());
        entry.put("followerSource", follower == null ? null : follower.source().name());
        values.put(resource.name(), entry);
      }
    } catch (Exception e) { values.clear(); errors.add("CONFIG_RESPONSE: " + e.getClass().getSimpleName() + ": " + e.getMessage()); }
    try {
      Map<Integer, Map<String, LogDirDescription>> actual = directories == null ? Map.of() : await(directories, deadline);
      for (Replica target : requested) {
        Map<String, LogDirDescription> dirs = actual.get(target.brokerId());
        require(dirs != null && !dirs.isEmpty(), "missing broker log dirs " + target.brokerId());
        ReplicaInfo found = null;
        for (LogDirDescription dir : dirs.values()) {
          require(dir != null && dir.error() == null, "failed broker log dir " + target.brokerId());
          ReplicaInfo candidate = dir.replicaInfos().get(new TopicPartition(target.topic(), target.partition()));
          if (candidate == null || candidate.isFuture()) continue;
          require(found == null, "ambiguous duplicate replica");
          require(candidate.size() >= 0, "negative replica size");
          found = candidate;
        }
        var entry = new LinkedHashMap<String, Object>();
        entry.put("brokerId", target.brokerId()); entry.put("topic", target.topic());
        entry.put("partition", target.partition()); entry.put("present", found != null);
        entry.put("sizeBytes", found == null ? 0L : found.size());
        sizes.add(entry);
      }
    } catch (Exception e) { sizes.clear(); errors.add("LOGDIR_RESPONSE: " + e.getClass().getSimpleName() + ": " + e.getMessage()); }
    if (configs != null && !configs.isDone()) configs.cancel(true);
    if (directories != null && !directories.isDone()) directories.cancel(true);
    return response(id, values, sizes, errors);
  }

  private static Long rate(ConfigEntry entry) {
    if (entry == null || entry.value() == null) return null;
    require(entry.value().matches("[0-9]+"), "invalid rate");
    long value = Long.parseLong(entry.value());
    require(value >= 0, "negative rate");
    return value;
  }
  private static <T> T await(KafkaFuture<T> future, long deadline) throws Exception {
    return future.get(Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
  }
  private static void require(boolean valid, String message) {
    if (!valid) throw new IllegalArgumentException(message);
  }
  private static Map<String, Object> response(Long id, Map<String, ?> configs, List<?> replicas, List<String> errors) {
    var result = new LinkedHashMap<String, Object>();
    result.put("schemaVersion", 1); result.put("requestId", id); result.put("complete", errors.isEmpty());
    result.put("brokerConfigs", configs); result.put("replicas", replicas); result.put("errors", errors);
    return result;
  }
  static void serve(Admin admin, InputStream input, OutputStream output) throws Exception {
    var observer = new KafkaRecoveryObserver(admin);
    write(output, Map.of("schemaVersion", 1, "ready", true));
    while (true) {
      var line = new ByteArrayOutputStream();
      boolean oversized = false;
      int next;
      while ((next = input.read()) != -1 && next != '\n') {
        if (line.size() < MAX_LINE_BYTES) line.write(next); else oversized = true;
      }
      if (next == -1 && line.size() == 0 && !oversized) break;
      write(output, oversized ? response(null, Map.of(), List.of(), List.of("request line exceeds 1 MiB"))
          : observer.request(line.toByteArray()));
      if (next == -1) break;
    }
  }
  private static void write(OutputStream output, Map<String, ?> value) throws Exception {
    output.write(JSON.writeValueAsBytes(value)); output.write('\n'); output.flush();
  }
  public static void main(String[] args) throws Exception {
    require(args.length == 1 && !args[0].isBlank(), "bootstrap servers required");
    var properties = new Properties();
    properties.put("bootstrap.servers", args[0]);
    properties.put("client.id", "task15-independent-observer");
    properties.put("request.timeout.ms", "750"); properties.put("default.api.timeout.ms", "1000");
    Admin admin = Admin.create(properties);
    var closed = new AtomicBoolean();
    Runnable close = () -> { if (closed.compareAndSet(false, true)) admin.close(Duration.ofSeconds(2)); };
    Thread hook = new Thread(close, "task15-observer-close");
    Runtime.getRuntime().addShutdownHook(hook);
    try { serve(admin, System.in, System.out); }
    finally { close.run(); Runtime.getRuntime().removeShutdownHook(hook); }
  }
}
