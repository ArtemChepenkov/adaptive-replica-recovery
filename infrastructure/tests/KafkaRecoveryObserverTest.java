import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.DescribeConfigsResult;
import org.apache.kafka.clients.admin.DescribeLogDirsResult;
import org.apache.kafka.clients.admin.LogDirDescription;
import org.apache.kafka.clients.admin.ReplicaInfo;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.KafkaStorageException;
import org.apache.kafka.common.internals.KafkaFutureImpl;

/** Standalone tests against actual Kafka API classes, no broker or Gradle needed. */
public final class KafkaRecoveryObserverTest {
  static int checks;
  static ConfigEntry config(String name, String value) {
    return new ConfigEntry(name, value, ConfigEntry.ConfigSource.DYNAMIC_BROKER_CONFIG,
        false, false, List.of(), ConfigEntry.ConfigType.LONG, null);
  }
  static Admin admin(Map<String, LogDirDescription> dirs, String rate, boolean failConfig) {
    return (Admin) Proxy.newProxyInstance(Admin.class.getClassLoader(), new Class<?>[]{Admin.class}, (proxy, method, args) -> {
      if (method.getName().equals("describeConfigs")) {
        if (failConfig) throw new IllegalStateException("injected config failure");
        var ctor = DescribeConfigsResult.class.getDeclaredConstructor(Map.class); ctor.setAccessible(true);
        return ctor.newInstance(Map.of(new ConfigResource(ConfigResource.Type.BROKER, "1"), KafkaFuture.completedFuture(new Config(List.of(
            config("leader.replication.throttled.rate", rate), config("follower.replication.throttled.rate", rate))))));
      }
      if (method.getName().equals("describeLogDirs")) {
        var ctor = DescribeLogDirsResult.class.getDeclaredConstructor(Map.class); ctor.setAccessible(true);
        return ctor.newInstance(Map.of(1, KafkaFuture.completedFuture(dirs)));
      }
      if (method.getName().equals("close")) return null;
      throw new UnsupportedOperationException(method.getName());
    });
  }
  static Map<String, Object> request(KafkaRecoveryObserver observer, String json) {
    return observer.request(json.getBytes(StandardCharsets.UTF_8));
  }
  static String input(long id) {
    return "{\"schemaVersion\":1,\"requestId\":" + id + ",\"brokerIds\":[1],\"replicas\":[{\"brokerId\":1,\"topic\":\"data\",\"partition\":0}]}";
  }
  static void check(boolean value, String message) { checks++; if (!value) throw new AssertionError(message); }
  public static void main(String[] args) throws Exception {
    var healthy = Map.of("/data", new LogDirDescription(null, Map.of(new TopicPartition("data", 0), new ReplicaInfo(123, 0, false))));
    var observer = new KafkaRecoveryObserver(admin(healthy, "1048576", false));
    var result = request(observer, input(1));
    check(result.get("complete").equals(true), "actual API complete");
    check(result.get("brokerConfigs").toString().contains("leaderSource=DYNAMIC_BROKER_CONFIG"), "source retained");
    check(result.get("replicas").toString().contains("sizeBytes=123"), "actual replica size");
    check(request(observer, input(1)).get("complete").equals(false), "duplicate id rejected");
    check(request(observer, input(0)).get("complete").equals(false), "regressing id rejected");
    for (String invalid : List.of(input(2).replace("[1]", "[1,1]"), input(3).replace("[1]", "[7]"),
        input(4).replace("\"partition\":0", "\"partition\":-1"), input(5).replace("\"data\"", "\"..\""),
        input(6).replace("\"schemaVersion\":1", "\"schemaVersion\":2"), input(7).replace("[1]", "[true]"))) {
      check(request(observer, invalid).get("complete").equals(false), "invalid request rejected");
    }
    var absent = new KafkaRecoveryObserver(admin(Map.of("/data", new LogDirDescription(null, Map.of())), "1", false));
    result = request(absent, input(1));
    check(result.get("complete").equals(true) && result.get("replicas").toString().contains("present=false, sizeBytes=0"), "healthy absence");
    var failed = new KafkaRecoveryObserver(admin(Map.of("/data", new LogDirDescription(new KafkaStorageException("failed"), Map.of())), "1", false));
    result = request(failed, input(1));
    check(result.get("complete").equals(false) && ((List<?>)result.get("replicas")).isEmpty(), "failed logdir never zero");
    var duplicate = new KafkaRecoveryObserver(admin(Map.of("/one", healthy.get("/data"), "/two", healthy.get("/data")), "1", false));
    check(request(duplicate, input(1)).get("complete").equals(false), "duplicate physical replica rejected");
    check(request(new KafkaRecoveryObserver(admin(healthy, "-1", false)), input(1)).get("complete").equals(false), "negative rate rejected");
    check(request(new KafkaRecoveryObserver(admin(healthy, "1", true)), input(1)).get("complete").equals(false), "config error fails closed");
    check(request(new KafkaRecoveryObserver(admin(Map.of(), "1", false)), input(1)).get("complete").equals(false), "missing broker result is not absence");
    var futureOnly = Map.of("/future", new LogDirDescription(null, Map.of(new TopicPartition("data", 0), new ReplicaInfo(999, 0, true))));
    result = request(new KafkaRecoveryObserver(admin(futureOnly, "1", false)), input(1));
    check(result.get("complete").equals(true) && result.get("replicas").toString().contains("present=false, sizeBytes=0"), "future replica is not a current copy");
    check(request(new KafkaRecoveryObserver(admin(healthy, "1", false)), input(1).replace("\"requestId\":1", "\"requestId\":1,\"requestId\":2"))
        .get("complete").equals(false), "duplicate JSON fields rejected");
    check(request(new KafkaRecoveryObserver(admin(healthy, "1", false)), input(1).replace("[1]", "[1,2,3,4,5,6,7]"))
        .get("complete").equals(false), "broker count bounded");
    String pair = "{\"brokerId\":1,\"topic\":\"data\",\"partition\":0}";
    check(request(new KafkaRecoveryObserver(admin(healthy, "1", false)), input(1).replace(pair, pair + "," + pair))
        .get("complete").equals(false), "duplicate requested pair rejected");
    String many = java.util.stream.IntStream.range(0, 65).mapToObj(i -> pair.replace("\"partition\":0", "\"partition\":" + i))
        .collect(java.util.stream.Collectors.joining(","));
    check(request(new KafkaRecoveryObserver(admin(healthy, "1", false)), input(1).replace(pair, many))
        .get("complete").equals(false), "replica count bounded");
    var configPending = new KafkaFutureImpl<Config>();
    var logStarted = new AtomicLong();
    Admin base = admin(healthy, "1", false);
    Admin delayed = (Admin) Proxy.newProxyInstance(Admin.class.getClassLoader(), new Class<?>[]{Admin.class}, (proxy, method, values) -> {
      if (method.getName().equals("describeConfigs")) {
        var ctor = DescribeConfigsResult.class.getDeclaredConstructor(Map.class); ctor.setAccessible(true);
        return ctor.newInstance(Map.of(new ConfigResource(ConfigResource.Type.BROKER, "1"), configPending));
      }
      if (method.getName().equals("describeLogDirs")) logStarted.set(System.nanoTime());
      return method.invoke(base, values);
    });
    long started = System.nanoTime();
    result = request(new KafkaRecoveryObserver(delayed), input(1));
    check(result.get("complete").equals(false), "blocked config times out");
    check(logStarted.get() >= started && logStarted.get() - started < TimeUnit.MILLISECONDS.toNanos(500), "logdirs query starts before config wait");
    check(System.nanoTime() - started < TimeUnit.SECONDS.toNanos(3), "shared query deadline bounded");
    var out = new ByteArrayOutputStream();
    byte[] lines = ("x".repeat(KafkaRecoveryObserver.MAX_LINE_BYTES + 1) + "\n" + input(1) + "\n").getBytes(StandardCharsets.UTF_8);
    KafkaRecoveryObserver.serve(admin(healthy, "1", false), new ByteArrayInputStream(lines), out);
    String[] replies = out.toString(StandardCharsets.UTF_8).split("\n");
    check(replies.length == 3 && replies[0].contains("\"ready\":true"), "ready and bounded protocol");
    check(replies[1].contains("\"complete\":false") && replies[2].contains("\"complete\":true"), "oversized request drained, next request intact");
    System.out.println("PASS " + checks + " KafkaRecoveryObserver checks");
  }
}
