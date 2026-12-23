package ru.nsu.replicarecovery.runner.metrics;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.UUID;

/** Optional diagnostics. HTTP reads this cache; it never triggers collection or calibration. */
public final class ControlResourceService {
  private final String sourceInstanceId = UUID.randomUUID().toString();
  private volatile ResourceObservations latest;
  private String session;
  private Instant lastSample;
  private long sequence;
  private Map<Integer, Map<String, VerifiedCapacity>> evidence = Map.of();

  public synchronized void bindSession(String loadSessionId) {
    if (loadSessionId == null || loadSessionId.isBlank()) throw new IllegalArgumentException("load session required");
    if (!loadSessionId.equals(session)) {
      session = loadSessionId;
      latest = null;
      lastSample = null;
      sequence = 0;
      evidence = Map.of();
    }
  }

  /** Caller must supply evidence from the current verified resource profile, never nominal defaults. */
  public synchronized void bindVerifiedCapacities(String loadSessionId,
      Map<Integer, Map<String, VerifiedCapacity>> verified) {
    if (!loadSessionId.equals(session)) throw new IllegalArgumentException("foreign resource session");
    Map<Integer, Map<String, VerifiedCapacity>> copy = new LinkedHashMap<>();
    verified.forEach((broker, values) -> {
      if (broker == null || broker <= 0) throw new IllegalArgumentException("positive broker ID required");
      values.forEach((kind, capacity) -> {
        if (!List.of("CPU", "NETWORK", "DISK").contains(kind)
            || !(kind.equals("CPU") ? capacity.source().equals("CPU_QUOTA")
                : capacity.source().startsWith("CALIBRATION:" + kind + ":"))) {
          throw new IllegalArgumentException("capacity evidence source must match its resource kind");
        }
      });
      copy.put(broker, Map.copyOf(values));
    });
    evidence = Map.copyOf(copy);
    latest = null;
  }

  public synchronized void publish(MonitoringSnapshot snapshot, String loadSessionId,
      Map<Integer, Map<String, Double>> verifiedCapacities) {
    if (snapshot == null || session == null || !session.equals(loadSessionId)
        || lastSample != null && !snapshot.timestamp().isAfter(lastSample)) return;
    var brokers = new TreeSet<Integer>();
    brokers.addAll(snapshot.brokerCpuPercent().keySet());
    brokers.addAll(snapshot.brokerNetworkOutBytesPerSecond().keySet());
    brokers.addAll(snapshot.brokerDiskWriteBytesPerSecond().keySet());
    brokers.addAll(evidence.keySet());
    List<ResourceSample> samples = new ArrayList<>();
    for (int broker : brokers) {
      for (String kind : List.of("CPU", "NETWORK", "DISK")) {
        Double usage = switch (kind) {
          // Docker CPU% uses 100% per core; the denominator is an explicit CPU quota in cores.
          case "CPU" -> snapshot.brokerCpuPercent().containsKey(broker)
              ? snapshot.brokerCpuPercent().get(broker) / 100.0 : null;
          case "NETWORK" -> snapshot.brokerNetworkOutBytesPerSecond().get(broker);
          default -> snapshot.brokerDiskWriteBytesPerSecond().get(broker);
        };
        VerifiedCapacity proof = evidence.getOrDefault(broker, Map.of()).get(kind);
        Double candidate = verifiedCapacities.getOrDefault(broker, Map.of()).get(kind);
        boolean verified = proof != null && candidate != null && candidate.equals(proof.capacity());
        Double capacity = verified ? candidate : null;
        Double ratio = usage != null && capacity != null ? usage / capacity : null;
        if (ratio != null && !Double.isFinite(ratio)) ratio = null;
        samples.add(new ResourceSample(broker, kind, usage, capacity,
            verified ? proof.source() : null, verified, ratio, usage != null));
      }
    }
    lastSample = snapshot.timestamp();
    latest = new ResourceObservations(2, session, sourceInstanceId, sequence++, snapshot.timestamp(),
        snapshot.available() && !samples.isEmpty() && samples.stream().allMatch(value -> value.ratio() != null),
        List.copyOf(samples));
  }

  /** Called only by the existing periodic collection path. */
  public synchronized void publish(MonitoringSnapshot snapshot) {
    Map<Integer, Map<String, Double>> capacities = new LinkedHashMap<>();
    evidence.forEach((broker, entries) -> {
      Map<String, Double> values = new LinkedHashMap<>();
      entries.forEach((kind, proof) -> values.put(kind, proof.capacity()));
      capacities.put(broker, Map.copyOf(values));
    });
    publish(snapshot, session, capacities);
  }

  public ResourceObservations latest() { return latest; }

  public record VerifiedCapacity(double capacity, String source, String evidenceReference) {
    public VerifiedCapacity {
      if (!Double.isFinite(capacity) || capacity <= 0 || source == null || source.isBlank()
          || evidenceReference == null || evidenceReference.isBlank()) {
        throw new IllegalArgumentException("positive capacity and current verification evidence required");
      }
    }
  }
  public record ResourceObservations(int schemaVersion, String loadSessionId, String sourceInstanceId,
      long sequence, Instant sampledAt, boolean complete, List<ResourceSample> samples) { }
  public record ResourceSample(int brokerId, String kind, Double usage, Double capacity,
      String capacitySource, boolean capacityVerified, Double ratio, boolean measured) { }
}
