package ru.nsu.replicarecovery.load.core;

import java.time.Duration;
import java.util.Map;
import java.util.function.Consumer;

public interface MessagePublisher {
  /** Must return promptly; callback receives null on success, an exception on failure. */
  void send(long seed, long sequence, byte[] payload, Consumer<Exception> callback);

  void close(Duration timeout);

  /** Local client counters only; absent measurements remain absent. */
  default Map<String, Double> diagnostics() { return Map.of(); }

  /** Non-secret, effective producer settings for reproducibility. */
  default Map<String, Object> settings() { return Map.of(); }
  default Map<String, Object> routing() { return Map.of(); }
}
