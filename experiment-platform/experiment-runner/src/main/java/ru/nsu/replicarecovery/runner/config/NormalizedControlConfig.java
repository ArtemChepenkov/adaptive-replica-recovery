package ru.nsu.replicarecovery.runner.config;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.Map;
import java.util.TreeMap;
import ru.nsu.replicarecovery.model.ControlSettingsSnapshot;
import ru.nsu.replicarecovery.model.ExperimentSpec;

/** Wire canonicalization shared by fixture, not by a dependency on Cruise Control. */
public final class NormalizedControlConfig {
  private static final ObjectMapper JSON = new ObjectMapper().findAndRegisterModules()
      .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
      .disable(SerializationFeature.WRITE_DURATIONS_AS_TIMESTAMPS);
  private NormalizedControlConfig() { }

  public static String canonicalJson(ExperimentSpec spec) {
    return canonicalJson(new ControlSettingsSnapshot(spec.slo(), spec.recovery()));
  }

  public static String canonicalJson(ControlSettingsSnapshot settings) {
    if (settings == null || settings.recovery() == null || settings.recovery().control() == null) {
      throw new IllegalArgumentException("normalized recovery.control is required");
    }
    JsonNode tree = JSON.valueToTree(settings);
    return encode(new TreeMap<>(Map.of("control", sorted(tree.get("recovery").get("control")),
        "slo", sorted(tree.get("slo")))));
  }

  public static String controlHash(ExperimentSpec spec) { return sha256(canonicalJson(spec)); }
  public static String controlHash(ControlSettingsSnapshot settings) { return sha256(canonicalJson(settings)); }
  public static String fullCanonicalJson(ExperimentSpec spec) { return encode(sorted(JSON.valueToTree(spec))); }
  public static String configurationHash(ExperimentSpec spec) { return sha256(fullCanonicalJson(spec)); }

  private static String encode(Object value) {
    try { return JSON.writeValueAsString(value); }
    catch (java.io.IOException exception) { throw new IllegalStateException("cannot canonicalize settings", exception); }
  }
  private static String sha256(String value) {
    try {
      return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
          .digest(value.getBytes(StandardCharsets.UTF_8)));
    } catch (java.security.NoSuchAlgorithmException impossible) { throw new IllegalStateException(impossible); }
  }
  private static Object sorted(JsonNode node) {
    if (node.isObject()) {
      var result = new TreeMap<String, Object>();
      node.fields().forEachRemaining(entry -> result.put(entry.getKey(), sorted(entry.getValue())));
      return result;
    }
    if (node.isArray()) {
      var result = new ArrayList<>();
      node.forEach(value -> result.add(sorted(value)));
      return result;
    }
    return node;
  }
}
