package ru.nsu.replicarecovery.runner.config;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.regex.Pattern;
import org.springframework.boot.convert.DurationStyle;
import ru.nsu.replicarecovery.model.ExperimentSpec;
import ru.nsu.replicarecovery.model.ExperimentSpecValidator;
import ru.nsu.replicarecovery.model.MeasurementSpec;
import ru.nsu.replicarecovery.model.RecoveryControlSpec;

/**
 * Loads schema 1 without silently coercing strings or floating point integers.
 * Defaults are applied only to absent fields. Root seed defaults to 20260910; SLO budgets
 * to 2 minutes and 1000 ms-seconds; resource schedule to empty. Recovery requires policy
 * and initial/min/max throttle; the remaining policy defaults match the initial experiment
 * settings (5 MiB/s increase, 20 MiB/s maximum change, 0.7 decrease, 10 s control,
 * 60 s metrics, 30 s stale grace, initial-rate fallback, 0.85 healthy ratio, 2 healthy
 * windows, 100 observations, 20 s cooldown, 5 MiB/s progress floor, 1 MiB/s minimum
 * progress, 3 no-progress windows and 3 copies/domains). Adaptation defaults to true
 * for AIMD only; risk ordering defaults to true. These defaults are not calibration.
 */
public final class ExperimentSpecLoader {
  private static final long MIB = 1024L * 1024;
  private static final String[] LEGACY_CONTROL_FIELDS = {
      "throttlePolicy", "adaptiveThrottleEnabled", "initialThrottleMiBps", "minThrottleMiBps",
      "maxThrottleMiBps", "additiveStepMiBps", "maxChangeMiBps", "multiplicativeDecrease",
      "controlInterval", "metricsWindow", "staleGrace", "safeFallbackThrottleMiBps",
      "healthySloRatio", "healthyWindows", "minimumObservations", "cooldown",
      "progressFloorMiBps", "minProgressMiBps", "noProgressWindows"};
  private static final Pattern UNIT_DURATION = Pattern.compile("[+-]?\\d+(ns|us|ms|s|m|h|d)");
  private final ObjectMapper mapper;
  private final ExperimentSpecValidator validator = new ExperimentSpecValidator();

  public ExperimentSpecLoader() {
    YAMLFactory factory = new YAMLFactory();
    factory.enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);
    SimpleModule durationModule = new SimpleModule();
    durationModule.addDeserializer(Duration.class, new JsonDeserializer<>() {
      @Override
      public Duration deserialize(JsonParser parser, DeserializationContext context) throws IOException {
        if (parser.currentToken() != JsonToken.VALUE_STRING) {
          return context.reportInputMismatch(Duration.class,
              "duration must be a unit-bearing string (30m, 10s) or ISO-8601 (PT30M)");
        }
        String value = parser.getText().trim();
        if (!UNIT_DURATION.matcher(value).matches()
            && !value.startsWith("P") && !value.startsWith("-P") && !value.startsWith("+P")) {
          throw context.weirdStringException(value, Duration.class,
              "duration must include a unit or use ISO-8601");
        }
        try {
          return DurationStyle.detectAndParse(value);
        } catch (RuntimeException exception) {
          throw context.weirdStringException(value, Duration.class, "invalid duration");
        }
      }
    });
    mapper = YAMLMapper.builder(factory)
        .addModule(new JavaTimeModule())
        .addModule(durationModule)
        .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
        .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
        .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
        .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
        .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
        .enable(DeserializationFeature.FAIL_ON_NUMBERS_FOR_ENUMS)
        .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
        .disable(SerializationFeature.WRITE_DURATIONS_AS_TIMESTAMPS)
        .build();
  }

  public ExperimentSpec load(Path path) {
    try {
      return load(Files.readString(path, StandardCharsets.UTF_8));
    } catch (IOException exception) {
      throw new UncheckedIOException("cannot read experiment configuration: " + path, exception);
    }
  }

  public ExperimentSpec load(String yaml) {
    if (yaml == null || yaml.isBlank()) {
      throw new IllegalArgumentException("experiment document must not be empty");
    }
    try {
      JsonNode tree = mapper.readTree(yaml);
      if (!(tree instanceof ObjectNode root)) {
        throw new IllegalArgumentException("experiment document must be an object with schemaVersion");
      }
      JsonNode schema = root.get("schemaVersion");
      if (schema == null || !schema.isIntegralNumber() || !schema.canConvertToInt()
          || (schema.intValue() != 1 && schema.intValue() != 2)) {
        throw new IllegalArgumentException("schemaVersion must be integer 1 or 2");
      }
      if (schema.intValue() == 1) {
        if (root.hasNonNull("measurement")) {
          throw new IllegalArgumentException("measurement requires schemaVersion 2");
        }
        ObjectNode recovery = requiredObject(root, "recovery");
        if (recovery.hasNonNull("control")) {
          throw new IllegalArgumentException("recovery.control requires schemaVersion 2");
        }
        root.putNull("measurement");
        recovery.putNull("control");
        applyDefaults(root);
      } else {
        applyCoordinatedDefaults(root);
      }
      ObjectNode load = requiredObject(root, "load");
      if (!load.has("clientId")) {
        if (schema.intValue() == 2) load.put("clientId", "replica-recovery-v2");
        else load.putNull("clientId");
      }
      if (!load.has("topic")) load.putNull("topic");
      if (!load.has("targetPartitions")) load.putNull("targetPartitions");
      ExperimentSpec spec = mapper.treeToValue(root, ExperimentSpec.class);
      validator.validate(spec);
      return spec;
    } catch (JsonProcessingException exception) {
      throw new IllegalArgumentException("invalid experiment configuration: " + exception.getMessage(), exception);
    }
  }

  private void applyCoordinatedDefaults(ObjectNode root) throws JsonProcessingException {
    ObjectNode recovery = requiredObject(root, "recovery");
    ObjectNode supplied = recovery.deepCopy();
    ObjectNode control = requiredObject(recovery, "control", "recovery.control");
    JsonNode modeNode = control.get("mode");
    if (modeNode == null || !modeNode.isTextual()) {
      throw new IllegalArgumentException("recovery.control.mode is required and must be a mode name");
    }
    RecoveryControlSpec.Mode mode;
    try {
      mode = RecoveryControlSpec.Mode.valueOf(modeNode.textValue());
    } catch (IllegalArgumentException exception) {
      throw new IllegalArgumentException("recovery.control.mode is unsupported: " + modeNode.textValue(), exception);
    }
    ObjectNode defaults = mapper.valueToTree(RecoveryControlSpec.pilotDefaults(mode));
    for (String group : new String[] {"throttle", "concurrency", "observation", "reaction", "progress"}) {
      ObjectNode target = requiredObject(control, group, "recovery.control." + group);
      ObjectNode groupDefaults = (ObjectNode) defaults.get(group);
      if (group.equals("concurrency") && mode == RecoveryControlSpec.Mode.COORDINATED_RATE_ONLY) {
        JsonNode fixed = target.has("initial") ? target.get("initial") : groupDefaults.get("initial");
        groupDefaults.set("min", fixed);
        groupDefaults.set("max", fixed);
      }
      fillAbsent(target, groupDefaults);
    }
    RecoveryControlSpec settings = mapper.treeToValue(control, RecoveryControlSpec.class);
    settings.validate(Integer.MAX_VALUE);
    ObjectNode measurement = requiredObject(root, "measurement");
    fillAbsent(measurement, mapper.valueToTree(MeasurementSpec.pilotDefaults()));

    // Keep the existing record/wire shape readable. V2 decisions use control's byte values,
    // never these compatibility fields. Runtime integration is enabled in a later task.
    for (String field : LEGACY_CONTROL_FIELDS) recovery.remove(field);
    recovery.put("throttlePolicy", mode == RecoveryControlSpec.Mode.LEGACY_AIMD ? "AIMD" : "FIXED");
    recovery.put("adaptiveThrottleEnabled", mode == RecoveryControlSpec.Mode.LEGACY_AIMD);
    recovery.put("initialThrottleMiBps", roundedMiB(settings.throttle().initialBytesPerSecond()));
    recovery.put("minThrottleMiBps", roundedMiB(settings.throttle().minBytesPerSecond()));
    recovery.put("maxThrottleMiBps", roundedMiB(settings.throttle().maxBytesPerSecond()));
    applyDefaults(root);
    recovery.put("additiveStepMiBps", roundedMiB(settings.throttle().additiveStepBytesPerSecond()));
    recovery.put("maxChangeMiBps", roundedMiB(Math.min(settings.throttle().maxIncreaseStepBytesPerSecond(),
        settings.throttle().maxDecreaseStepBytesPerSecond())));
    recovery.put("multiplicativeDecrease", settings.throttle().decreaseFactor());
    recovery.put("controlInterval", settings.observation().fastPeriod().toString());
    recovery.put("metricsWindow", settings.observation().sloWindow().toString());
    recovery.put("staleGrace", settings.observation().maxSnapshotAge().toString());
    recovery.put("safeFallbackThrottleMiBps", roundedMiB(settings.throttle().fallbackBytesPerSecond()));
    recovery.put("healthySloRatio", settings.reaction().healthyRatio());
    recovery.put("healthyWindows", settings.reaction().healthyEpochs());
    recovery.put("minimumObservations", settings.observation().minSuccessfulSamples());
    recovery.put("cooldown", settings.reaction().minIncreaseInterval().toString());
    recovery.put("minProgressMiBps", roundedMiB(settings.progress().minBytesPerSecond()));
    if (mode != RecoveryControlSpec.Mode.LEGACY_AIMD) {
      recovery.put("progressFloorMiBps", recovery.path("minThrottleMiBps").longValue());
    } else {
      recovery.put("progressFloorMiBps", Math.max(recovery.path("minThrottleMiBps").longValue(),
          Math.min(recovery.path("minProgressMiBps").longValue(), recovery.path("maxThrottleMiBps").longValue())));
      long stalled = settings.progress().stalledFor().toNanos();
      long period = settings.observation().fastPeriod().toNanos();
      long windows = (stalled - 1) / period + 1;
      if (windows > Integer.MAX_VALUE) {
        throw new IllegalArgumentException("recovery.control.progress.stalledFor exceeds the LEGACY_AIMD window counter range");
      }
      recovery.put("noProgressWindows", (int) windows);
    }
    for (String field : LEGACY_CONTROL_FIELDS) {
      if (supplied.has(field) && !equivalentLegacyField(field, supplied.get(field), recovery.get(field))) {
        throw new IllegalArgumentException("recovery." + field + " conflicts with recovery.control");
      }
    }
  }

  private boolean equivalentLegacyField(String field, JsonNode supplied, JsonNode expected) {
    if (expected.equals(supplied)) return true;
    if (supplied != null && supplied.isIntegralNumber() && expected.isIntegralNumber()) {
      return supplied.bigIntegerValue().equals(expected.bigIntegerValue());
    }
    if (supplied != null && supplied.isNumber() && expected.isFloatingPointNumber()) {
      return Double.isFinite(supplied.doubleValue())
          && Double.compare(supplied.doubleValue(), expected.doubleValue()) == 0;
    }
    if (supplied == null || !supplied.isTextual() || !expected.isTextual()) return false;
    if (!java.util.Set.of("controlInterval", "metricsWindow", "staleGrace", "cooldown").contains(field)) {
      return false;
    }
    try {
      return mapper.treeToValue(supplied, Duration.class).equals(mapper.treeToValue(expected, Duration.class));
    } catch (JsonProcessingException exception) {
      return false;
    }
  }

  private static long roundedMiB(long bytes) {
    return bytes / MIB + (bytes % MIB == 0 ? 0 : 1);
  }

  private static void fillAbsent(ObjectNode target, ObjectNode defaults) {
    defaults.fields().forEachRemaining(entry -> {
      if (!target.has(entry.getKey())) target.set(entry.getKey(), entry.getValue());
    });
  }

  private void applyDefaults(ObjectNode root) {
    if (!root.has("seed")) {
      root.put("seed", 20260910L);
    }
    ObjectNode slo = requiredObject(root, "slo");
    if (!slo.has("maxViolationTime")) {
      slo.put("maxViolationTime", "PT2M");
    }
    if (!slo.has("maxViolationAreaMsSeconds")) {
      slo.put("maxViolationAreaMsSeconds", 1000);
    }
    ObjectNode resources = requiredObject(root, "resources");
    if (!resources.has("schedule")) {
      resources.putArray("schedule");
    }
    ObjectNode recovery = requiredObject(root, "recovery");
    for (String field : new String[] {
        "throttlePolicy", "initialThrottleMiBps", "minThrottleMiBps", "maxThrottleMiBps"}) {
      if (!recovery.hasNonNull(field)) {
        throw new IllegalArgumentException("recovery." + field + " is required and must not be null");
      }
    }
    ObjectNode defaults = mapper.createObjectNode()
        .put("adaptiveThrottleEnabled", "AIMD".equalsIgnoreCase(recovery.get("throttlePolicy").asText()))
        .put("riskOrderingEnabled", true)
        .put("additiveStepMiBps", 5)
        .put("maxChangeMiBps", 20)
        .put("multiplicativeDecrease", 0.7)
        .put("controlInterval", "PT10S")
        .put("metricsWindow", "PT60S")
        .put("staleGrace", "PT30S")
        .put("healthySloRatio", 0.85)
        .put("healthyWindows", 2)
        .put("minimumObservations", 100)
        .put("cooldown", "PT20S")
        .put("progressFloorMiBps", 5)
        .put("minProgressMiBps", 1)
        .put("noProgressWindows", 3)
        .put("requiredCopies", 3)
        .put("requiredDomains", 3);
    defaults.set("safeFallbackThrottleMiBps", recovery.get("initialThrottleMiBps"));
    defaults.fields().forEachRemaining(entry -> {
      if (!recovery.has(entry.getKey())) {
        recovery.set(entry.getKey(), entry.getValue());
      }
    });
    if (!recovery.has("execution")) {
      recovery.putNull("execution");
    } else if (recovery.get("execution") instanceof ObjectNode execution) {
      if (!execution.has("operation")) {
        execution.put("operation", "REBALANCE");
      }
      for (String field : new String[] {"goal", "excludedTopics", "concurrentMovements",
          "maxClusterMovements", "stockConcurrencyAdjusterEnabled", "brokerId", "destinationBrokerIds"}) {
        if (!execution.has(field)) execution.putNull(field);
      }
    }
  }

  private static ObjectNode requiredObject(ObjectNode root, String field) {
    return requiredObject(root, field, field);
  }

  private static ObjectNode requiredObject(ObjectNode root, String field, String path) {
    JsonNode value = root.get(field);
    if (!(value instanceof ObjectNode object)) {
      throw new IllegalArgumentException(path + " must be an object");
    }
    return object;
  }
}
