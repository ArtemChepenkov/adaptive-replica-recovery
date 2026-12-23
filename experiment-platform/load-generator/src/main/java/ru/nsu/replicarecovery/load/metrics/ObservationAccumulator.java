package ru.nsu.replicarecovery.load.metrics;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import org.HdrHistogram.Histogram;
import ru.nsu.replicarecovery.load.core.OpenLoopLoadEngine;
import ru.nsu.replicarecovery.model.ControlSettingsSnapshot;
import ru.nsu.replicarecovery.model.ObservationBarrier;
import ru.nsu.replicarecovery.model.ObservationSnapshotV2;

/** A bounded source-local window; HTTP reads the published snapshot rather than sampling it. */
public final class ObservationAccumulator {
  private static final ObjectMapper JSON = new ObjectMapper().findAndRegisterModules()
      .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
      .disable(SerializationFeature.WRITE_DURATIONS_AS_TIMESTAMPS);
  private final String sessionId;
  private final String sourceId;
  private final ControlSettingsSnapshot settings;
  private final PendingRequestTracker pending;
  private final Supplier<OpenLoopLoadEngine.Counters> counters;
  private final int maxObservations;
  private final long windowNanos;
  private final long epochNanos;
  private final long targetAgeNanos;
  private final String controlHash;
  private final Deque<RequestObservation> observations = new ArrayDeque<>();
  private final Deque<ObservationSnapshotV2.Epoch> epochs = new ArrayDeque<>();
  private final Deque<ObservationSnapshotV2.Epoch> postBarrierEpochs = new ArrayDeque<>();
  private final Deque<ObservationBarrier> barriers = new ArrayDeque<>();
  private ObservationBarrier barrier;
  private ObservationSnapshotV2 published;
  private OpenLoopLoadEngine.Counters previousCounters = new OpenLoopLoadEngine.Counters(0, 0, 0, 0, 0);
  private ObservationSnapshotV2.Rates lastEpochRates;
  private long lastSourceNanos;
  private long latestCompletionNanos;
  private long lastEpochEnd;
  private long nextEpochSequence;
  private long lastGapSequence = -1;
  private long lastDroppedCompletion = -1;
  private long lastLateCompletion = -1;
  private long revision;
  private long publishedRevision = -1;
  private Map<String, Double> producerDiagnostics = Map.of();

  public synchronized void producerDiagnostics(Map<String, Double> value) {
    var copy = Map.copyOf(value);
    copy.forEach((key, number) -> {
      if (key.isBlank() || !Double.isFinite(number) || number < 0) {
        throw new IllegalArgumentException("producer diagnostics require named non-negative finite values");
      }
    });
    if (!producerDiagnostics.equals(copy)) {
      producerDiagnostics = copy;
      revision++;
    }
  }

  public ObservationAccumulator(String sessionId, String sourceId, ControlSettingsSnapshot settings,
      PendingRequestTracker pending, Supplier<OpenLoopLoadEngine.Counters> counters,
      int maxObservations) {
    if (sessionId == null || sessionId.isBlank() || sourceId == null || sourceId.isBlank()
        || settings == null || settings.slo() == null || settings.recovery() == null
        || settings.recovery().control() == null || pending == null || counters == null || maxObservations <= 0) {
      throw new IllegalArgumentException("V2 observation source requires session, settings, pending, counters and a positive buffer cap");
    }
    settings.recovery().control().validate(Integer.MAX_VALUE);
    this.sessionId = sessionId;
    this.sourceId = sourceId;
    this.settings = settings;
    this.pending = pending;
    this.counters = counters;
    this.maxObservations = maxObservations;
    windowNanos = settings.recovery().control().observation().sloWindow().toNanos();
    epochNanos = settings.recovery().control().observation().epoch().toNanos();
    double targetNanos = settings.slo().produceP99Ms() * 1_000_000;
    if (!Double.isFinite(targetNanos) || targetNanos < 1 || targetNanos > Long.MAX_VALUE) {
      throw new IllegalArgumentException("produceP99Ms must fit a positive nanosecond pending-age target");
    }
    targetAgeNanos = (long) Math.ceil(targetNanos);
    controlHash = canonicalHash(settings);
  }

  public synchronized void record(RequestObservation observation) {
    if (observation.schemaVersion() != 2 || !sessionId.equals(observation.loadSessionId())
        || !sourceId.equals(observation.sourceInstanceId())) {
      throw new IllegalArgumentException("observation must belong to this source session");
    }
    // A local drain deadline closes bookkeeping, not a producer callback outcome.
    if (observation.outcome() == RequestObservation.Outcome.UNKNOWN) return;
    long completed = observation.completedElapsedNanos();
    latestCompletionNanos = Math.max(latestCompletionNanos, completed);
    long cutoff = Math.max(latestCompletionNanos, lastSourceNanos) - windowNanos;
    discardExpired(cutoff);
    if (completed >= cutoff) {
      if (observations.size() == maxObservations) {
        lastDroppedCompletion = Math.max(lastDroppedCompletion,
            observations.removeFirst().completedElapsedNanos());
      }
      observations.addLast(observation);
    }
    if (completed < lastEpochEnd && lastEpochEnd - completed > epochNanos) {
      lastLateCompletion = Math.max(lastLateCompletion, completed);
    }
    revision++;
  }

  public synchronized ObservationBarrier captureBarrier(long generation, long nowNanos, Instant utc) {
    if (generation < 0) throw new IllegalArgumentException("actionGeneration must be non-negative");
    if (barrier != null && generation < barrier.actionGeneration()) {
      throw new BarrierConflictException("actionGeneration precedes the current barrier");
    }
    if (barrier != null && generation == barrier.actionGeneration()) return barrier;
    requireSourceTime(nowNanos, utc);
    barrier = new ObservationBarrier(sessionId, sourceId, generation, nowNanos, utc);
    barriers.addLast(barrier);
    int limit = settings.recovery().control().observation().maxRetainedBarriers();
    while (barriers.size() > limit) barriers.removeFirst();
    postBarrierEpochs.clear();
    revision++;
    return barrier;
  }

  /** The supplied elapsed clock is read under the same monitor as record classification. */
  public synchronized ObservationBarrier captureBarrier(long generation, LongSupplier nanos, Clock utc) {
    return captureBarrier(generation, nanos.getAsLong(), utc.instant());
  }

  public synchronized ObservationSnapshotV2 snapshot(LongSupplier nanos, Clock utc) {
    return snapshot(nanos.getAsLong(), utc.instant());
  }

  public synchronized ObservationSnapshotV2 snapshot(long nowNanos, Instant utc) {
    OpenLoopLoadEngine.Counters totals = counters.get();
    nowNanos = Math.max(nowNanos, totals.elapsedNanos());
    requireSourceTime(nowNanos, utc);
    if (published != null && published.sourceElapsedNanos() == nowNanos && publishedRevision == revision) {
      return published;
    }
    long cutoff = nowNanos - windowNanos;
    discardExpired(cutoff);
    // Callback delivery order may differ from completion time. Remove expired entries
    // behind a newer head during sampling, without scanning the buffer on every record.
    final long windowCutoff = cutoff;
    observations.removeIf(observation -> observation.completedElapsedNanos() < windowCutoff);
    boolean closeEpoch = nowNanos - lastEpochEnd >= epochNanos;
    Stats global = new Stats();
    Stats cohort = new Stats();
    Stats epoch = new Stats();
    Stats postEpoch = new Stats();
    for (RequestObservation observation : observations) {
      long completed = observation.completedElapsedNanos();
      boolean afterBarrier = barrier != null
          && observation.plannedElapsedNanos() > barrier.plannedAfterElapsedNanos();
      if (completed >= cutoff && completed <= nowNanos) {
        global.add(observation);
        if (afterBarrier) cohort.add(observation);
      }
      if (closeEpoch && completed >= lastEpochEnd && completed < nowNanos) {
        epoch.add(observation);
        if (afterBarrier) postEpoch.add(observation);
      }
    }
    PendingRequestTracker.Sample waiting;
    if (closeEpoch) {
      waiting = pending.sample(nowNanos, barrier == null ? -1 : barrier.plannedAfterElapsedNanos(), targetAgeNanos);
      long interval = nowNanos - lastEpochEnd;
      if (interval > epochNanos && interval - epochNanos > epochNanos) lastGapSequence = nextEpochSequence;
      epochs.addLast(new ObservationSnapshotV2.Epoch(nextEpochSequence, lastEpochEnd, nowNanos,
          epoch.aggregate(), waiting.newlyOverdue()));
      if (barrier != null) {
        postBarrierEpochs.addLast(new ObservationSnapshotV2.Epoch(nextEpochSequence, lastEpochEnd, nowNanos,
            postEpoch.aggregate(), waiting.newlyOverdue()));
      }
      int limit = settings.recovery().control().observation().maxRetainedEpochs();
      while (epochs.size() > limit) epochs.removeFirst();
      while (postBarrierEpochs.size() > limit) postBarrierEpochs.removeFirst();
      lastEpochEnd = nowNanos;
      nextEpochSequence++;
    } else {
      waiting = pending.peek(nowNanos);
    }
    List<String> quality = new ArrayList<>();
    if (global.successful < settings.recovery().control().observation().minSuccessfulSamples()) {
      quality.add("INSUFFICIENT_OBSERVATIONS");
    }
    if (nowNanos < windowNanos) quality.add("WINDOW_WARMUP");
    if (barrier != null && cohort.successful < settings.recovery().control().observation().minSuccessfulSamples()) {
      quality.add("INSUFFICIENT_POST_BARRIER_OBSERVATIONS");
    }
    if (lastDroppedCompletion >= 0 && lastDroppedCompletion >= cutoff) quality.add("OBSERVATION_BUFFER_OVERFLOW");
    if (lastLateCompletion >= 0 && lastLateCompletion >= cutoff) quality.add("LATE_OBSERVATIONS");
    if (lastGapSequence >= 0 && nextEpochSequence - lastGapSequence <= 2) quality.add("EPOCH_HISTORY_GAP");
    // Publishing a barrier can happen microseconds after an ordinary sample. Rates
    // describe the last closed epoch, not that arbitrary HTTP-induced interval.
    if (closeEpoch) {
      long span = nowNanos - previousCounters.elapsedNanos();
      lastEpochRates = new ObservationSnapshotV2.Rates(totals.planned(), totals.actuallySubmitted(), totals.completed(),
          totals.successful(), rate(totals.planned(), previousCounters.planned(), span),
          rate(totals.actuallySubmitted(), previousCounters.actuallySubmitted(), span),
          rate(totals.completed(), previousCounters.completed(), span),
          rate(totals.successful(), previousCounters.successful(), span));
      previousCounters = new OpenLoopLoadEngine.Counters(totals.planned(), totals.actuallySubmitted(),
          totals.completed(), totals.successful(), nowNanos);
    }
    if (lastEpochRates == null) quality.add("RATE_INTERVAL_UNAVAILABLE");
    var rates = new ObservationSnapshotV2.Rates(totals.planned(), totals.actuallySubmitted(), totals.completed(),
        totals.successful(), lastEpochRates == null ? 0 : lastEpochRates.offeredRps(),
        lastEpochRates == null ? 0 : lastEpochRates.submittedRps(),
        lastEpochRates == null ? 0 : lastEpochRates.completedRps(),
        lastEpochRates == null ? 0 : lastEpochRates.successfulRps());
    published = new ObservationSnapshotV2(2, sessionId, sourceId,
        published == null ? 0 : published.snapshotSequence() + 1, utc, nowNanos, controlHash, settings,
        global.aggregate(), List.copyOf(epochs), rates,
        new ObservationSnapshotV2.Pending(waiting.count(), waiting.oldestAgeNanos()), barrier,
        barrier == null ? null : cohort.aggregate(), List.copyOf(postBarrierEpochs), producerDiagnostics, quality);
    publishedRevision = revision;
    return published;
  }

  synchronized int retainedObservationCount() { return observations.size(); }
  synchronized int retainedEpochCount() { return epochs.size(); }
  synchronized int retainedBarrierCount() { return barriers.size(); }
  String controlHash() { return controlHash; }

  private void requireSourceTime(long nanos, Instant utc) {
    if (nanos < lastSourceNanos || utc == null) {
      throw new IllegalArgumentException("source elapsed time must not regress and UTC must be present");
    }
    lastSourceNanos = nanos;
  }

  private void discardExpired(long cutoff) {
    while (!observations.isEmpty() && observations.peekFirst().completedElapsedNanos() < cutoff) {
      observations.removeFirst();
    }
  }

  private static double rate(long current, long previous, long nanos) {
    return nanos <= 0 ? 0 : Math.max(0, current - previous) * 1_000_000_000.0 / nanos;
  }

  private static String canonicalHash(ControlSettingsSnapshot settings) {
    JsonNode tree = JSON.valueToTree(settings);
    var document = new TreeMap<String, Object>();
    document.put("control", sorted(tree.get("recovery").get("control")));
    document.put("slo", sorted(tree.get("slo")));
    try {
      return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(JSON.writeValueAsBytes(document)));
    } catch (JsonProcessingException | NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("cannot canonicalize normalized control settings", impossible);
    }
  }

  private static Object sorted(JsonNode node) {
    if (node.isObject()) {
      var result = new TreeMap<String, Object>();
      node.fields().forEachRemaining(field -> result.put(field.getKey(), sorted(field.getValue())));
      return result;
    }
    if (node.isArray()) {
      var result = new ArrayList<>();
      node.forEach(value -> result.add(sorted(value)));
      return result;
    }
    return node;
  }

  public static final class BarrierConflictException extends IllegalStateException {
    public BarrierConflictException(String message) { super(message); }
  }

  private static final class Stats {
    final Histogram latencies = new Histogram(3);
    final Map<String, Long> errors = new TreeMap<>();
    long completed;
    long successful;
    double latencySumMicros;

    void add(RequestObservation observation) {
      completed++;
      if (observation.success()) {
        successful++;
        latencySumMicros += observation.latencyMicros();
        latencies.recordValue(observation.latencyMicros());
      } else {
        errors.merge(observation.errorClass() == null ? "UNKNOWN_ERROR" : observation.errorClass(), 1L, Long::sum);
      }
    }

    ObservationSnapshotV2.Aggregates aggregate() {
      return new ObservationSnapshotV2.Aggregates(completed, successful, completed - successful,
          percentile(50), percentile(95), percentile(99),
          successful == 0 ? null : latencySumMicros / successful / 1000, errors);
    }

    Double percentile(double rank) {
      return successful == 0 ? null : latencies.getValueAtPercentile(rank) / 1000.0;
    }
  }
}
