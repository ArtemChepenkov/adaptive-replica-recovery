package ru.nsu.replicarecovery.model;

import java.time.Duration;

/** Explicit version-two controls; rates are bytes/second and concurrency counts movement tasks. */
public record RecoveryControlSpec(
    Mode mode,
    Throttle throttle,
    Concurrency concurrency,
    Observation observation,
    Reaction reaction,
    Progress progress) {
  private static final long MIB = 1024L * 1024;
  private static final String ROOT = "recovery.control.";

  public enum Mode { COORDINATED, COORDINATED_RATE_ONLY, FIXED, STOCK, LEGACY_AIMD }

  public record Throttle(long initialBytesPerSecond, long minBytesPerSecond,
      long maxBytesPerSecond, long fallbackBytesPerSecond, long additiveStepBytesPerSecond,
      double startupMultiplier, double decreaseFactor,
      long maxIncreaseStepBytesPerSecond, long maxDecreaseStepBytesPerSecond) { }

  public record Concurrency(int initial, int min, int max, int step, Duration period,
      Duration probeWindow, int minProgressSamples, double minGainRatio,
      double maxOfferedRpsChangeRatio, double saturationRatio, int saturationSamples) { }

  public record Observation(Duration fastPeriod, Duration epoch, Duration sloWindow,
      long minSuccessfulSamples, long minEpochSamples, Duration maxSnapshotAge,
      int maxRetainedEpochs, int maxRetainedBarriers) { }

  public record Reaction(double healthyRatio, int healthyEpochs, Duration shortEwma,
      Duration longEwma, double trendRatio, int trendEpochs, int earlyErrorCount,
      int minErrorEpochCompletions, int newlyOverdueCount, Duration settleTime,
      Duration minIncreaseInterval, boolean startupEnabled, boolean earlySignalsEnabled) { }

  public record Progress(long minBytesPerSecond, Duration stalledFor) { }

  /** Initial pilot revision, not calibrated values or replacements for schema-one defaults. */
  public static RecoveryControlSpec pilotDefaults(Mode mode) {
    boolean fixedConcurrency = mode == Mode.COORDINATED_RATE_ONLY;
    boolean legacy = mode == Mode.LEGACY_AIMD;
    return new RecoveryControlSpec(mode,
        new Throttle(MIB, MIB, 4 * MIB, MIB, (legacy ? 5 : 1) * MIB, 2, .7,
            (legacy ? 20 : 2) * MIB, (legacy ? 20 : 2) * MIB),
        new Concurrency(2, fixedConcurrency ? 2 : 1, fixedConcurrency ? 2 : 6, 1,
            Duration.ofSeconds(15), Duration.ofSeconds(15), 3, .1, .2, .9, 2),
        new Observation(Duration.ofSeconds(legacy ? 10 : 2), Duration.ofSeconds(2), Duration.ofSeconds(legacy ? 60 : 15),
            100, 20, Duration.ofSeconds(legacy ? 30 : 6), 64, 8),
        new Reaction(.85, 2, Duration.ofSeconds(4), Duration.ofSeconds(20), 1.25,
            2, 3, 20, 3, Duration.ofSeconds(legacy ? 20 : 4), Duration.ofSeconds(legacy ? 20 : 4), true, true),
        new Progress(MIB, Duration.ofSeconds(legacy ? 30 : 20)));
  }

  public void validate(int hardMax) {
    require(mode != null, ROOT + "mode is required");
    require(throttle != null, ROOT + "throttle is required");
    require(concurrency != null, ROOT + "concurrency is required");
    require(observation != null, ROOT + "observation is required");
    require(reaction != null, ROOT + "reaction is required");
    require(progress != null, ROOT + "progress is required");
    validateThrottle();
    validateConcurrency(hardMax);
    validateObservation();
    validateReaction();
    positive(progress.minBytesPerSecond(), ROOT + "progress.minBytesPerSecond");
    positiveDuration(progress.stalledFor(), ROOT + "progress.stalledFor");
  }

  private void validateThrottle() {
    String path = ROOT + "throttle.";
    positive(throttle.minBytesPerSecond(), path + "minBytesPerSecond");
    require(throttle.maxBytesPerSecond() >= throttle.minBytesPerSecond(),
        path + "maxBytesPerSecond must be at least minBytesPerSecond");
    require(inRateBounds(throttle.initialBytesPerSecond()),
        path + "initialBytesPerSecond must be between minBytesPerSecond and maxBytesPerSecond");
    require(inRateBounds(throttle.fallbackBytesPerSecond()),
        path + "fallbackBytesPerSecond must be between minBytesPerSecond and maxBytesPerSecond");
    positive(throttle.additiveStepBytesPerSecond(), path + "additiveStepBytesPerSecond");
    positive(throttle.maxIncreaseStepBytesPerSecond(), path + "maxIncreaseStepBytesPerSecond");
    positive(throttle.maxDecreaseStepBytesPerSecond(), path + "maxDecreaseStepBytesPerSecond");
    require(Double.isFinite(throttle.startupMultiplier()) && throttle.startupMultiplier() > 1,
        path + "startupMultiplier must be finite and greater than 1");
    require(Double.isFinite(throttle.decreaseFactor())
        && throttle.decreaseFactor() > 0 && throttle.decreaseFactor() < 1,
        path + "decreaseFactor must be finite and between 0 and 1");
  }

  private void validateConcurrency(int hardMax) {
    String path = ROOT + "concurrency.";
    positive(hardMax, path + "hardMax");
    positive(concurrency.min(), path + "min");
    require(concurrency.max() >= concurrency.min() && concurrency.max() <= hardMax,
        path + "max must be between min and the hard cluster limit");
    require(concurrency.initial() >= concurrency.min() && concurrency.initial() <= concurrency.max(),
        path + "initial must be between min and max");
    require(concurrency.step() == 1, path + "step must equal 1 for coordinated-v2");
    positiveDuration(concurrency.period(), path + "period");
    positiveDuration(concurrency.probeWindow(), path + "probeWindow");
    require(concurrency.minProgressSamples() >= 3, path + "minProgressSamples must be at least 3");
    positiveFinite(concurrency.minGainRatio(), path + "minGainRatio");
    positiveFinite(concurrency.maxOfferedRpsChangeRatio(), path + "maxOfferedRpsChangeRatio");
    unitRatio(concurrency.saturationRatio(), path + "saturationRatio");
    positive(concurrency.saturationSamples(), path + "saturationSamples");
    if (mode == Mode.COORDINATED_RATE_ONLY) {
      require(concurrency.min() == concurrency.initial() && concurrency.max() == concurrency.initial(),
          path + "min and max must equal initial for COORDINATED_RATE_ONLY");
    }
  }

  private void validateObservation() {
    String path = ROOT + "observation.";
    positiveDuration(observation.fastPeriod(), path + "fastPeriod");
    long epochNanos = positiveDuration(observation.epoch(), path + "epoch");
    long windowNanos = positiveDuration(observation.sloWindow(), path + "sloWindow");
    positiveDuration(observation.maxSnapshotAge(), path + "maxSnapshotAge");
    positive(observation.minSuccessfulSamples(), path + "minSuccessfulSamples");
    positive(observation.minEpochSamples(), path + "minEpochSamples");
    long minimumEpochs = (windowNanos - 1) / epochNanos + 1;
    require(observation.maxRetainedEpochs() > 0 && observation.maxRetainedEpochs() >= minimumEpochs,
        path + "maxRetainedEpochs must retain the full sloWindow");
    positive(observation.maxRetainedBarriers(), path + "maxRetainedBarriers");
  }

  private void validateReaction() {
    String path = ROOT + "reaction.";
    unitRatio(reaction.healthyRatio(), path + "healthyRatio");
    positive(reaction.healthyEpochs(), path + "healthyEpochs");
    positiveDuration(reaction.shortEwma(), path + "shortEwma");
    positiveDuration(reaction.longEwma(), path + "longEwma");
    require(reaction.shortEwma().compareTo(reaction.longEwma()) < 0,
        path + "shortEwma must be less than longEwma");
    require(Double.isFinite(reaction.trendRatio()) && reaction.trendRatio() > 1,
        path + "trendRatio must be finite and greater than 1");
    positive(reaction.trendEpochs(), path + "trendEpochs");
    positive(reaction.earlyErrorCount(), path + "earlyErrorCount");
    positive(reaction.minErrorEpochCompletions(), path + "minErrorEpochCompletions");
    positive(reaction.newlyOverdueCount(), path + "newlyOverdueCount");
    positiveDuration(reaction.settleTime(), path + "settleTime");
    positiveDuration(reaction.minIncreaseInterval(), path + "minIncreaseInterval");
  }

  private boolean inRateBounds(long value) {
    return value >= throttle.minBytesPerSecond() && value <= throttle.maxBytesPerSecond();
  }

  static long positiveDuration(Duration value, String path) {
    require(value != null && !value.isZero() && !value.isNegative(), path + " must be positive");
    try {
      return value.toNanos();
    } catch (ArithmeticException exception) {
      throw new IllegalArgumentException(path + " must fit in monotonic nanoseconds", exception);
    }
  }

  private static void positive(long value, String path) {
    require(value > 0, path + " must be positive");
  }

  private static void positiveFinite(double value, String path) {
    require(Double.isFinite(value) && value > 0, path + " must be finite and positive");
  }

  private static void unitRatio(double value, String path) {
    require(Double.isFinite(value) && value > 0 && value <= 1,
        path + " must be finite and between 0 and 1");
  }

  private static void require(boolean condition, String message) {
    if (!condition) throw new IllegalArgumentException(message);
  }
}
