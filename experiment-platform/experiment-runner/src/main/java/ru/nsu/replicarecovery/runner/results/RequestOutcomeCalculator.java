package ru.nsu.replicarecovery.runner.results;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import org.HdrHistogram.Histogram;
import ru.nsu.replicarecovery.model.SourceMarkerV2;

/** Streams the archive; duplicate detection is bounded to 12.5 MB (100 million source sequences). */
public final class RequestOutcomeCalculator {
  private static final long MAX_SEQUENCE = 100_000_000;
  private static final long MAX_LATENCY_MICROS = 86_400_000_000L;
  public RequestOutcomeSummaryV2 calculate(Path archive, SourceMarkerV2 start, SourceMarkerV2 end,
      boolean drainComplete, boolean boundaryUncertain) throws IOException {
    if (start.kind() != SourceMarkerV2.Kind.H_START || end.kind() != SourceMarkerV2.Kind.H_END
        || !start.loadSessionId().equals(end.loadSessionId()) || !start.sourceInstanceId().equals(end.sourceInstanceId())
        || end.sourceElapsedNanos() <= start.sourceElapsedNanos() || end.plannedBefore() < start.plannedBefore()
        || end.actuallySubmitted() < start.actuallySubmitted()) throw new IllegalArgumentException("invalid source measurement boundaries");
    if (end.actuallySubmitted() > MAX_SEQUENCE) throw new IllegalArgumentException("REQUEST_ANALYSIS_LIMIT");
    BitSet seen = new BitSet();
    long completed = 0, successes = 0, errors = 0, cohortSuccess = 0, cohortErrors = 0, seenSubmitted = 0;
    Histogram latencies = new Histogram(MAX_LATENCY_MICROS, 3);
    try (var reader = Files.newBufferedReader(archive)) {
      String header = reader.readLine();
      if (header == null || !header.endsWith("schemaVersion,loadSessionId,sourceInstanceId,plannedElapsedNanos,submittedElapsedNanos,completedElapsedNanos,outcome")) {
        throw new IllegalArgumentException("raw requests require schemaVersion 2");
      }
      for (String line; (line = reader.readLine()) != null;) {
        List<String> row = fields(line);
        if (row.size() != 13 || !row.get(6).equals("2") || !row.get(7).equals(start.loadSessionId())
            || !row.get(8).equals(start.sourceInstanceId())) throw new IllegalArgumentException("raw request source/schema mismatch");
        long sequence = Long.parseLong(row.get(1));
        if (sequence < 0 || sequence >= MAX_SEQUENCE) throw new IllegalArgumentException("REQUEST_ANALYSIS_LIMIT");
        if (seen.get((int) sequence)) throw new IllegalArgumentException("duplicate raw request sequence");
        seen.set((int) sequence);
        long planned = Long.parseLong(row.get(9)), finished = Long.parseLong(row.get(11));
        Long submitted = row.get(10).isEmpty() ? null : Long.valueOf(row.get(10));
        long latency = Long.parseLong(row.get(2));
        String outcome = row.get(12);
        boolean success = outcome.equals("SUCCESS"), error = outcome.equals("ERROR");
        if ((!success && !error && !outcome.equals("UNKNOWN")) || !row.get(3).equals(Boolean.toString(success))
            || planned < 0 || finished < planned || submitted != null && (submitted < planned || submitted > finished)
            || (success || error) && submitted == null || submitted != null && sequence >= end.actuallySubmitted()
            || latency < 0 || latency > MAX_LATENCY_MICROS || latency != (finished - planned) / 1_000) {
          throw new IllegalArgumentException("invalid raw request outcome/timing or submission after H_END");
        }
        if (sequence < end.actuallySubmitted() && submitted != null) seenSubmitted++;
        boolean inCohort = sequence >= start.plannedBefore() && sequence < end.plannedBefore();
        if (inCohort != (planned >= start.sourceElapsedNanos() && planned < end.sourceElapsedNanos())) {
          throw new IllegalArgumentException("planned sequence and source boundaries disagree");
        }
        if (inCohort) {
          if (success) cohortSuccess++;
          if (error) cohortErrors++;
        }
        if ((success || error) && finished >= start.sourceElapsedNanos() && finished < end.sourceElapsedNanos()) {
          completed++;
          if (error) errors++;
          else { successes++; latencies.recordValue(latency); }
        }
      }
    }
    long plannedCount = end.plannedBefore() - start.plannedBefore();
    long submittedCount = Math.max(0, Math.min(end.actuallySubmitted(), end.plannedBefore()) - start.plannedBefore());
    long notSubmitted = plannedCount - submittedCount;
    long unresolved = plannedCount - cohortSuccess - cohortErrors;
    if (unresolved < notSubmitted) throw new IllegalArgumentException("raw outcomes contradict submitted prefix");
    double seconds = (end.sourceElapsedNanos() - start.sourceElapsedNanos()) / 1_000_000_000.0;
    List<String> flags = new ArrayList<>();
    if (!drainComplete) flags.add("DRAIN_NOT_CONFIRMED");
    if (boundaryUncertain) flags.add("SOURCE_MARKER_TRANSPORT_UNCERTAINTY");
    if (seenSubmitted < end.actuallySubmitted()) flags.add("RAW_SUBMITTED_RECORDS_MISSING");
    boolean rawComplete = seenSubmitted == end.actuallySubmitted();
    return new RequestOutcomeSummaryV2(true, drainComplete, boundaryUncertain, rawComplete, seconds,
        new RequestOutcomeSummaryV2.CompletedInH(completed, successes, errors,
            !rawComplete || completed == 0 ? null : (double) errors / completed, rawComplete ? successes / seconds : null,
            !rawComplete || successes == 0 ? null : latencies.getValueAtPercentile(99) / 1_000.0, "RAW_SUCCESSFUL_HDR_3_DIGITS"),
        new RequestOutcomeSummaryV2.PlannedInH(plannedCount, submittedCount, cohortSuccess, cohortErrors,
            drainComplete ? unresolved : null, notSubmitted, unresolved,
            !drainComplete || plannedCount == 0 ? null : (double) (cohortErrors + unresolved) / plannedCount), flags);
  }

  private static List<String> fields(String line) {
    if (line.length() > 8192) throw new IllegalArgumentException("raw request row too long");
    List<String> result = new ArrayList<>();
    StringBuilder field = new StringBuilder();
    boolean quoted = false;
    for (int i = 0; i < line.length(); i++) {
      char c = line.charAt(i);
      if (c == '"') {
        if (quoted && i + 1 < line.length() && line.charAt(i + 1) == '"') { field.append('"'); i++; }
        else quoted = !quoted;
      } else if (c == ',' && !quoted) { result.add(field.toString()); field.setLength(0); }
      else field.append(c);
    }
    if (quoted) throw new IllegalArgumentException("unclosed raw CSV field");
    result.add(field.toString());
    return result;
  }
}
