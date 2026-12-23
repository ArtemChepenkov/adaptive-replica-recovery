package ru.nsu.replicarecovery.runner.results;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.nsu.replicarecovery.model.SourceMarkerV2;

class RequestOutcomeCalculatorTest {
  @TempDir Path directory;
  private static final String HEADER = "timestampEpochMs,sequence,latencyMicros,success,errorClass,bytes,"
      + "schemaVersion,loadSessionId,sourceInstanceId,plannedElapsedNanos,submittedElapsedNanos,completedElapsedNanos,outcome\n";

  @Test void separatesCompletionsFromPlannedCohortAndDoesNotLoseUnsentRequests() throws Exception {
    Path file = directory.resolve("requests.csv");
    Files.writeString(file, HEADER
        + "0,0,11000000,true,,10,2,session,source,0,0,11000000000,SUCCESS\n"
        + "0,1,1000000,true,,10,2,session,source,11000000000,11000000000,12000000000,SUCCESS\n"
        + "0,2,10000000,false,Timeout,10,2,session,source,12000000000,12000000000,22000000000,ERROR\n"
        + "0,3,10000000,false,DrainTimeout,10,2,session,source,13000000000,13000000000,23000000000,UNKNOWN\n");
    var result = new RequestOutcomeCalculator().calculate(file, marker(true, 10, 1, 1), marker(false, 20, 6, 4), true, true);
    assertThat(result.completedInH().completed()).isEqualTo(2);
    assertThat(result.completedInH().errorRate()).isZero();
    assertThat(result.plannedInH().planned()).isEqualTo(5);
    assertThat(result.plannedInH().submitted()).isEqualTo(3);
    assertThat(result.plannedInH().notSubmitted()).isEqualTo(2);
    assertThat(result.plannedInH().unknownAfterDrain()).isEqualTo(3);
    assertThat(result.plannedInH().problemOutcomeRate()).isEqualTo(.8);
    assertThat(result.boundaryUncertain()).isTrue();
    var partial = new RequestOutcomeCalculator().calculate(file, marker(true, 10, 1, 1), marker(false, 20, 6, 4), false, false);
    assertThat(partial.plannedInH().unknownAfterDrain()).isNull();
    assertThat(partial.plannedInH().problemOutcomeRate()).isNull();
    assertThat(partial.plannedInH().unresolvedAtSnapshot()).isEqualTo(3);
  }

  @Test void rejectsDuplicatesAndForeignSourcesInsteadOfDoubleCounting() throws Exception {
    Path file = directory.resolve("requests.csv");
    String row = "0,1,1000000,true,,10,2,session,source,11000000000,11000000000,12000000000,SUCCESS\n";
    Files.writeString(file, HEADER + row + row);
    assertThatThrownBy(() -> new RequestOutcomeCalculator().calculate(file,
        marker(true, 10, 1, 1), marker(false, 20, 6, 4), true, false)).hasMessageContaining("duplicate");
    Files.writeString(file, HEADER + row.replace(",source,", ",other,"));
    assertThatThrownBy(() -> new RequestOutcomeCalculator().calculate(file,
        marker(true, 10, 1, 1), marker(false, 20, 6, 4), true, false)).hasMessageContaining("source");
  }

  @Test void matchesTheSharedPythonHandCalculatedFixture() throws Exception {
    var json = new com.fasterxml.jackson.databind.ObjectMapper().findAndRegisterModules();
    Path fixture = Path.of("../../docs/experiments/coordinated-v2/example-result");
    SourceMarkerV2 start = null, end = null;
    for (String line : Files.readAllLines(fixture.resolve("measurement-markers.jsonl"))) {
      var marker = json.treeToValue(json.readTree(line).path("sourceMarker"), SourceMarkerV2.class);
      if (marker.kind() == SourceMarkerV2.Kind.H_START) start = marker;
      if (marker.kind() == SourceMarkerV2.Kind.H_END) end = marker;
    }
    var result = new RequestOutcomeCalculator().calculate(fixture.resolve("requests.csv"), start, end, true, true);
    var expected = json.readTree(fixture.resolve("expected-metrics.json").toFile()).path("requests");
    assertThat(result.completedInH().completed()).isEqualTo(expected.path("completedInH").path("completed").longValue());
    assertThat(result.completedInH().p99Ms()).isEqualTo(expected.path("completedInH").path("p99Ms").doubleValue());
    assertThat(result.completedInH().successfulRps()).isEqualTo(expected.path("completedInH").path("successfulRps").doubleValue());
    assertThat(result.plannedInH().unknownAfterDrain()).isEqualTo(expected.path("plannedInH").path("unknownAfterDrain").longValue());
    assertThat(result.plannedInH().problemOutcomeRate()).isEqualTo(expected.path("plannedInH").path("problemOutcomeRate").doubleValue());
  }

  @Test void matchesPythonTraceAreaAndLeavesThePartialHorizonMissing() throws Exception {
    var json = new com.fasterxml.jackson.databind.ObjectMapper().findAndRegisterModules();
    Path fixture = Path.of("../../docs/experiments/coordinated-v2/example-result");
    var record = json.readValue(fixture.resolve("experiment.json").toFile(),
        ru.nsu.replicarecovery.runner.domain.ExperimentRecord.class);
    var points = new java.util.ArrayList<V2MetricSample>();
    for (String line : Files.readAllLines(fixture.resolve("metrics-v2.jsonl"))) {
      points.add(json.readValue(line, V2MetricSample.class));
    }
    var result = new MonotonicSummaryCalculator().calculate(record, points, Instant.EPOCH,
        ru.nsu.replicarecovery.runner.domain.ExperimentOutcome.FAILED, "TIMEOUT",
        ru.nsu.replicarecovery.runner.lab.CleanupResult.ok());
    var expected = json.readTree(fixture.resolve("expected-metrics.json").toFile());
    assertThat(result.measurement().violationSeconds()).isEqualTo(expected.path("trace").path("violation_seconds").doubleValue());
    assertThat(result.measurement().latencyAreaMsSeconds()).isEqualTo(expected.path("trace").path("latency_area_ms_s").doubleValue());
    assertThat(result.measurement().missingDurationSeconds()).isEqualTo(10);
    assertThat(result.summary().reason()).isEqualTo("TIMEOUT");
  }

  private static SourceMarkerV2 marker(boolean start, long seconds, long planned, long submitted) {
    return new SourceMarkerV2(2, "session", "source", start ? "start" : "end",
        start ? SourceMarkerV2.Kind.H_START : SourceMarkerV2.Kind.H_END, seconds * 1_000_000_000,
        Instant.EPOCH, planned, submitted);
  }
}
