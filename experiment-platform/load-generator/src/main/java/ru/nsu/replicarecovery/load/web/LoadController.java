package ru.nsu.replicarecovery.load.web;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import ru.nsu.replicarecovery.load.core.LoadCommand;
import ru.nsu.replicarecovery.load.metrics.LoadMetricsService;
import ru.nsu.replicarecovery.load.metrics.ObservationAccumulator;
import ru.nsu.replicarecovery.load.metrics.LoadMetricsService.LoadStatus;
import ru.nsu.replicarecovery.model.ControlSettingsSnapshot;
import ru.nsu.replicarecovery.model.LoadMetricsSnapshot;
import ru.nsu.replicarecovery.model.ObservationBarrier;
import ru.nsu.replicarecovery.model.ObservationSnapshotV2;
import ru.nsu.replicarecovery.model.SourceMarkerV2;

@RestController
@RequestMapping("/api/load")
public class LoadController {
  private final LoadMetricsService service;

  public LoadController(LoadMetricsService service) {
    this.service = service;
  }

  @PostMapping("/start")
  public ResponseEntity<LoadStatus> start(@RequestBody LoadStartRequest request) {
    request.validate();
    return ResponseEntity.accepted().body(service.start(new LoadCommand(request.load(), request.seed()),
        new ControlSettingsSnapshot(request.slo(), request.recovery()), request.measurement(), request.maxRunDuration()));
  }

  @PostMapping("/stop")
  public ResponseEntity<LoadStatus> stop() {
    LoadStatus status = service.stop();
    return ResponseEntity.status(status.cleanupComplete() ? HttpStatus.OK : HttpStatus.ACCEPTED).body(status);
  }

  @GetMapping("/status")
  public LoadStatus status() {
    return service.status();
  }

  @GetMapping("/metrics/current")
  public LoadMetricsSnapshot current() {
    return service.current();
  }

  @GetMapping("/metrics")
  public List<LoadMetricsSnapshot> metrics() {
    return service.history();
  }

  @GetMapping("/v2/metrics/current")
  public ObservationSnapshotV2 currentV2() {
    return service.currentV2();
  }

  @PostMapping("/v2/barriers")
  public ObservationBarrier captureBarrier(@RequestBody BarrierRequest request) {
    if (request.loadSessionId() == null || request.loadSessionId().isBlank()
        || request.sourceInstanceId() == null || request.sourceInstanceId().isBlank()
        || request.actionGeneration() == null || !request.actionGeneration().isIntegralNumber()
        || !request.actionGeneration().canConvertToLong() || request.actionGeneration().longValue() < 0) {
      throw new IllegalArgumentException("barrier requires session, source and non-negative actionGeneration");
    }
    return service.captureBarrier(request.loadSessionId(), request.sourceInstanceId(), request.actionGeneration().longValue());
  }

  public record BarrierRequest(String loadSessionId, String sourceInstanceId, JsonNode actionGeneration) { }

  @PostMapping("/v2/phases/activate")
  public SourceMarkerV2 activatePhases(@RequestBody PhaseRequest request) {
    return service.activatePhases(text(request.loadSessionId(), "loadSessionId"), text(request.activationId(), "activationId"));
  }

  @PostMapping("/v2/measurement/markers")
  public SourceMarkerV2 measurementMarker(@RequestBody MarkerRequest request) {
    SourceMarkerV2.Kind kind = SourceMarkerV2.Kind.valueOf(text(request.kind(), "kind"));
    if (kind == SourceMarkerV2.Kind.PHASE_ACTIVATION) throw new IllegalArgumentException("use the explicit phase activation endpoint");
    return service.captureMarker(text(request.loadSessionId(), "loadSessionId"), text(request.markerId(), "markerId"), kind);
  }

  private static String text(JsonNode value, String name) {
    if (value == null || !value.isTextual() || value.textValue().isBlank()) throw new IllegalArgumentException(name + " must be text");
    return value.textValue();
  }

  public record PhaseRequest(JsonNode loadSessionId, JsonNode activationId) { }
  public record MarkerRequest(JsonNode loadSessionId, JsonNode markerId, JsonNode kind) { }

  @ExceptionHandler({LoadMetricsService.RunConflictException.class,
      ObservationAccumulator.BarrierConflictException.class})
  public ResponseEntity<Map<String, String>> conflict(RuntimeException exception) {
    return ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of("error", exception.getMessage()));
  }

  @ExceptionHandler({IllegalArgumentException.class, ArithmeticException.class,
      HttpMessageNotReadableException.class})
  public ResponseEntity<Map<String, String>> invalid(RuntimeException exception) {
    return ResponseEntity.badRequest().body(Map.of("error", String.valueOf(exception.getMessage())));
  }

  @ExceptionHandler(RuntimeException.class)
  public ResponseEntity<Map<String, String>> failed(RuntimeException exception) {
    return ResponseEntity.internalServerError().body(Map.of("error", String.valueOf(exception.getMessage())));
  }
}
