package ru.nsu.replicarecovery.model;

import java.util.List;

public record LoadSpec(
    LoadMode mode,
    int messageSizeBytes,
    List<LoadSegment> schedule,
    String clientId,
    String topic,
    List<Integer> targetPartitions) {

  public LoadSpec(LoadMode mode, int messageSizeBytes, List<LoadSegment> schedule) {
    this(mode, messageSizeBytes, schedule, null, null, null);
  }

  public LoadSpec(LoadMode mode, int messageSizeBytes, List<LoadSegment> schedule, String clientId) {
    this(mode, messageSizeBytes, schedule, clientId, null, null);
  }

  public LoadSpec {
    schedule = schedule == null ? null : List.copyOf(schedule);
    if (clientId != null && (clientId.isBlank() || !clientId.matches("[a-zA-Z0-9._-]{1,249}"))) {
      throw new IllegalArgumentException("load.clientId must contain 1–249 letters, digits, '.', '_' or '-'");
    }
    if (topic != null && (!topic.matches("[a-zA-Z0-9._-]{1,249}") || topic.equals(".") || topic.equals(".."))) {
      throw new IllegalArgumentException("load.topic must be a valid Kafka topic name");
    }
    if (targetPartitions != null) {
      if (targetPartitions.isEmpty() || targetPartitions.stream().anyMatch(id -> id == null || id < 0)
          || targetPartitions.stream().distinct().count() != targetPartitions.size()) {
        throw new IllegalArgumentException("load.targetPartitions must contain distinct non-negative partition IDs");
      }
      targetPartitions = List.copyOf(targetPartitions);
    }
  }

  public String effectiveClientId(boolean versionTwo) {
    return clientId != null ? clientId : versionTwo ? "replica-recovery-v2" : null;
  }
}

