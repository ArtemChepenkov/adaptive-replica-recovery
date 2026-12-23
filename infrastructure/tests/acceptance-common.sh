#!/usr/bin/env bash
# Side-effect-free helpers only. The calling driver owns directories and traps.

get() { curl -fsS --connect-timeout 3 --max-time 12 "$1"; }

windows_path() {
  local path=$1 drive tail
  if [[ "$path" =~ ^/mnt/([a-zA-Z])/(.*)$ ]]; then
    # Drive mounts have a known spelling; do not require a live Windows interop request.
    drive=${BASH_REMATCH[1]^^}
    tail=${BASH_REMATCH[2]//\//\\}
    printf '%s:\\%s\n' "$drive" "$tail"
  else
    wslpath -w "$path"
  fi
}

kafka() {
  "${compose[@]}" exec -T -e KAFKA_HEAP_OPTS=-Xmx128m broker-1 "/opt/kafka/bin/kafka-$1.sh" \
    --bootstrap-server broker-1:9092 "${@:2}"
}

terminal() { jq -e '.state == "COMPLETED" or .state == "FAILED" or .state == "CANCELLED"' "$1" >/dev/null; }

wait_model() {
  local proof=$1 goal=$2 attempt partitions
  partitions=$(jq '[.topics[].partitions | length] | add' "$proof/fixture.json")
  for attempt in {1..90}; do
    if get "$cc/state?json=true" > "$proof/model-ready.json" &&
      jq -e --arg goal "$goal" --argjson n "$partitions" \
        '.ExecutorState.state == "NO_TASK_IN_PROGRESS" and (($goal | split(",")) - .AnalyzerState.readyGoals | length == 0)
        and .MonitorState.numTotalPartitions >= ($n + 15) and .MonitorState.numValidPartitions >= $n' \
        "$proof/model-ready.json" >/dev/null; then return 0; fi
    sleep 3
  done
  echo "Cruise Control did not build a model for $goal" >&2
  return 1
}
