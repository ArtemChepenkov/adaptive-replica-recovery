#!/usr/bin/env bash
# Sequential V2 technical acceptance. This driver is never sourced as a library.
set -euo pipefail
ROOT=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
PYTHON=${PYTHON:-python3}
case_name='' output='' offline=false fake_evidence='' lifecycle_evidence=''
payload_mib=192 timeout_seconds=900 rate_revision=r2 concurrency_revision=original source_revision=original conflict_revision=original
usage() {
  cat <<'HELP'
Usage: coordinated-acceptance.sh --case NAME|all --output NEW_RESULTS_DIR [--plan]
  NAME: rate-up-down, concurrency-up-down, draining, stale, source-lost, source-restart, conflict,
        partial-apply, stop-restart, legacy, ui
  --plan                    Validate and print the serial plan without Docker or writes.
  --payload-mib N           Seed logical payload, 1..4096 MiB (default 192).
  --timeout-seconds N       Per-experiment watchdog, 30..1800 (default 900).
  --rate-revision r2|r3     r3 adds a calibrated network step; r2 preserves the original technical input.
  --concurrency-revision original|r1|r2  r2 isolates a single C step with constant load; original/r1 are preserved.
  --source-revision original|r1  r1 isolates stale/source-lost with constant load; other cases are unchanged.
  --conflict-revision original|r1  r1 isolates the actual-minimum conflict with light constant traffic.
  --fake-evidence FILE      Reviewed FAKE_BACKEND evidence for partial-apply only.
  --lifecycle-evidence FILE Verified deterministic worker/callback JUnit capsule.
All cases run serially; unavailable/failed cases remain failed in the index.
No comparative performance result is implied by a technical PASS.
HELP
}
while [[ $# -gt 0 ]]; do
  case "$1" in
    --help|-h) usage; exit 0 ;;
    --case|--output|--payload-mib|--timeout-seconds|--fake-evidence|--lifecycle-evidence|--rate-revision|--concurrency-revision|--source-revision|--conflict-revision)
      [[ $# -ge 2 && -n "$2" ]] || { usage >&2; exit 2; }
      case "$1" in
        --case) case_name=$2 ;; --output) output=$2 ;;
        --payload-mib) payload_mib=$2 ;; --timeout-seconds) timeout_seconds=$2 ;;
        --rate-revision) rate_revision=$2 ;;
        --concurrency-revision) concurrency_revision=$2 ;;
        --source-revision) source_revision=$2 ;;
        --conflict-revision) conflict_revision=$2 ;;
        --fake-evidence) fake_evidence=$2 ;;
        --lifecycle-evidence) lifecycle_evidence=$2 ;;
      esac; shift 2 ;;
    --plan) offline=true; shift ;;
    *) usage >&2; exit 2 ;;
  esac
done
[[ -n "$case_name" && -n "$output" ]] || { usage >&2; exit 2; }
[[ "$payload_mib" =~ ^[1-9][0-9]{0,3}$ ]] && (( payload_mib <= 4096 )) || { echo 'payload bound: 1..4096 MiB' >&2; exit 2; }
[[ "$timeout_seconds" =~ ^[1-9][0-9]{0,3}$ ]] && (( timeout_seconds >= 30 && timeout_seconds <= 1800 )) || { echo 'timeout bound: 30..1800 seconds' >&2; exit 2; }
[[ "$rate_revision" == r2 || "$rate_revision" == r3 ]] || { echo 'rate revision: r2 or r3' >&2; exit 2; }
[[ "$concurrency_revision" == original || "$concurrency_revision" == r1 || "$concurrency_revision" == r2 ]] || { echo 'concurrency revision: original, r1 or r2' >&2; exit 2; }
[[ "$source_revision" == original || "$source_revision" == r1 ]] || { echo 'source revision: original or r1' >&2; exit 2; }
[[ "$conflict_revision" == original || "$conflict_revision" == r1 ]] || { echo 'conflict revision: original or r1' >&2; exit 2; }
[[ "$output" == /* || "$output" =~ ^[A-Za-z]:/ ]] || output="$ROOT/$output"
output=$(realpath -m -- "$output")
collector="$ROOT/infrastructure/tests/coordinated-collect.py"
checker="$ROOT/infrastructure/tests/coordinated-check.py"
profile="$ROOT/infrastructure/scenarios/coordinated-v2/acceptance.yaml"
if [[ -n "$fake_evidence" ]]; then
  [[ -f "$fake_evidence" && -r "$fake_evidence" ]] || { echo 'Fake evidence file is missing.' >&2; exit 2; }
  "$PYTHON" "$collector" verify-partial --case partial-apply --output "$output" --proof "$fake_evidence" >/dev/null || exit 2
fi
plan=$("$PYTHON" "$collector" plan --case "$case_name" --output "$output" --profile "$profile" --rate-revision "$rate_revision" --concurrency-revision "$concurrency_revision" --source-revision "$source_revision" --conflict-revision "$conflict_revision") || { printf '%s\n' "$plan" >&2; exit 2; }
if [[ -n "$lifecycle_evidence" ]]; then
  "$PYTHON" "$collector" verify-lifecycle --case stop-restart --output "$output" --proof "$lifecycle_evidence" >/dev/null || exit 2
fi
if [[ "$offline" == true ]]; then printf '%s\n' "$plan"; exit 0; fi
[[ "$case_name" == partial-apply || $(uname -s) == Linux ]] || { echo 'Physical execution requires Linux/WSL. --plan is offline.' >&2; exit 2; }
tools=(jq sha256sum)
[[ "$case_name" == partial-apply ]] || tools+=(curl docker timeout)
for tool in "${tools[@]}"; do command -v "$tool" >/dev/null || exit 2; done
mkdir -p -- "$(dirname -- "$output")"
mkdir -- "$output"
printf '%s\n' "$plan" > "$output/plan.json"
source "$ROOT/infrastructure/tests/acceptance-common.sh"
source "$ROOT/infrastructure/tests/acceptance-runtime.sh"
active_id='' compose=() overall=0 ACCEPTANCE_READBACK_PID='' ACCEPTANCE_RUNTIME_DIR=''
ACCEPTANCE_OBSERVER_PID='' ACCEPTANCE_OBSERVER_PROOF=''
unset RUNNER_API_URL ACCEPTANCE_RUNNER_PID
finish_readback() {
  if [[ -n "$ACCEPTANCE_READBACK_PID" ]]; then
    wait "$ACCEPTANCE_READBACK_PID" || true
    ACCEPTANCE_READBACK_PID=''
  fi
}
stop_rate_observer() {
  [[ -n "$ACCEPTANCE_OBSERVER_PID" ]] || return 0
  local pid=$ACCEPTANCE_OBSERVER_PID proof=$ACCEPTANCE_OBSERVER_PROOF code=0 gone=false
  touch "$proof/observer.stop"
  for _ in {1..80}; do kill -0 "$pid" 2>/dev/null || break; sleep .1; done
  if kill -0 "$pid" 2>/dev/null; then
    kill -TERM -- "-$pid" 2>/dev/null || true
    for _ in {1..30}; do kill -0 -- "-$pid" 2>/dev/null || break; sleep .1; done
    kill -KILL -- "-$pid" 2>/dev/null || true
    code=1
  fi
  wait "$pid" || code=1
  if kill -0 -- "-$pid" 2>/dev/null; then
    kill -KILL -- "-$pid" 2>/dev/null || true
    code=1
  else gone=true; fi
  jq -n --argjson exit "$code" --argjson gone "$gone" '{exitCode:$exit,processGroupGone:$gone}' > "$proof/observer-process-cleanup.json"
  ACCEPTANCE_OBSERVER_PID='' ACCEPTANCE_OBSERVER_PROOF=''
  (( code == 0 )) && [[ "$gone" == true ]] && jq -e '.passed==true and .helperClosed==true and .stopRequested==true' "$proof/observer-summary.json" >/dev/null
}
start_rate_observer() {
  local proof=$1 java=${TASK14_JAVA:-java} compiler classpath classes cc_jar=${TASK14_CRUISE_CONTROL_JAR:-}
  command -v setsid >/dev/null || return 1
  compiler=$(dirname -- "$java")/javac
  [[ "$java" == */* ]] || compiler=$(command -v javac)
  classpath=${TASK15_OBSERVER_CLASSPATH:-$ROOT/cruise-control/cruise-control/build/dependant-libs/*}
  [[ -z "$cc_jar" || -n ${TASK15_OBSERVER_CLASSPATH:-} ]] || classpath="$(dirname -- "$cc_jar")/../dependant-libs/*"
  classes="$proof/observer-classes"
  mkdir -- "$classes" || return 1
  "$compiler" -cp "$classpath" -d "$classes" "$ROOT/infrastructure/tests/KafkaRecoveryObserver.java" > "$proof/observer-compile.log" 2>&1 || return 1
  "$PYTHON" - "$classpath" "$classes" <<'PY' > "$proof/observer-dependencies.json" || return 1
import glob,hashlib,json,pathlib,sys
files=sorted(glob.glob(sys.argv[1]))+sorted(glob.glob(sys.argv[2]+'/*.class'))
if not files: raise ValueError('observer dependencies unavailable')
print(json.dumps([{'path':name,'sha256':hashlib.sha256(pathlib.Path(name).read_bytes()).hexdigest()} for name in files]))
PY
  setsid "$PYTHON" "$ROOT/infrastructure/tests/fast_recovery_observer.py" --cc-url "$cc/recovery_control?json=true" \
    --bootstrap "$RUNNER_KAFKA_BOOTSTRAP_SERVERS" --java "$java" --classpath "$classes:$classpath" \
    --output "$proof" --origin "$origin" --clock-id "$COMPOSE_PROJECT_NAME:collector" > "$proof/observer.log" 2>&1 &
  ACCEPTANCE_OBSERVER_PID=$! ACCEPTANCE_OBSERVER_PROOF=$proof
  for _ in {1..200}; do
    if [[ -s "$proof/observer-ready.json" ]]; then jq -e '.ready==true' "$proof/observer-ready.json" >/dev/null; return; fi
    kill -0 "$ACCEPTANCE_OBSERVER_PID" 2>/dev/null || break
    sleep .1
  done
  echo 'Independent Kafka observer did not finish its real warmup.' >&2
  return 1
}
cleanup() {
  local result=$?
  set +e
  stop_rate_observer || result=1
  finish_readback
  if [[ -n ${ACCEPTANCE_RUNTIME_DIR:-} ]]; then acceptance_slo_fresh; fi
  if [[ -z "$active_id" && -n ${RUNNER_API_URL:-} ]]; then
    # Browser acceptance can fail after its POST but before returning the id.
    # This Runner owns a fresh results directory and only this driver's runs.
    active_id=$(curl -fsS --max-time 10 "$RUNNER_API_URL/api/experiments" | jq -r \
      '.[] | select(.state!="COMPLETED" and .state!="FAILED" and .state!="CANCELLED") | .id | select(test("^[A-Za-z0-9_-]+$"))' | head -1)
  fi
  if [[ -n "$active_id" && -n ${RUNNER_API_URL:-} ]]; then
    curl -fsS --max-time 15 -X POST "$RUNNER_API_URL/api/experiments/$active_id/stop" > "$output/emergency-stop.json"
    for _ in {1..90}; do
      get "$RUNNER_API_URL/api/experiments/$active_id" > "$output/emergency-state.json" && terminal "$output/emergency-state.json" && break
      sleep 2
    done
  fi
  if [[ -n "$ACCEPTANCE_RUNTIME_DIR" ]]; then stop_acceptance_runtime || result=1; fi
  exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
export ACCEPTANCE_SCHEMA_VERSION=2
if [[ "$case_name" != partial-apply ]]; then start_acceptance_runtime "$output/runtime"; fi
origin=$("$PYTHON" -c 'import time; print(time.monotonic_ns())')
elapsed() { "$PYTHON" -c 'import sys,time; print(time.monotonic_ns()-int(sys.argv[1]))' "$origin"; }
append_sample() {
  local file=$1 target=$2 stamp
  stamp=$(elapsed)
  jq -c --argjson t "$stamp" '{observerElapsedNanos:$t,body:.}' "$file" >> "$target"
}
snapshot_configs() {
  kafka configs --describe --entity-type brokers > "$1-brokers.txt"
  kafka configs --describe --entity-type topics > "$1-topics.txt"
}
cleanup_case() {
  local proof=$1 attempt
  for attempt in 1 2; do
    curl -fsS --max-time 180 -X POST "$RUNNER_API_URL/api/lab/reset" > "$proof/cleanup-$attempt.json" || return 1
  done
  elapsed > "$proof/cleanup-resets-observer-end.txt"
  get "$cc/recovery_control?json=true" > "$proof/control-after-cleanup.json" || return 1
  append_sample "$proof/control-after-cleanup.json" "$proof/control-after-cleanup-sample.json"
  snapshot_configs "$proof/after" || return 1
  "$PYTHON" - "$proof" <<'PY'
import json,sys
from pathlib import Path
p=Path(sys.argv[1])
attempts=[json.loads((p/f'cleanup-{i}.json').read_text()) for i in (1,2)]
same=all(sorted((p/f'before-{k}.txt').read_text().splitlines())==sorted((p/f'after-{k}.txt').read_text().splitlines()) for k in ('brokers','topics'))
(p/'cleanup.json').write_text(json.dumps({'attempts':[{'verified':a.get('success') is True} for a in attempts], 'foreignChangesPreserved':same,
    'preservationScope':'CAPTURED_PREEXPERIMENT_CONFIGS_NO_CONCURRENT_FOREIGN_WRITE_INJECTION'}))
PY
  jq -e '(.attempts|length)>=2 and all(.attempts[]; .verified==true) and .foreignChangesPreserved==true' "$proof/cleanup.json" >/dev/null || return 1
  elapsed > "$proof/cleanup-observer-end.txt"
}
readback() {
  local proof=$1 generation=$2 captured=$3 suffix=$4 raw stamp concurrency
  # One Kafka CLI/Admin request avoids six sequential JVM startups perturbing
  # the observed recovery. Each participating broker still needs its own values.
  timeout 12s "${compose[@]}" exec -T -e KAFKA_HEAP_OPTS=-Xmx128m config-observer /opt/kafka/bin/kafka-configs.sh \
    --bootstrap-server broker-1:9092 --describe --entity-type brokers > "$proof/readback-$suffix-brokers.txt" || return 1
  raw=$("$PYTHON" "$ROOT/infrastructure/tests/coordinated-broker-readback.py" \
    "$captured" "$proof/readback-$suffix-brokers.txt") || return 1
  curl -fsS --connect-timeout 3 --max-time 8 "$cc/state?json=true" > "$proof/readback-$suffix-executor.json" || return 1
  curl -fsS --connect-timeout 3 --max-time 8 "$cc/recovery_control?json=true" > "$proof/readback-$suffix-after.json" || return 1
  stamp=$(elapsed)
  # Per-broker concurrency in /state is diagnostic and is not the global C.
  concurrency=$(jq '.coordinatedTaskEvents.currentManagerC // null' "$proof/readback-$suffix-after.json")
  jq -cn --argjson c "$(cat "$captured")" --argjson after "$(cat "$proof/readback-$suffix-after.json")" --argjson configs "$raw" --argjson t "$stamp" --argjson n "$concurrency" \
    '{executionId:$c.coordinatedControl.executionId,actionGeneration:$c.coordinatedControl.lastAction.actionGeneration,observerElapsedNanos:$t,concurrency:$n,rawConfigs:$configs,
      managerReadback:($after.coordinatedTaskEvents | {schemaVersion,executionId,currentManagerC,currentConfirmedAdmissionC}),
      controlReadbackConsistent:($after.coordinatedControl.executionId==$c.coordinatedControl.executionId and $after.coordinatedControl.lastAction.actionGeneration==$c.coordinatedControl.lastAction.actionGeneration and $after.coordinatedControl.applied==$c.coordinatedControl.lastAction.target and $after.coordinatedTaskEvents.executionId==$c.coordinatedControl.executionId and $after.coordinatedTaskEvents.currentManagerC==$c.coordinatedControl.lastAction.target.concurrency and $after.coordinatedTaskEvents.currentConfirmedAdmissionC==$c.coordinatedControl.lastAction.target.concurrency)}' >> "$proof/readback-samples.jsonl"
}
inspect_load_source() {
  local destination=$1 container
  container=$("${compose[@]}" ps -q load-generator) || return 1
  [[ "$container" =~ ^[a-f0-9]{12,64}$ ]] || return 1
  docker inspect "$container" | jq -e '.[0] | {id:.Id,startedAt:.State.StartedAt,pid:.State.Pid,
    running:.State.Running,restartCount:.RestartCount,composeProject:.Config.Labels["com.docker.compose.project"]}' > "$destination"
}
restart_source() {
  local proof=$1 deadline=$2 started finished status ready=false
  jq -e '.schemaVersion==2 and (.loadSessionId|type)=="string" and (.sourceInstanceId|type)=="string"' "$proof/source-current.json" >/dev/null || return 1
  cp -- "$proof/source-current.json" "$proof/source-before-restart.json" || return 1
  inspect_load_source "$proof/container-before-restart.json" || return 1
  started=$(elapsed)
  timeout 45s "${compose[@]}" restart --timeout 15 load-generator > "$proof/source-restart-command.log" 2>&1 || return 1
  finished=$(elapsed)
  jq -cn --arg id "$active_id" --argjson c "$(cat "$proof/control-current.json")" --argjson before "$started" --argjson after "$finished" \
    '{kind:"ACTUAL_GENERATOR_RESTART",experimentId:$id,executionId:$c.coordinatedControl.executionId,
      activeMovements:$c.coordinatedControl.activeMovements,observerBeforeElapsedNanos:$before,observerAfterElapsedNanos:$after}' > "$proof/source-restart-injection.json"
  inspect_load_source "$proof/container-after-restart.json" || return 1
  while (( SECONDS < deadline )); do
    if curl -fsS --connect-timeout 2 --max-time 3 "$load/status" > "$proof/source-after-restart-status.json"; then ready=true; break; fi
    sleep 1
  done
  [[ "$ready" == true ]] || return 1
  status=$(curl -sS --connect-timeout 2 --max-time 8 -o "$proof/source-after-restart-body.json" -w '%{http_code}' "$load/v2/metrics/current") || return 1
  [[ "$status" =~ ^[0-9]{3}$ ]] || return 1
  jq -cn --argjson status "$status" --argjson t "$(elapsed)" '{httpStatus:$status,observerElapsedNanos:$t}' > "$proof/source-after-restart-response.json"
}
watch() {
  local label=$1 proof=$2 deadline=$((SECONDS + timeout_seconds)) generation='' latest changed=false restored=false stale_start=0 stopped=false
  local source_hold_nanos=16000000000
  local api="$RUNNER_API_URL/api/experiments/$active_id"
  while (( SECONDS < deadline )); do
    if [[ "$label" == rate-up-down && -n "$ACCEPTANCE_OBSERVER_PID" ]] && ! kill -0 "$ACCEPTANCE_OBSERVER_PID" 2>/dev/null; then
      echo 'Independent Kafka observer exited during the experiment.' >&2
      finish_readback; return 1
    fi
    get "$api" > "$proof/state.json" || { finish_readback; return 1; }
    if terminal "$proof/state.json"; then
      elapsed > "$proof/terminal-observer.txt"
      if get "$cc/recovery_control?json=true" > "$proof/control-final.json"; then append_sample "$proof/control-final.json" "$proof/control-samples.jsonl"; fi
      finish_readback
      return 0
    fi
    if get "$cc/recovery_control?json=true" > "$proof/control-current.json"; then
      append_sample "$proof/control-current.json" "$proof/control-samples.jsonl"
    fi
    if get "$cc/state?json=true&verbose=true" > "$proof/executor-current.json"; then
      append_sample "$proof/executor-current.json" "$proof/executor-samples.jsonl"
    fi
    if get "$load/v2/metrics/current" > "$proof/source-current.json" && jq -e 'type=="object"' "$proof/source-current.json" >/dev/null; then
      append_sample "$proof/source-current.json" "$proof/source-samples.jsonl"
    fi
    latest=$(jq -r '.coordinatedControl.lastAction | select(.status=="CONFIRMED") | .actionGeneration' "$proof/control-current.json" 2>/dev/null || true)
    local signature
    signature=$("$PYTHON" "$ROOT/infrastructure/tests/coordinated-broker-readback.py" --signature "$proof/control-current.json" 2>/dev/null || true)
    if [[ -n "$ACCEPTANCE_READBACK_PID" ]] && ! kill -0 "$ACCEPTANCE_READBACK_PID" 2>/dev/null; then finish_readback; fi
    if [[ "$label" != rate-up-down && -n "$latest" && -n "$signature" && "$generation" != "$signature" && -z "$ACCEPTANCE_READBACK_PID" ]]; then
      local suffix="${signature//:/-}"
      cp -- "$proof/control-current.json" "$proof/readback-$suffix-before.json" || { finish_readback; return 1; }
      readback "$proof" "$latest" "$proof/readback-$suffix-before.json" "$suffix" &
      ACCEPTANCE_READBACK_PID=$!
      generation=$signature
    fi
    if [[ "$label" == stale || "$label" == source-lost ]]; then
      if [[ "$changed" == false ]] && jq -e '.coordinatedControl.activeMovements > 0' "$proof/control-current.json" >/dev/null 2>&1; then
        local injection_kind=CC_ONLY_CACHED_HTTP200
        if [[ "$label" == stale ]]; then acceptance_slo_cached
        else acceptance_slo_unavailable; injection_kind=CC_ONLY_SOURCE_LOST; fi
        changed=true; stale_start=$(elapsed)
        jq -cn --arg kind "$injection_kind" --argjson t "$stale_start" --argjson hold "$source_hold_nanos" \
          '{kind:$kind,observerElapsedNanos:$t,minimumHoldNanos:$hold}' >> "$proof/injections.jsonl"
      fi
      if [[ "$changed" == true && "$restored" == false ]]; then
        if [[ "$label" == stale ]]; then
          if "${compose[@]}" exec -T slo-proxy curl -fsS --max-time 8 http://localhost:8082/api/load/v2/metrics/current > "$proof/proxy-current.json"; then
            append_sample "$proof/proxy-current.json" "$proof/proxy-samples.jsonl"
          fi
        else
          local proxy_status
          proxy_status=$("${compose[@]}" exec -T slo-proxy curl -sS --max-time 8 -o /dev/null -w '%{http_code}' http://localhost:8082/api/load/v2/metrics/current) || return 1
          [[ "$proxy_status" =~ ^[0-9]{3}$ ]] || return 1
          jq -cn --argjson status "$proxy_status" --argjson t "$(elapsed)" '{httpStatus:$status,observerElapsedNanos:$t}' >> "$proof/proxy-response-samples.jsonl"
        fi
        local restore_observed
        restore_observed=$(elapsed)
        if (( restore_observed - stale_start >= source_hold_nanos )); then
          acceptance_slo_fresh; restored=true
          # This mark precedes re-enabling the path: read-backs before it are
          # strictly inside the unavailable/cached interval, not after restore.
          jq -cn --argjson t "$restore_observed" '{kind:"CC_ONLY_FRESH_RESTORED",observerElapsedNanos:$t}' >> "$proof/injections.jsonl"
        fi
      fi
    elif [[ "$label" == source-restart && "$changed" == false ]] && jq -e '.coordinatedControl.activeMovements > 0' "$proof/control-current.json" >/dev/null 2>&1; then
      restart_source "$proof" "$deadline" || { finish_readback; return 1; }
      changed=true
    elif [[ "$label" == stop-restart && "$stopped" == false ]] && jq -e '.coordinatedControl.activeMovements > 0' "$proof/control-current.json" >/dev/null 2>&1; then
      printf '10\n' > "$ACCEPTANCE_RUNTIME_DIR/slo/delay-seconds"
      jq -c --argjson t "$(elapsed)" '{observerElapsedNanos:$t,kind:"CC_SOURCE_DELAY_REQUESTED_BEFORE_STOP",control:.}' "$proof/control-current.json" > "$proof/stop-injection.json"
      sleep 1
      bash "$ROOT/infrastructure/scripts/stop-experiment.sh" "$active_id" > "$proof/stop.json"
      stopped=true
    fi
    sleep 2
  done
  echo 'Per-case watchdog reached; result remains incomplete.' > "$proof/watchdog.txt"
  finish_readback
  return 1
}

run_legacy() {
  local proof=$1 method fixture part result code
  for method in FIXED LEGACY_AIMD; do
    part="$proof/$method"
    "$PYTHON" "$collector" render --case legacy --legacy-mode "$method" --output "$part" > "$proof/$method-input.json" || return 2
    mkdir -- "$part" || return 2
    mv -- "$proof/$method-input.json" "$part/input.json" || return 2
    fixture=smoke-fixed
    [[ "$method" == FIXED ]] || fixture=smoke-adaptive-step
    bash "$ROOT/infrastructure/tests/prepare-acceptance-data.sh" "$fixture" "$part" || return 1
    wait_model "$part" ReplicaDistributionGoal || return 1
    snapshot_configs "$part/before" || return 1
    bash "$ROOT/infrastructure/scripts/run-experiment.sh" "$part/input.json" > "$part/accepted.json" || return 1
    active_id=$(jq -er .id "$part/accepted.json") || return 1
    result="$RUNNER_RESULTS_DIRECTORY/$active_id"
    watch legacy "$part" || return 1
    code=0
    "$PYTHON" "$ROOT/infrastructure/tests/acceptance-check.py" result "$result" "legacy-$method" COMPLETED > "$part/legacy-result.json" || code=$?
    printf '%s\n' "$code" > "$part/legacy-check-exit-code.txt"
    cp -- "$result/experiment.json" "$part/experiment.json" || return 1
    cp -- "$result/events.log" "$part/events.log" || return 1
    "${compose[@]}" logs --no-color cruise-control > "$part/executor.log" || return 1
    active_id=''
    cleanup_case "$part" || return 1
  done
  "$PYTHON" "$collector" collect --case legacy --output "$proof" > "$proof/evidence.json"
}

run_followup() {
  local proof=$1 input=$2 result
  mkdir -- "$proof" || return 2
  cp -- "$input" "$proof/input.json" || return 2
  cp -- "$(dirname -- "$input")/execution-context.json" "$proof/execution-context.json" || return 2
  bash "$ROOT/infrastructure/tests/prepare-acceptance-data.sh" final-broker-failure "$proof" --schema-version 2 --payload-mib "$payload_mib" --client-quota none || return 1
  wait_model "$proof" ReplicaDistributionGoal || return 1
  snapshot_configs "$proof/before" || return 1
  elapsed > "$proof/request-observer-before.txt"
  bash "$ROOT/infrastructure/scripts/run-experiment.sh" "$proof/input.json" > "$proof/accepted.json" || return 1
  elapsed > "$proof/request-observer-after.txt"
  active_id=$(jq -er .id "$proof/accepted.json") || return 1
  result="$RUNNER_RESULTS_DIRECTORY/$active_id"
  watch followup "$proof" || return 1
  printf '%s\n' "$result" > "$proof/experiment-directory.txt"
  cp -- "$result/normalized-control.json" "$proof/normalized-control.json" || return 1
  cp -- "$result/experiment.json" "$proof/experiment.json" || return 1
  cp -- "$result/events.log" "$proof/events.log" || return 1
  active_id=''
  cleanup_case "$proof" || return 1
}

run_ui_cli() {
  local proof=$1 original=$2
  cp -- "$original/normalized-control.json" "$proof/ui-normalized-control.json" || return 1
  run_followup "$proof/cli" "$proof/input.json" || return 1
  "$PYTHON" - "$proof" <<'PY'
import json,sys
from pathlib import Path
p=Path(sys.argv[1]); browser=json.loads((p/'browser.json').read_text())
ui=json.loads((p/'ui-normalized-control.json').read_text()); cli=json.loads((p/'cli/normalized-control.json').read_text())
browser.update(uiControlHash=ui['controlHash'],cliControlHash=cli['controlHash'])
(p/'browser.json').write_text(json.dumps(browser))
PY
}

run_case() {
  local label=$1 proof="$output/$1" result check_status=0
  if [[ "$label" == partial-apply ]]; then
    mkdir -- "$proof" || return 2
    if [[ -z "$fake_evidence" ]]; then
      jq -n '{schemaVersion:2,case:"partial-apply",environment:"UNAVAILABLE",qualityFlags:["REVIEWED_FAKE_BACKEND_EVIDENCE_REQUIRED"]}' > "$proof/evidence.json"
    else
      "$PYTHON" "$collector" copy-partial --case partial-apply --output "$proof" --proof "$fake_evidence" > "$proof/input-verification.json" || return 2
      sha256sum "$fake_evidence" > "$proof/input-evidence.sha256"
    fi
  else
    "$PYTHON" "$collector" render --case "$label" --output "$proof" --rate-revision "$rate_revision" --concurrency-revision "$concurrency_revision" --source-revision "$source_revision" --conflict-revision "$conflict_revision" > "$output/render-$label.json" || return 2
    mkdir -- "$proof" || return 2
    mv -- "$output/render-$label.json" "$proof/input.json" || return 2
    if [[ "$label" == stop-restart && -n "$lifecycle_evidence" ]]; then
      "$PYTHON" "$collector" copy-lifecycle --case stop-restart --output "$proof" --proof "$lifecycle_evidence" > "$proof/lifecycle-verification.json" || return 2
    fi
    # Legacy and additional restart runs require distinct honest evidence;
    # never silently invoke V2 as an implementation of a legacy method.
    if [[ "$label" == legacy ]]; then
      run_legacy "$proof" || return 1
    else
      if [[ "$label" == rate-up-down && "$rate_revision" == r3 ]]; then
        # Admission is tied to these exact live containers; never reuse an old calibration.
        bash "$ROOT/infrastructure/scripts/calibrate-network.sh" v2-network-only "$proof/network-calibration" \
          > "$proof/network-calibration-summary.json" || return 1
        jq -e '.success==true and .cleanup.success==true' "$proof/network-calibration-summary.json" >/dev/null || return 1
        local admission
        admission=$(jq -er '.admissionPath' "$proof/network-calibration-summary.json") || return 1
        [[ "$admission" == "$ROOT"/results/* && -f "$admission" && ! -L "$admission" ]] || return 1
        cp -- "$admission" "$proof/network-calibration/admission-snapshot.json" || return 1
      fi
      bash "$ROOT/infrastructure/tests/prepare-acceptance-data.sh" final-broker-failure "$proof" --schema-version 2 --payload-mib "$payload_mib" --client-quota none || return 1
      wait_model "$proof" ReplicaDistributionGoal || return 1
      bash "$ROOT/infrastructure/tests/prepare-acceptance-data.sh" --verify final-broker-failure "$proof" --schema-version 2 --payload-mib "$payload_mib" --client-quota none || return 1
      jq -n --arg project "$COMPOSE_PROJECT_NAME" --arg runtime "$ACCEPTANCE_RUNTIME_DIR" --argjson origin "$origin" \
        '{schemaVersion:2,environment:"REAL_KAFKA",composeProject:$project,runtimePassport:$runtime,observerClockId:($project+":collector"),observerMonotonicOriginNanos:$origin}' > "$proof/execution-context.json"
      if [[ "$label" == rate-up-down ]]; then start_rate_observer "$proof" || return 1; fi
      snapshot_configs "$proof/before" || return 1
      if [[ "$label" == ui ]]; then
        local node_bin=${TASK14_NODE:-node} ui_script="$ROOT/infrastructure/tests/acceptance-ui.cjs" input="$proof/input.json" screen="$proof" module=${TASK14_PLAYWRIGHT_MODULE:-}
        if [[ "$node_bin" == *.exe ]]; then
          ui_script=$(windows_path "$ui_script") || return 1
          input=$(windows_path "$input") || return 1
          screen=$(windows_path "$screen") || return 1
          [[ "$module" != /* ]] || { module=$(windows_path "$module") || return 1; }
        fi
        "$node_bin" "$ui_script" "$RUNNER_API_URL" coordinated-v2/acceptance.yaml "$module" "${TASK14_BROWSER_CHANNEL:-}" "$input" "$screen" > "$proof/browser.json" || return 1
        cp -- "$proof/browser.json" "$proof/accepted.json" || return 1
      else
        bash "$ROOT/infrastructure/scripts/run-experiment.sh" "$proof/input.json" > "$proof/accepted.json" || return 1
      fi
      active_id=$(jq -er '.id | select(test("^[A-Za-z0-9_-]+$"))' "$proof/accepted.json") || return 1
      result="$RUNNER_RESULTS_DIRECTORY/$active_id"
      if [[ "$label" != ui ]]; then watch "$label" "$proof" || return 1; fi
      if [[ "$label" == rate-up-down ]]; then stop_rate_observer || return 1; fi
      acceptance_slo_fresh
      cp -- "$result/experiment.json" "$proof/experiment.json" || return 1
      cp -- "$result/events.log" "$proof/events.log" || return 1
      printf '%s\n' "$result" > "$proof/experiment-directory.txt"
      if [[ "$label" == source-restart ]]; then
        local endpoint response_status
        for endpoint in summary measurement-summary; do
          response_status=$(curl -sS --connect-timeout 3 --max-time 12 -o "$proof/$endpoint-api.json" -w '%{http_code}' \
            "$RUNNER_API_URL/api/experiments/$active_id/$endpoint") || return 1
          [[ "$response_status" =~ ^[0-9]{3}$ ]] || return 1
          jq -cn --arg id "$active_id" --argjson status "$response_status" '{experimentId:$id,httpStatus:$status}' > "$proof/$endpoint-api-response.json"
          [[ "$response_status" == 200 || "$response_status" == 503 ]] || return 1
        done
      else
        get "$RUNNER_API_URL/api/experiments/$active_id/summary" > "$proof/summary-api.json" || return 1
        get "$RUNNER_API_URL/api/experiments/$active_id/measurement-summary" > "$proof/measurement-summary-api.json" || return 1
      fi
      "${compose[@]}" logs --no-color cruise-control > "$proof/executor.log" || return 1
      active_id=''
      cleanup_case "$proof" || return 1
      if [[ "$label" == ui ]]; then run_ui_cli "$proof" "$result" || return 1; fi
      if [[ "$label" == stop-restart ]]; then run_followup "$proof/restart" "$proof/input.json" || return 1; fi
      "$PYTHON" "$collector" collect --case "$label" --output "$proof" > "$proof/evidence.json" || return 2
    fi
  fi
  "$PYTHON" "$checker" --case "$label" --evidence "$proof" > "$proof/check.json" || check_status=$?
  jq -c --argjson exit "$check_status" '. + {exitCode:$exit}' "$proof/check.json" >> "$output/case-index.jsonl"
  return "$check_status"
}
while read -r label; do
  status=0
  run_case "$label" || status=$?
  if (( status != 0 )); then
    overall=1
    if [[ ! -s "$output/$label/check.json" ]]; then
      jq -cn --arg caseName "$label" --argjson exit "$status" \
        '{schemaVersion:2,case:$caseName,passed:false,coverage:"INCOMPLETE",exitCode:$exit,reasons:["DRIVER_STEP_FAILED"]}' >> "$output/case-index.jsonl"
    fi
    # A failed physical operation must be stopped before the next case.
    if [[ -n "$active_id" ]]; then
      curl -fsS --max-time 15 -X POST "$RUNNER_API_URL/api/experiments/$active_id/stop" > "$output/$label/failure-stop.json" || true
      for _ in {1..90}; do get "$RUNNER_API_URL/api/experiments/$active_id" > "$output/$label/failure-state.json" && terminal "$output/$label/failure-state.json" && break; sleep 2; done
      terminal "$output/$label/failure-state.json" || exit 1
      active_id=''
    fi
    if [[ -n ${RUNNER_API_URL:-} ]]; then
      for retry in 1 2; do
        curl -fsS --max-time 180 -X POST "$RUNNER_API_URL/api/lab/reset" > "$output/$label/failure-cleanup-$retry.json" || exit 1
        jq -e '.success==true' "$output/$label/failure-cleanup-$retry.json" >/dev/null || exit 1
      done
    fi
  fi
done < <(printf '%s' "$plan" | jq -r '.cases[]')
exit "$overall"
