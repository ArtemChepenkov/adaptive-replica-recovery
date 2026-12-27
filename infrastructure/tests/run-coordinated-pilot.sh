#!/usr/bin/env bash
# One isolated pilot attempt. Only the coordinator writes recovery settings.
set -euo pipefail
ROOT=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
PYTHON=${PYTHON:-python3}
helper="$ROOT/infrastructure/tests/coordinated-pilot.py"
protocol="$ROOT/docs/experiments/coordinated-v2/pilot-protocol.yaml"
case_name='' output='' payload_mib='' offline=false baseline_protocol=''
usage() {
  cat <<'HELP'
Usage: run-coordinated-pilot.sh --case no-recovery|r-step|c-step|dataset-duration --output NEW_DIR
  --plan                Print the validated plan without Docker, directories or writes.
  --protocol FILE       Explicit named pilot protocol revision.
  --baseline-protocol FILE  Independent Task17 fixed-grid or case-admission pilot.
                           Case inputs: load-step|network|disk + -no-recovery|-r4-c6.
  --payload-mib N       Confirm the protocol payload; change it through a new protocol revision.
The driver collects original outcomes. It does not declare physical-effect or SLO PASS.
HELP
}
while [[ $# -gt 0 ]]; do
  case "$1" in
    --help|-h) usage; exit 0 ;;
    --case|--output|--protocol|--payload-mib|--baseline-protocol)
      [[ $# -ge 2 && -n "$2" ]] || { usage >&2; exit 2; }
      case "$1" in
        --case) case_name=$2 ;; --output) output=$2 ;;
        --protocol) protocol=$2 ;; --payload-mib) payload_mib=$2 ;;
        --baseline-protocol) baseline_protocol=$2 ;;
      esac; shift 2 ;;
    --plan) offline=true; shift ;;
    *) usage >&2; exit 2 ;;
  esac
done
if [[ -n "$baseline_protocol" ]]; then
  helper="$ROOT/infrastructure/tests/coordinated-baseline-pilot.py"
  protocol=$baseline_protocol
  export ACCEPTANCE_GOAL_PROFILE=baseline-rack-aware
else
  unset ACCEPTANCE_GOAL_PROFILE
fi
[[ -n "$case_name" && -n "$output" ]] || { usage >&2; exit 2; }
[[ -z "$payload_mib" || "$payload_mib" =~ ^[1-9][0-9]{0,3}$ ]] || exit 2
[[ "$output" == /* ]] || output="$ROOT/$output"
output=$(realpath -m -- "$output")
[[ "$output" == "$ROOT"/results/* && ! -e "$output" ]] || { echo 'Fresh results/ directory required.' >&2; exit 2; }
arguments=(--case "$case_name" --protocol "$protocol" --output "$output")
[[ -z "$payload_mib" ]] || arguments+=(--payload-mib "$payload_mib")
plan=$("$PYTHON" "$helper" plan "${arguments[@]}") || { printf '%s\n' "$plan" >&2; exit 2; }
if [[ "$offline" == true ]]; then printf '%s\n' "$plan"; exit 0; fi
[[ $(uname -s) == Linux ]] || { echo 'Physical pilot requires Linux/WSL.' >&2; exit 2; }
for tool in jq curl docker timeout setsid sha256sum flock "$PYTHON"; do command -v "$tool" >/dev/null || exit 2; done
mkdir -p -- "$ROOT/results"
exec 9>"$ROOT/results/.coordinated-pilot-lab.lock"
flock -n 9 || { echo 'Another coordinated pilot owns the workspace lab.' >&2; exit 75; }
"$PYTHON" "$helper" prepare "${arguments[@]}" >/dev/null
source "$ROOT/infrastructure/tests/acceptance-common.sh"
source "$ROOT/infrastructure/tests/acceptance-runtime.sh"
unset RUNNER_API_URL ACCEPTANCE_RUNNER_PID TASK16_PILOT_PROFILE
active_id='' observer_pid='' source_collector_pid='' source_collector_ticks='' executor_collector_pid='' executor_collector_ticks='' origin='' experiment='' collected=false
driver_status=FAILED failure_reason='DRIVER_INTERRUPTED' runtime_stopped=false
ACCEPTANCE_RUNTIME_DIR='' compose=()
elapsed() { "$PYTHON" -c 'import sys,time; print(time.monotonic_ns()-int(sys.argv[1]))' "$origin"; }
snapshot_configs() {
  kafka configs --describe --entity-type brokers > "$1-brokers.txt" || return 1
  kafka configs --describe --entity-type topics > "$1-topics.txt" || return 1
}
sample() {
  local url=$1 file=$2 name=$3 before after
  before=$(elapsed)
  if get "$url" > "$output/$name-current.json" 2> "$output/$name-http-error.txt"; then
    after=$(elapsed)
    jq -c --argjson before "$before" --argjson after "$after" \
      '{observerStartElapsedNanos:$before,observerElapsedNanos:$after,body:.}' \
      "$output/$name-current.json" >> "$output/$file" || return 1
  else
    after=$(elapsed)
    jq -cn --argjson before "$before" --argjson after "$after" \
      '{observerStartElapsedNanos:$before,observerElapsedNanos:$after,body:null,unavailable:"HTTP_REQUEST_FAILED"}' >> "$output/$file"
  fi
}
source_collector_alive() { http_collector_alive source; }
start_source_collector() { start_http_collector source "$load/v2/metrics/current"; }
stop_source_collector() { stop_http_collector source; }
start_executor_collector() { start_http_collector executor "$cc/state?json=true&verbose=true"; }
stop_executor_collector() { stop_http_collector executor; }
http_collector_alive() {
  local kind=$1
  local -n collector_pid="${kind}_collector_pid" collector_ticks="${kind}_collector_ticks"
  [[ -n "${collector_pid:-}" && -n "${collector_ticks:-}" ]] || return 1
  "$PYTHON" - "$collector_pid" "$collector_ticks" <<'PYID'
import pathlib,sys
try:
    fields=(pathlib.Path('/proc')/sys.argv[1]/'stat').read_text().rsplit(')',1)[1].split()
    same=fields[19]==sys.argv[2] and fields[2]==sys.argv[1] and fields[0]!='Z'
except (OSError,ValueError,IndexError):same=False
raise SystemExit(0 if same else 1)
PYID
}
source_collector_start_ticks() {
  "$PYTHON" - "$1" <<'PYTICKS'
import pathlib,sys
try:
    fields=(pathlib.Path('/proc')/sys.argv[1]/'stat').read_text().rsplit(')',1)[1].split()
    if fields[0]=='Z':raise ValueError('process already exited')
    print(fields[19])
except (OSError,ValueError,IndexError):raise SystemExit(1)
PYTICKS
}
start_http_collector() {
  local kind=$1 url=$2 parent_ticks
  local -n collector_pid="${kind}_collector_pid" collector_ticks="${kind}_collector_ticks"
  parent_ticks=$(source_collector_start_ticks "$$") || return 1
  (
    exec setsid "$PYTHON" "$ROOT/infrastructure/tests/pilot_source_collector.py" \
      --kind "$kind" --url "$url" --output "$output" --origin "$origin" \
      --clock-id "$COMPOSE_PROJECT_NAME:pilot-collector" --parent-pid "$$" \
      --parent-start-ticks "$parent_ticks" --period 2 --timeout 1.5
  ) > "$output/$kind-collector.log" 2>&1 &
  collector_pid=$!
  collector_ticks=$(source_collector_start_ticks "$collector_pid") || return 1
  for _ in {1..100}; do
    if [[ -s "$output/$kind-collector-ready.json" ]]; then
      jq -e --argjson pid "$collector_pid" --arg ticks "$collector_ticks" \
        --argjson parent "$$" --arg clock "$COMPOSE_PROJECT_NAME:pilot-collector" --argjson origin "$origin" --arg kind "$kind" \
        '.ready==true and .pid==$pid and .pgid==$pid and .startTicks==$ticks and .parentPid==$parent and .observerClockId==$clock and .originNanos==$origin and .collectorKind==$kind' \
        "$output/$kind-collector-ready.json" >/dev/null
      return
    fi
    http_collector_alive "$kind" || return 1
    sleep .1
  done
  return 1
}
stop_http_collector() {
  local kind=$1 code=0 gone=false
  local -n collector_pid="${kind}_collector_pid" collector_ticks="${kind}_collector_ticks"
  [[ -n "${collector_pid:-}" ]] || return 0
  touch "$output/$kind-collector.stop"
  for _ in {1..50}; do http_collector_alive "$kind" || break; sleep .1; done
  if http_collector_alive "$kind"; then
    kill -TERM -- "-$collector_pid" 2>/dev/null || true
    for _ in {1..20}; do http_collector_alive "$kind" || break; sleep .1; done
    if http_collector_alive "$kind"; then kill -KILL -- "-$collector_pid" 2>/dev/null || true; fi
    code=1
  fi
  wait "$collector_pid" || code=1
  if kill -0 -- "-$collector_pid" 2>/dev/null; then code=1; else gone=true; fi
  jq -n --argjson code "$code" --argjson gone "$gone" --argjson pid "$collector_pid" --arg ticks "${collector_ticks:-}" \
    '{exitCode:$code,processGroupGone:$gone,pid:$pid,startTicks:$ticks}' > "$output/$kind-collector-process-cleanup.json"
  if ! jq -e --argjson pid "$collector_pid" --arg ticks "${collector_ticks:-}" --arg kind "$kind" \
      '.passed==true and .helperClosed==true and .stopRequested==true and .pid==$pid and .pgid==$pid and .startTicks==$ticks and .collectorKind==$kind' \
      "$output/$kind-collector-summary.json" >/dev/null; then code=1; fi
  collector_pid=''
  (( code == 0 )) && [[ "$gone" == true ]]
}
stop_observer() {
  [[ -n "$observer_pid" ]] || return 0
  local code=0 gone=false
  touch "$output/observer.stop"
  for _ in {1..80}; do kill -0 "$observer_pid" 2>/dev/null || break; sleep .1; done
  if kill -0 "$observer_pid" 2>/dev/null; then
    kill -TERM -- "-$observer_pid" 2>/dev/null || true
    for _ in {1..30}; do kill -0 -- "-$observer_pid" 2>/dev/null || break; sleep .1; done
    kill -KILL -- "-$observer_pid" 2>/dev/null || true
    code=1
  fi
  wait "$observer_pid" || code=1
  if kill -0 -- "-$observer_pid" 2>/dev/null; then code=1; else gone=true; fi
  jq -n --argjson code "$code" --argjson gone "$gone" \
    '{exitCode:$code,processGroupGone:$gone}' > "$output/observer-process-cleanup.json"
  observer_pid=''
  (( code == 0 )) && [[ "$gone" == true ]] && \
    jq -e '.passed==true and .helperClosed==true and .stopRequested==true' "$output/observer-summary.json" >/dev/null
}
start_observer() {
  local java=${TASK14_JAVA:-java} compiler classpath classes cc_jar=${TASK14_CRUISE_CONTROL_JAR:-} max_output_mib=32
  if jq -e '.scope=="INDEPENDENT_CASE_ADMISSION_PILOT_NOT_FINAL"' "$output/plan.json" >/dev/null; then
    max_output_mib=128
  fi
  compiler=$(dirname -- "$java")/javac
  [[ "$java" == */* ]] || compiler=$(command -v javac)
  classpath=${TASK15_OBSERVER_CLASSPATH:-$ROOT/cruise-control/cruise-control/build/dependant-libs/*}
  [[ -z "$cc_jar" || -n ${TASK15_OBSERVER_CLASSPATH:-} ]] || classpath="$(dirname -- "$cc_jar")/../dependant-libs/*"
  classes="$output/observer-classes"
  mkdir -- "$classes"
  (cd /tmp && "$compiler" -cp "$classpath" -d "$classes" "$ROOT/infrastructure/tests/KafkaRecoveryObserver.java") \
    > "$output/observer-compile.log" 2>&1 || return 1
  "$PYTHON" - "$classpath" "$classes" <<'PY' > "$output/observer-dependencies.json"
import glob,hashlib,json,pathlib,sys
files=sorted(glob.glob(sys.argv[1]))+sorted(glob.glob(sys.argv[2]+'/*.class'))
if not files:raise ValueError('observer dependencies unavailable')
print(json.dumps([dict(path=n,sha256=hashlib.sha256(pathlib.Path(n).read_bytes()).hexdigest()) for n in files]))
PY
  (
    cd /tmp
    exec setsid "$PYTHON" "$ROOT/infrastructure/tests/fast_recovery_observer.py" \
    --cc-url "$cc/recovery_control?json=true" --bootstrap "$RUNNER_KAFKA_BOOTSTRAP_SERVERS" \
    --java "$java" --classpath "$classes:$classpath" --output "$output" --origin "$origin" \
    --clock-id "$COMPOSE_PROJECT_NAME:pilot-collector" --max-output-mib "$max_output_mib"
  ) > "$output/observer.log" 2>&1 &
  observer_pid=$!
  for _ in {1..200}; do
    if [[ -s "$output/observer-ready.json" ]]; then jq -e '.ready==true' "$output/observer-ready.json" >/dev/null; return; fi
    kill -0 "$observer_pid" 2>/dev/null || break
    sleep .1
  done
  return 1
}
cleanup() {
  local result=$? cleanup_ok=true attempt state
  trap - EXIT
  set +e
  stop_source_collector || { result=1; cleanup_ok=false; }
  stop_executor_collector || { result=1; cleanup_ok=false; }
  stop_observer || { result=1; cleanup_ok=false; }
  if [[ -n ${RUNNER_API_URL:-} ]]; then
    if [[ -z "$active_id" ]]; then
      active_id=$(curl -fsS --max-time 10 "$RUNNER_API_URL/api/experiments" | jq -r \
        '.[] | select(.state!="COMPLETED" and .state!="FAILED" and .state!="CANCELLED") | .id | select(test("^[A-Za-z0-9_-]+$"))' | head -1)
    fi
    if [[ -n "$active_id" ]]; then
      if ! get "$RUNNER_API_URL/api/experiments/$active_id" > "$output/cleanup-experiment.json" || \
          ! terminal "$output/cleanup-experiment.json"; then
        curl -fsS --max-time 15 -X POST "$RUNNER_API_URL/api/experiments/$active_id/stop" > "$output/emergency-stop.json"
        for _ in {1..90}; do
          get "$RUNNER_API_URL/api/experiments/$active_id" > "$output/cleanup-experiment.json" && \
            terminal "$output/cleanup-experiment.json" && break
          sleep 2
        done
        terminal "$output/cleanup-experiment.json" || { result=1; cleanup_ok=false; }
      fi
    fi
    for attempt in 1 2; do
      curl -fsS --max-time 180 -X POST "$RUNNER_API_URL/api/lab/reset" > "$output/cleanup-$attempt.json" || { result=1; cleanup_ok=false; }
    done
    if [[ -n "$origin" ]]; then sample "$cc/recovery_control?json=true" control-samples.jsonl control-after-cleanup || { result=1; cleanup_ok=false; }; fi
    if [[ -f "$output/before-brokers.txt" ]]; then snapshot_configs "$output/after" || { result=1; cleanup_ok=false; }; fi
  fi
  "$PYTHON" - "$output" "$cleanup_ok" <<'PY'
import json,sys
from pathlib import Path
p=Path(sys.argv[1]);attempts=[]
for i in (1,2):
    path=p/f'cleanup-{i}.json'
    try:body=json.loads(path.read_text());verified=body.get('success') is True
    except (OSError,ValueError):verified=False
    attempts.append(dict(verified=verified,rawPath=path.name))
same=None
if (p/'before-brokers.txt').exists():
    same=all((p/f'after-{k}.txt').exists() and sorted((p/f'before-{k}.txt').read_text().splitlines())==sorted((p/f'after-{k}.txt').read_text().splitlines()) for k in ('brokers','topics'))
(p/'cleanup.json').write_text(json.dumps(dict(attempts=attempts,foreignChangesPreserved=same,
 preservationScope='CAPTURED_PREEXPERIMENT_CONFIGS_NO_CONCURRENT_FOREIGN_WRITE_INJECTION',driverCleanupSucceeded=sys.argv[2]=='true')))
PY
  if [[ -n "$ACCEPTANCE_RUNTIME_DIR" ]]; then
    if stop_acceptance_runtime; then runtime_stopped=true; else result=1; cleanup_ok=false; fi
  else runtime_stopped=true; fi
  "$PYTHON" - "$output" "$runtime_stopped" "$collected" "$driver_status" "$failure_reason" "$active_id" "$origin" <<'PY'
import hashlib,json,sys
from pathlib import Path
p=Path(sys.argv[1]);plan=json.loads((p/'plan.json').read_text());remaining=p/'runtime/remaining-docker-resources.txt'
resources=remaining.read_text().splitlines() if remaining.exists() else []
runtime=dict(success=sys.argv[2]=='true' and not resources,stoppedRuntime=sys.argv[2]=='true',remainingResources=resources)
(p/'runtime-cleanup.json').write_text(json.dumps(runtime))
cleanup=json.loads((p/'cleanup.json').read_text());collected=sys.argv[3]=='true'
resets_needed=(p/'runtime/urls.txt').exists()
verified=runtime['success'] and cleanup['driverCleanupSucceeded'] and \
    (not resets_needed or all(a['verified'] for a in cleanup['attempts'])) and \
    (cleanup['foreignChangesPreserved'] is True if (p/'before-brokers.txt').exists() else not collected)
record={}
path=p/'experiment-final.json'
if path.exists():record=json.loads(path.read_text())
result=dict(schemaVersion=1,status='COLLECTED' if collected and verified else sys.argv[4] if not collected else 'FAILED',
    collected=collected,cleanupVerified=verified,reason=sys.argv[5],
    runnerOutcome=record.get('plannedOutcome') or record.get('outcome') or record.get('state'),
    runnerState=record.get('state'),runnerReason=record.get('outcomeReason') or record.get('reason'),
    interpretation='Original Runner outcome retained; physical effect and SLO must be independently analyzed')
(p/'driver-result.json').write_text(json.dumps(result,indent=2)+'\n')
identifier=sys.argv[6] or None;origin=int(sys.argv[7]) if sys.argv[7] else None
metadata=dict(schemaVersion=1,case=plan['case'],scope=plan['scope'],revision=plan['revision'],protocolSha256=plan['protocolSha256'],
    payloadMiB=plan['payloadMiB'],resourceProfile=plan['resourceProfile'],environment='REAL_KAFKA',
    observerClockId=(p/'runtime/project.txt').read_text().strip()+':pilot-collector' if (p/'runtime/project.txt').exists() else None,
    observerMonotonicOriginNanos=origin,experimentId=identifier,
    experimentDirectory='runtime/experiments/'+identifier if identifier else None,
    independentObserverAvailable=plan['observerAvailable'],
    rawPaths=dict(control='control-samples.jsonl',source='source-samples.jsonl',sourceCollector='source-collector-summary.json',load='load-samples.jsonl',
                  executor='executor-samples.jsonl',executorCollector='executor-collector-summary.json',independent='independent-kafka-samples.jsonl',
                  runner='runtime/experiments/'+identifier if identifier else None))
(p/'pilot-run.json').write_text(json.dumps(metadata,indent=2)+'\n')
hashes={file.relative_to(p).as_posix():hashlib.sha256(file.read_bytes()).hexdigest() for file in sorted(p.rglob('*'))
        if file.is_file() and not file.is_symlink() and file.name!='raw-sha256.json'}
(p/'raw-sha256.json').write_text(json.dumps(hashes,indent=2)+'\n')
print(json.dumps(result))
raise SystemExit(0 if verified else 1)
PY
  [[ $? == 0 ]] || result=1
  exit "$result"
}
trap cleanup EXIT
trap 'failure_reason=INTERRUPTED; exit 130' INT
trap 'failure_reason=TERMINATED; exit 143' TERM
payload_mib=$(jq -er .payloadMiB "$output/plan.json")
"$PYTHON" "$helper" budget --output "$output" --payload-mib "$payload_mib" > "$output/host-storage-budget.json"
if ! jq -e '.admitted==true' "$output/host-storage-budget.json" >/dev/null; then
  driver_status=NOT_ADMITTED failure_reason=HOST_STORAGE_NOT_ADMITTED
  exit 3
fi
export ACCEPTANCE_SCHEMA_VERSION=2
if [[ -f "$output/pilot-actuator.json" ]]; then export TASK16_PILOT_PROFILE="$output/pilot-actuator.json"; fi
if jq -e '.scope=="INDEPENDENT_CASE_ADMISSION_PILOT_NOT_FINAL"' "$output/plan.json" >/dev/null; then
  failure_reason=ROUTING_JAVA_PREFLIGHT_FAILED
  "$PYTHON" "$ROOT/infrastructure/tests/pilot-routing-audit.py" preflight --attempt "$output" \
    --java "${TASK14_JAVA:-java}" > "$output/routing-java-preflight-summary.json"
fi
failure_reason=RUNTIME_START_FAILED
start_acceptance_runtime "$output/runtime"
origin=$("$PYTHON" -c 'import time; print(time.monotonic_ns())')
failure_reason=STORAGE_INSPECTION_FAILED
"${compose[@]}" exec -T broker-1 df -B1 --output=avail /var/lib/kafka/data > "$output/data-volume-space.txt"
data_free=$(tail -1 "$output/data-volume-space.txt" | tr -d '[:space:]')
[[ "$data_free" =~ ^[0-9]+$ ]]
"$PYTHON" "$helper" budget --output "$output" --payload-mib "$payload_mib" --data-free-bytes "$data_free" > "$output/storage-budget.json"
if ! jq -e '.admitted==true' "$output/storage-budget.json" >/dev/null; then
  driver_status=NOT_ADMITTED failure_reason=DATA_STORAGE_NOT_ADMITTED
  exit 3
fi
if [[ $(jq -er .resourceProfile "$output/plan.json") == v2-network-only ]]; then
  failure_reason=NETWORK_CALIBRATION_FAILED
  bash "$ROOT/infrastructure/scripts/calibrate-network.sh" v2-network-only "$output/network-calibration" > "$output/network-calibration-summary.json"
  jq -e '.success==true and .matchedTarget==true and .profile=="v2-network-only" and .cleanup.success==true' "$output/network-calibration-summary.json" >/dev/null
  admission=$(jq -er .admissionPath "$output/network-calibration-summary.json")
  admission=$(realpath -e -- "$admission")
  [[ "$admission" == "$ROOT"/results/* && -f "$admission" && ! -L "$admission" ]]
  cp -- "$admission" "$output/network-calibration/admission-snapshot.json"
elif [[ $(jq -er .resourceProfile "$output/plan.json") == v2-disk-only ]]; then
  failure_reason=DISK_CALIBRATION_FAILED
  bash "$ROOT/infrastructure/scripts/calibrate-disk.sh" v2-disk-only "$output/disk-calibration" > "$output/disk-calibration-summary.json"
  jq -e '.success==true and .cleanup.success==true' "$output/disk-calibration-summary.json" >/dev/null
  admission=$(jq -er .admissionPath "$output/disk-calibration-summary.json")
  [[ "$admission" == "$ROOT"/results/* && -f "$admission" && ! -L "$admission" ]]
  cp -- "$admission" "$output/disk-calibration/admission-snapshot.json"
else
  jq -n '{scope:"NORMAL_RESOURCE_PROFILE",networkRequired:false,diskRequired:false,capacityMeasured:false}' > "$output/resource-admission.json"
fi
failure_reason=FIXTURE_PREPARATION_FAILED
bash "$ROOT/infrastructure/tests/prepare-acceptance-data.sh" final-broker-failure "$output" \
  --schema-version 2 --payload-mib "$payload_mib" --client-quota none
wait_model "$output" ReplicaDistributionGoal
bash "$ROOT/infrastructure/tests/prepare-acceptance-data.sh" --verify final-broker-failure "$output" \
  --schema-version 2 --payload-mib "$payload_mib" --client-quota none
snapshot_configs "$output/before"
if jq -e '.observerAvailable==true' "$output/plan.json" >/dev/null; then
  failure_reason=INDEPENDENT_OBSERVER_START_FAILED
  start_observer
fi
jq -n --arg project "$COMPOSE_PROJECT_NAME" --argjson origin "$origin" \
  '{schemaVersion:2,environment:"REAL_KAFKA",composeProject:$project,observerClockId:($project+":pilot-collector"),observerMonotonicOriginNanos:$origin}' > "$output/execution-context.json"
failure_reason=SOURCE_COLLECTOR_START_FAILED
start_source_collector
failure_reason=EXECUTOR_COLLECTOR_START_FAILED
start_executor_collector
failure_reason=EXPERIMENT_SUBMISSION_FAILED
bash "$ROOT/infrastructure/scripts/run-experiment.sh" "$output/input.json" > "$output/accepted.json"
active_id=$(jq -er '.id | select(test("^[A-Za-z0-9_-]+$"))' "$output/accepted.json")
experiment="$RUNNER_RESULTS_DIRECTORY/$active_id"
failure_reason=EXPERIMENT_WATCHDOG
resources_captured=false
deadline=$((SECONDS + 1000))
while (( SECONDS < deadline )); do
  sample "$cc/recovery_control?json=true" control-samples.jsonl control
  if ! source_collector_alive; then failure_reason=SOURCE_COLLECTOR_DIED; exit 1; fi
  if ! http_collector_alive executor; then failure_reason=EXECUTOR_COLLECTOR_DIED; exit 1; fi
  sample "$load/metrics/current" load-samples.jsonl load
  if get "$RUNNER_API_URL/api/experiments/$active_id" > "$output/experiment-current.json"; then
    # WARMING_UP follows profile application and precedes the broker fault.
    # If polling missed it, only inspect after fault confirmation to avoid a stop/exec race.
    if [[ "$resources_captured" == false ]] && jq -e \
        '.state=="WARMING_UP" or (.state=="RUNNING" and .timeline.faultConfirmed!=null)' "$output/experiment-current.json" >/dev/null; then
      failure_reason=RESOURCE_READBACK_FAILED
      resource_before=$(elapsed)
      "$PYTHON" "$helper" resources --output "$output" --profile "$(jq -er .resourceProfile "$output/plan.json")" > "$output/resource-readback.json"
      resource_after=$(elapsed)
      jq -n --arg clock "$COMPOSE_PROJECT_NAME:pilot-collector" --argjson before "$resource_before" --argjson after "$resource_after" \
        --argjson state "$(cat "$output/experiment-current.json")" \
        '{observerClockId:$clock,observerStartElapsedNanos:$before,observerElapsedNanos:$after,experimentState:$state.state,
          faultConfirmed:$state.timeline.faultConfirmed,scope:"RESOURCE_QUERY_WINDOW_NOT_INSTANTANEOUS_EFFECT"}' > "$output/resource-readback-window.json"
      "$PYTHON" "$helper" admission --output "$output" > "$output/resource-admission.json"
      if ! jq -e '.admitted==true' "$output/resource-admission.json" >/dev/null; then
        failure_reason=RESOURCE_PROFILE_NOT_ADMITTED
        exit 1
      fi
      resources_captured=true
      failure_reason=EXPERIMENT_WATCHDOG
    fi
    if ! terminal "$output/experiment-current.json"; then sleep 2; continue; fi
    cp -- "$output/experiment-current.json" "$output/experiment-final.json"
    "$PYTHON" "$helper" capture --output "$output" --experiment "$experiment" > "$output/runner-capture.json"
    # Runner is terminal and its capture is saved. End recovery observations
    # before the long routing-only readback; keep the trap as a no-op fallback.
    failure_reason=INDEPENDENT_OBSERVER_STOP_FAILED
    stop_observer
    if jq -e '.scope=="INDEPENDENT_CASE_ADMISSION_PILOT_NOT_FINAL"' "$output/plan.json" >/dev/null; then
      failure_reason=POST_RUN_ROUTING_AUDIT_FAILED
      routing_classpath=${TASK15_OBSERVER_CLASSPATH:-$ROOT/cruise-control/cruise-control/build/dependant-libs/*}
      if [[ -n ${TASK14_CRUISE_CONTROL_JAR:-} && -z ${TASK15_OBSERVER_CLASSPATH:-} ]]; then
        routing_classpath="$(dirname -- "$TASK14_CRUISE_CONTROL_JAR")/../dependant-libs/*"
      fi
      "$PYTHON" "$ROOT/infrastructure/tests/pilot-routing-audit.py" capture --attempt "$output" \
        --experiment "$experiment" --bootstrap "$RUNNER_KAFKA_BOOTSTRAP_SERVERS" \
        --java "${TASK14_JAVA:-java}" --classpath "$routing_classpath" > "$output/routing-audit-summary.json"
    fi
    collected=true driver_status=COLLECTED failure_reason=ORIGINAL_DATA_COLLECTED
    exit 0
  fi
  sleep 2
done
exit 1
