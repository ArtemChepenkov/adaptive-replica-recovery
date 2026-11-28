#!/usr/bin/env bash
set -euo pipefail

if (( $# != 2 && $# != 4 )); then
  echo 'Usage: run-final-experiments.sh <new evidence dir> <order.csv> [first last]' >&2
  exit 2
fi
order=$(realpath -e -- "$2")
range=("${@:3}")
pilot_evidence=''
if [[ -n ${TASK15_PILOT_EVIDENCE:-} ]]; then
  pilot_evidence=$(realpath -e -- "$TASK15_PILOT_EVIDENCE")
fi
source "$(dirname -- "${BASH_SOURCE[0]}")/end-to-end.sh"
campaign="$ROOT/analysis/campaign.py"
cp -- "$order" "$evidence/order.csv"
order="$evidence/order.csv"
selection=()
if [[ -n ${TASK15_REPETITION:-} ]]; then
  selection+=(--repetition "$TASK15_REPETITION")
fi
if [[ -n "$pilot_evidence" ]]; then
  selection+=(--pilot-evidence "$pilot_evidence" --excluded "$evidence/not-admitted.csv")
fi
python3 "$campaign" batch "$order" "${range[@]}" "${selection[@]}" > "$evidence/batch.tsv"
read -r first scope _ < "$evidence/batch.tsv"
export LAB_CALIBRATION_DIRECTORY="$evidence/admission"
mkdir -- "$evidence/calibration"

check_disk_space() {
  local available
  available=$(df -Pk "$evidence" | awk 'NR == 2 {print $4}')
  if (( available < 5 * 1024 * 1024 )); then
    echo 'Less than 5 GiB available on the experiment evidence filesystem.' >&2
    return 1
  fi
}

validate_profile() {
  local profile=$1 log_dir="${2:-$evidence/calibration/$1}"
  mkdir -- "$log_dir" || return 1
  if ! bash "$ROOT/infrastructure/scripts/apply-profile.sh" validate "$profile" > "$log_dir/initial.json"; then
    if [[ "$profile" == disk-constrained || "$profile" == final-network-disk ]]; then
      bash "$ROOT/infrastructure/scripts/calibrate-disk.sh" "$profile" "$log_dir/disk" > "$log_dir/disk.json" || return 1
    fi
    if [[ "$profile" != disk-constrained && "$profile" != normal ]]; then
      bash "$ROOT/infrastructure/scripts/calibrate-network.sh" "$profile" "$log_dir/network" > "$log_dir/network.json" || return 1
    fi
  fi
  bash "$ROOT/infrastructure/scripts/apply-profile.sh" validate "$profile" > "$log_dir/validated.json"
}

validate_profile_with_retry() {
  local profile=$1
  if validate_profile "$profile"; then
    return 0
  fi
  echo "Calibration failed; retrying once with unchanged criteria: $profile" >&2
  validate_profile "$profile" "$evidence/calibration/$profile-retry-1"
}

run_final_case() {
  local number=$1 scenario=$2 fixture=$3 proof=$4 goal input result task_id profile attempt
  shift 4
  echo "Running final case $number ($scenario)"
  check_disk_space
  python3 "$campaign" render "$order" "$number" "$proof"
  input="$proof/input.json"
  goal=$(jq -er '.recovery.execution.goal' "$input")
  for profile in "$@"; do
    bash "$ROOT/infrastructure/scripts/apply-profile.sh" validate "$profile" > "$proof/validate-$profile.json"
  done
  bash "$prepare" "$fixture" "$proof"
  wait_model "$proof" "$goal"
  bash "$prepare" --verify "$fixture" "$proof"
  verify_cleanup "$proof"
  for attempt in 1 2; do
    awk '{print $1}' /proc/loadavg > "$proof/host-load.txt"
    bash "$ROOT/infrastructure/scripts/run-experiment.sh" "$input" > "$proof/accepted.json"
    active_id=$(jq -er '.id | select(test("^[0-9a-f-]{36}$"))' "$proof/accepted.json")
    result="$RUNNER_RESULTS_DIRECTORY/$active_id"
    python3 "$campaign" record "$proof" "$result" false
    watch_experiment final-campaign "$proof" "$result" 0
    active_id=''
    if (( attempt == 2 )) || ! jq -e '
      .finalState == "FAILED" and .filesComplete == true and .cleanup.success == true and .observedDurationSeconds == 0
    ' "$result/summary.json" >/dev/null || ! jq -se '
      any(.[]; .source == "runner" and .message == "IllegalArgumentException: clock moved before the last recorded state")
      and all(.[]; .message != "STATE_PREPARING")
    ' "$result/events.log" >/dev/null; then
      break
    fi
    echo "Retrying case $number after the Runner clock moved backward before preparation."
    mkdir -- "$proof/clock-retry"
    cp -- "$proof/accepted.json" "$proof/state.json" "$proof/summary-api.json" "$proof/clock-retry/"
    verify_cleanup "$proof/clock-retry"
    bash "$prepare" --verify "$fixture" "$proof"
  done
  python3 "$check" result "$result" final-campaign COMPLETED > "$proof/result.json"
  mkdir -- "$proof/cleanup"
  verify_cleanup "$proof/cleanup"
  if [[ "$scenario" == domain-* ]]; then
    task_id=$(jq -r 'select(.message | startswith("RECOVERY_TASK ")) | .message | split(" ")[1]' "$result/events.log")
    [[ "$task_id" =~ ^[0-9a-f-]{36}$ ]]
    "${compose[@]}" logs --no-color --timestamps --since "$(jq -er '.recoveryStartedAt' "$result/experiment.json")" \
      cruise-control > "$proof/executor.log"
    bash "$prepare" --snapshot "$fixture" "$proof"
    python3 "$campaign" ordering "$proof/executor.log" "$task_id" "$proof"
  fi
  python3 "$campaign" record "$proof" "$result" true
  jq -nc --slurpfile run "$proof/result.json" --slurpfile campaign "$result/campaign.json" \
    '$run[0] + $campaign[0]' >> "$evidence/run-index.jsonl"
  echo "PASS final case $number ($scenario)"
}

check_disk_space
start_acceptance_runtime "$evidence/runtime"
declare -A calibrated
while IFS= read -ru 3 profile; do
  if validate_profile_with_retry "$profile"; then
    calibrated[$profile]=true
  else
    calibrated[$profile]=false
    echo "Calibration blocked: $profile" >&2
    [[ "$scope" == pilot ]] || exit 1
  fi
done 3< <(cut -f5 "$evidence/batch.tsv" | tr ',' '\n' | sort -u)

blocked=0
completed=0
while IFS=$'\t' read -ru 3 number scope scenario fixture profile_list; do
  proof="$evidence/$(printf '%03d' "$number")-$scenario"
  mkdir -- "$proof"
  IFS=, read -ra profiles <<< "$profile_list"
  for profile in "${profiles[@]}"; do
    if [[ "${calibrated[$profile]}" == false ]]; then
      printf '%s\t%s\t%s\n' "$number" "$scenario" "$profile" >> "$evidence/blocked.tsv"
      (( blocked += 1 ))
      continue 2
    fi
  done
  run_final_case "$number" "$scenario" "$fixture" "$proof" "${profiles[@]}"
  (( completed += 1 ))
done 3< "$evidence/batch.tsv"
expected=$(wc -l < "$evidence/batch.tsv")
if (( completed + blocked != expected )); then
  echo "Processed $((completed + blocked)) of $expected selected cases" >&2
  exit 1
fi
echo "Batch results: $completed completed, $blocked blocked"
(( blocked == 0 ))
