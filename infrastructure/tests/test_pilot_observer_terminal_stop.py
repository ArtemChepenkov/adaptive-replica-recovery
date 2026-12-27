"""Execute the terminal path without Kafka: no observation survives into routing."""
import json
import os
from pathlib import Path
import shlex
import subprocess

import pytest

ROOT = Path(__file__).resolve().parents[2]
DRIVER = ROOT / "infrastructure/tests/run-coordinated-pilot.sh"


def linux(path):
    return "/mnt/" + path.drive[0].lower() + path.as_posix()[2:] if os.name == "nt" else str(path)


def run_shell(path):
    command = ["bash", str(path)] if os.name != "nt" else ["wsl", "-d", "Ubuntu", "--exec", "bash", linux(path)]
    return subprocess.run(command, capture_output=True, text=True, timeout=30)


@pytest.mark.parametrize("stop_fails", [False, True])
def test_terminal_capture_stops_observer_before_blocking_routing(tmp_path, stop_fails):
    source = DRIVER.read_text(encoding="utf-8")
    terminal = source[source.index('    cp -- "$output/experiment-current.json"'):source.index("    collected=true")]
    fake = tmp_path / "fake-python"
    fake.write_text('''#!/bin/bash
set -euo pipefail
if [[ "$1" == /fake/pilot-helper ]]; then
  printf 'capture\n' >> "$output/events"
  touch "$output/captured"
else
  [[ -f "$output/observer-closed" ]] || { echo 'routing started with live observer' >&2; exit 87; }
  printf 'routing\n' >> "$output/events"
  sleep .1
  [[ -f "$output/observer-closed" ]]
fi
''', encoding="utf-8", newline="\n")
    (tmp_path / "experiment-current.json").write_text('{"state":"COMPLETED"}', encoding="utf-8")
    harness = tmp_path / "terminal.sh"
    harness.write_text("set -euo pipefail\n" + f'''
export output={shlex.quote(linux(tmp_path))}
PYTHON="$output/fake-python"
chmod +x "$PYTHON"
ROOT=/fake/root
helper=/fake/pilot-helper
experiment=/fake/experiment
RUNNER_KAFKA_BOOTSTRAP_SERVERS=localhost:1
TASK14_JAVA=/fake/java
stop_observer() {{
  [[ -f "$output/captured" ]] || exit 88
  printf 'stop\n' >> "$output/events"
  [[ {str(stop_fails).lower()} == false ]] || return 89
  touch "$output/observer-closed"
}}
jq() {{ return 0; }}
''' + terminal, encoding="utf-8", newline="\n")
    completed = run_shell(harness)
    events = (tmp_path / "events").read_text().splitlines()
    if stop_fails:
        assert completed.returncode != 0, completed.stdout + completed.stderr
        assert events == ["capture", "stop"]
        assert not (tmp_path / "routing-audit-summary.json").exists()
    else:
        assert completed.returncode == 0, completed.stdout + completed.stderr
        assert events == ["capture", "stop", "routing"]


def test_stop_observer_reaps_owned_child_and_second_call_is_noop(tmp_path):
    source = DRIVER.read_text(encoding="utf-8")
    function = "stop_observer() {" + source.split("stop_observer() {", 1)[1].split("\n}\n", 1)[0] + "\n}\n"
    child = tmp_path / "observer-child.sh"
    child.write_text('''#!/bin/bash
set -euo pipefail
touch "$output/child-ready"
while [[ ! -f "$output/observer.stop" ]]; do
  printf 'sample\n' >> "$output/child-samples"
  sleep .02
done
printf '{"passed":true,"helperClosed":true,"stopRequested":true}\n' > "$output/observer-summary.json"
''', encoding="utf-8", newline="\n")
    harness = tmp_path / "stop.sh"
    harness.write_text("set -euo pipefail\n" + function + f'''
export output={shlex.quote(linux(tmp_path))}
setsid bash "$output/observer-child.sh" &
observer_pid=$!
trap 'touch "$output/observer.stop"; [[ -z "${{observer_pid:-}}" ]] || wait "$observer_pid" || true' EXIT
for _ in {{1..100}}; do [[ -f "$output/child-ready" && -s "$output/child-samples" ]] && break; sleep .02; done
[[ -f "$output/child-ready" && -s "$output/child-samples" ]]
stop_observer
[[ -z "$observer_pid" ]]
cp "$output/observer-process-cleanup.json" "$output/first-cleanup.json"
count=$(wc -l < "$output/child-samples")
sleep .1
[[ $(wc -l < "$output/child-samples") == "$count" ]]
stop_observer
cmp "$output/first-cleanup.json" "$output/observer-process-cleanup.json"
''', encoding="utf-8", newline="\n")
    completed = run_shell(harness)
    assert completed.returncode == 0, completed.stdout + completed.stderr
    receipt = json.loads((tmp_path / "observer-process-cleanup.json").read_text())
    assert receipt == {"exitCode": 0, "processGroupGone": True}
