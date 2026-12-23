#!/usr/bin/env python3
"""Select broker-specific sections from one real Kafka dynamic-config read-back."""
import json
from pathlib import Path
import re
import sys


def broker_configs(text, expected):
    if not isinstance(expected, dict) or not 1 <= len(expected) <= 6 \
            or any(not re.fullmatch(r"[0-9]+", key) for key in expected):
        raise ValueError("one to six explicit participating broker IDs required")
    sections = {}
    pattern = r"(?ms)^Dynamic configs for broker ([0-9]+) are:.*?(?=^(?:Dynamic configs for broker [0-9]+ are:|Default configs for brokers in the cluster are:)|\Z)"
    for match in re.finditer(pattern, text):
        broker = match[1]
        if broker in sections:
            raise ValueError("duplicate broker config section")
        sections[broker] = match[0].strip()
    if not set(expected).issubset(sections):
        raise ValueError("missing participating broker config sections")
    return {broker: sections[broker] for broker in expected}


def readback_signature(document):
    control = document.get('coordinatedControl') or {}
    action = control.get('lastAction') or {}
    generation = action.get('actionGeneration')
    if action.get('status') != 'CONFIRMED' or type(generation) is not int or generation < 0:
        return ''
    # A stale phase needs its own read-back even when fallback already equals
    # the applied limits. Ordinary observation phases do not change configs.
    phase = 'METRICS_STALE' if control.get('phase') == 'METRICS_STALE' else 'CURRENT'
    return f'{generation}:{phase}'


def main():
    if sys.argv[1:2] == ['--signature']:
        captured = Path(sys.argv[2])
        if captured.stat().st_size > 2 * 1024 * 1024:
            raise ValueError('oversized control snapshot')
        print(readback_signature(json.loads(captured.read_text())))
        return
    captured, actual = map(Path, sys.argv[1:])
    if max(captured.stat().st_size, actual.stat().st_size) > 2 * 1024 * 1024:
        raise ValueError("oversized broker read-back")
    expected = json.loads(captured.read_text())["coordinatedControl"]["lastAction"]["brokerStatuses"]
    print(json.dumps(broker_configs(actual.read_text(), expected)))


if __name__ == "__main__":
    main()
