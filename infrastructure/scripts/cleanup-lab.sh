#!/usr/bin/env bash
set -euo pipefail
ROOT=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
[[ $# -le 1 ]] || { echo 'Expected at most one cleanup operation.' >&2; exit 2; }
exec python3 "$ROOT/infrastructure/scripts/client-quota-policy.py" cleanup --phase "${1:-all}"
