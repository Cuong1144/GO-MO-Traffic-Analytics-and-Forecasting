#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")" && pwd)
source "$root/env.sh"
exec /usr/bin/python3 -B "$root/recovery/smoke.py" "$@"
