#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
source "$here/../M00/env.sh"
export PYTHONPATH="$here/.."
exec python3 -B "$here/control.py" "$@"
