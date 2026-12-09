#!/usr/bin/env bash
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
source "$here/../M00/env.sh"
exec python3 -B "$here/raw_storage.py" "$@"
