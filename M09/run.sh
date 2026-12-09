#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
source "$repo/M00/env.sh"
export PYTHONPATH="$repo"
exec /opt/gomo/recovery/current/bin/python -B -m M09.batch "$@"
