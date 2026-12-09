#!/usr/bin/env bash
set -euo pipefail
repo="$PWD/pipeline"
source "$repo/M00/env.sh"
export PYTHONPATH="$repo"
if [[ $1 == recovery-child ]]; then
    shift
    exec /opt/gomo/recovery/current/bin/python -B -m M09.orchestration "$@"
fi
# Shell capture-output expects Java properties on stdout.
exec python3 -B "$repo/M07/steps.py" "$@"
