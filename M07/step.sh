#!/usr/bin/env bash
set -euo pipefail
repo="$PWD/pipeline"
source "$repo/M00/env.sh"
export PYTHONPATH="$repo"
if [[ $1 == forecast-m10 ]]; then
    shift
    export PYTHONPATH="$repo:/var/lib/gomo/m10-test-deps/py310-arrow-25.0.0"
    export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
    exec /opt/gomo/recovery/current/bin/python -B -m M07.forecast "$@"
fi
if [[ $1 == recovery-child ]]; then
    shift
    exec /opt/gomo/recovery/current/bin/python -B -m M09.orchestration "$@"
fi
# Shell capture-output expects Java properties on stdout.
exec python3 -B "$repo/M07/steps.py" "$@"
