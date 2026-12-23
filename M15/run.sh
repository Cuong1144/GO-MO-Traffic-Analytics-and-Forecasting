#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
source "$root/M00/env.sh"
export PYTHONPATH="$root:/var/lib/gomo/m10-test-deps/py310-arrow-25.0.0:/var/lib/gomo/m10-test-deps/py310-tzdata-2026.6:/opt/gomo/kafka-python/lib/python3.10/site-packages"
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
exec /opt/gomo/recovery/current/bin/python -B -m M15.worker "$@"
