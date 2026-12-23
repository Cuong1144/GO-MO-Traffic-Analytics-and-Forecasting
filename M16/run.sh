#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
source "$root/M00/env.sh"
export PYTHONPATH="$root:/var/lib/gomo/m10-test-deps/py310-arrow-25.0.0:/opt/gomo/kafka-python/lib/python3.10/site-packages"
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
exec /opt/gomo/recovery/current/bin/python -B -m M16.worker "$@"
