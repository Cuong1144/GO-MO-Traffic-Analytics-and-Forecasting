#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source M00/env.sh
export PYTHONNOUSERSITE=1 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
export PYTHONPATH="$PWD:/var/lib/gomo/m10-test-deps/py310-arrow-25.0.0:/var/lib/gomo/m10-test-deps/py310-tzdata-2026.6:/opt/gomo/kafka-python/lib/python3.10/site-packages"
py=/opt/gomo/kafka-python/bin/python
case "$1" in
    task)
        shift
        case "$1" in G01|G05|G06|G07|M11) py=/opt/gomo/recovery/current/bin/python ;; esac
        exec "$py" -B -m lambda2.task "$@";;
    *) exec "$py" -B -m lambda2.control "$@";;
esac
