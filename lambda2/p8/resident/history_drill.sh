#!/bin/bash
set -euo pipefail
[[ $WSL_DISTRO_NAME == GO-MO-P0 && $EUID == 0 ]]
project=$PWD
base=/opt/gomo-p8/tests/runtime/lambda2_a18
cd "$base/v1"
source M00/env.sh
export P2_OUT="$base/p2" P2_PROJECT=/opt/gomo-p8 P2_STATE=/var/lib/gomo/v2/p2 P3_RUN=p3 P4_RUN=p4 P5_RUN=p5 P6_RUN=p6dh9 E2E_RUN=e2e9636
export PYTHONNOUSERSITE=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 HADOOP_USER_NAME=gomo
export PYTHONPATH="$PWD:$project:$P2_OUT/pymysql-1.1.2-py3-none-any.whl:/var/lib/gomo/m10-test-deps/py310-arrow-25.0.0:/var/lib/gomo/m10-test-deps/py310-tzdata-2026.6:/opt/gomo/kafka-python/lib/python3.10/site-packages"
exec /opt/gomo/recovery/current/bin/python -B -u -m lambda2.p8.resident.history_drill "$project/tests/runtime/lambda2_a18/p7day" "$1"
