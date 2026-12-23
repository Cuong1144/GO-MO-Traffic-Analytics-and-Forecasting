#!/bin/bash
set -euo pipefail
[[ $WSL_DISTRO_NAME == GO-MO-P0 && $EUID == 0 && $1 =~ ^e2e[1-9][0-9]{0,3}$ ]]
case "$2" in ingest|stream|bus|archive|batch|dashboard|verify|sensors|live|route|cleaner|timer|ages|clock|probe|publish|serve|seal) ;; *) exit 2 ;; esac
project=$(cd "$(dirname "$0")/../../.." && pwd)
base="$project/tests/runtime/lambda2_a18"
[[ -s "$base/$1/host.json" && ! -e "$base/$1/stop" ]]
cd "$base/v1"
source M00/env.sh
export P2_OUT="$base/p2" P2_PROJECT="$project" P2_STATE=/var/lib/gomo/v2/p2 P3_RUN=p3 P4_RUN=p4 P5_RUN=p5 P6_RUN=p6 E2E_RUN="$1"
export PYTHONNOUSERSITE=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 HADOOP_USER_NAME=gomo
if [[ $2 == dashboard ]]; then export P6_RUN=p6dh9; fi
wheel="$P2_OUT/pymysql-1.1.2-py3-none-any.whl"
echo "e6b1d89711dd51f8f74b1631fe08f039e7d76cf67a42a323d3178f0f25762ed9  $wheel" | sha256sum -c --status
export PYTHONPATH="$PWD:$project:$wheel:/var/lib/gomo/m10-test-deps/py310-arrow-25.0.0:/var/lib/gomo/m10-test-deps/py310-tzdata-2026.6:/opt/gomo/kafka-python/lib/python3.10/site-packages"
umask 077
case "$2" in
  publish|serve|seal)
    [[ $project == /opt/gomo-p8 ]]
    export P6_RUN=p6dh9
    exec /opt/gomo/recovery/current/bin/python -B -u -m lambda2.p8.e2e.serving "$2" ;;
esac
exec ionice -c 2 -n 7 /opt/gomo/recovery/current/bin/python -B -u -m "lambda2.p8.e2e.$2"
