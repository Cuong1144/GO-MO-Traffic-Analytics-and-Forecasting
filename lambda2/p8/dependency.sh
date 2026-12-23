#!/bin/bash
set -euo pipefail
[[ $WSL_DISTRO_NAME == GO-MO-P0 && $EUID == 0 && $1 =~ ^p8d[1-9][0-9]{0,3}$ ]]
case "$2" in legacy_scope|standalone|verify_branch|v2_scan) ;; *) exit 2 ;; esac
project=$(cd "$(dirname "$0")/../.." && pwd)
base="$project/tests/runtime/lambda2_a18"
[[ -f "$base/$1/00-base.json" && ! -e "$base/$1/stop" ]]
cd "$base/v1"
export P2_OUT="$base/p2" P2_PROJECT="$project" P2_STATE=/var/lib/gomo/v2/p2 P3_RUN=p3 P5_RUN=p5
export PYTHONNOUSERSITE=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 HADOOP_USER_NAME=gomo
wheel="$P2_OUT/pymysql-1.1.2-py3-none-any.whl"
echo "e6b1d89711dd51f8f74b1631fe08f039e7d76cf67a42a323d3178f0f25762ed9  $wheel" | sha256sum -c --status
export PYTHONPATH="$PWD:$project:$wheel:/var/lib/gomo/m10-test-deps/py310-arrow-25.0.0:/var/lib/gomo/m10-test-deps/py310-tzdata-2026.6:/opt/gomo/kafka-python/lib/python3.10/site-packages"
umask 077
exec ionice -c 2 -n 7 /opt/gomo/recovery/current/bin/python -B -u -m "lambda2.p8.$2" "$1"
