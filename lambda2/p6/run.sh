#!/usr/bin/env bash
set -euo pipefail
[[ $WSL_DISTRO_NAME == GO-MO-P0 && $EUID == 0 ]]
project=$(cd "$(dirname "$0")/../.." && pwd)
base="$project/tests/runtime/lambda2_a18"
export P2_OUT="$base/p2" P2_PROJECT="$project" P2_STATE=/var/lib/gomo/v2/p2
cd "$base/v1"
source M00/env.sh
export PYTHONNOUSERSITE=1 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 HADOOP_USER_NAME=gomo
wheel="$P2_OUT/pymysql-1.1.2-py3-none-any.whl"
echo "e6b1d89711dd51f8f74b1631fe08f039e7d76cf67a42a323d3178f0f25762ed9  $wheel" | sha256sum -c --status
export PYTHONPATH="$PWD:$project:$wheel:/var/lib/gomo/m10-test-deps/py310-arrow-25.0.0:/var/lib/gomo/m10-test-deps/py310-tzdata-2026.6:/opt/gomo/kafka-python/lib/python3.10/site-packages"
umask 077
case "$1" in watch|traffic|switch|verify|audit|monitor|faults|bench|profile|checks|catchup|baseline|tune|readiness|test_cache|recover_workers|trial_store|advance|isolation|limits|short|short_recovery|short_grid) cmd="$1"; shift;; *) exit 2;; esac
export P3_RUN=p3 P4_RUN=p4 P6_RUN="${P6_RUN:-p6}"
[[ $P6_RUN =~ ^p6[a-z0-9_]{0,13}$ ]]
mkdir -p "$base/$P6_RUN" "/var/lib/gomo/v2/$P6_RUN"
exec nice -n 10 ionice -c 2 -n 7 /opt/gomo/recovery/current/bin/python -B -u -m "lambda2.p6.$cmd" "$@"
