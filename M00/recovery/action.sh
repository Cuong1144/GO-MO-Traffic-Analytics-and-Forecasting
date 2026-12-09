#!/usr/bin/env bash
set -euo pipefail
runtime=$1
checkpoint=$2
checkpoint_sha=$3
staging=$4
time_limit=$5

source ./env.sh
unset PYTHONHOME
# Python follows the localized script symlink into YARN's file cache.
export PYTHONPATH="$PWD" PYTHONNOUSERSITE=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
umask 077
[[ $(id -un) == gomo && -n ${CONTAINER_ID:-} ]]
[[ ${HADOOP_USER_NAME:-gomo} == gomo ]]
echo "M00_CONTAINER $CONTAINER_ID user=$(id -un) uid=$(id -u) timeout_seconds=$time_limit"

scratch=$(mktemp -d "$PWD/recovery.XXXXXX")
"$runtime" -B probe.py sample "$$" "$scratch/launcher.json" &
sampler=$!
stop_sampler() {
  kill -TERM "$sampler" 2>/dev/null || true
  wait "$sampler"
}
trap 'stop_sampler || true' EXIT

hdfs dfs -get "$checkpoint" "$scratch/checkpoint.pt"
"$runtime" -B probe.py infer "$scratch/checkpoint.pt" "$checkpoint_sha" "$scratch/probe.json"
hdfs dfs -put "$scratch/probe.json" "$staging/probe.json"
stop_sampler
trap - EXIT
printf 'M00_LAUNCHER '
cat "$scratch/launcher.json"
