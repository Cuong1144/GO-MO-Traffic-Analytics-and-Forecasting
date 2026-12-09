#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source M00/env.sh
export PYTHONPATH="$PWD"
version=$1
shift
evidence=${GOMO_M07_EVIDENCE:-tests/runtime/m07_coordination_20261208/$version}
mkdir -p "$evidence"
timeout 220 hdfs dfsadmin -safemode wait
timeout 230 bash -c 'until curl -fsS http://127.0.0.1:11000/oozie/versions >/dev/null 2>&1 && (true >/dev/tcp/127.0.0.1/10000) 2>/dev/null; do sleep 3; done'
if [[ ${1:-} == deploy ]]; then
    bash M07/run.sh deploy --version "$version" --reuse-sharelib 2>&1 | tee "$evidence/deploy.log"
    shift
fi

if [[ ${1:-} == existing ]]; then
    mode=$2
    job=$(cat "$evidence/$mode-id.txt")
    python3 -B tests/check_m07_coordination.py "$version" "$mode" "$evidence" "$job" 2>&1 | tee "$evidence/$mode-final.log"
    exit
fi

for mode in "$@"; do
    python3 -B tests/check_m07_coordination.py "$version" "$mode" "$evidence" 2>&1 | tee "$evidence/$mode.log"
done
