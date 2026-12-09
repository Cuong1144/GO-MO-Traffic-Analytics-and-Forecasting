#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source M00/env.sh
export PYTHONPATH="$PWD"

evidence=$1
version=$2
shift 2
timeout 220 hdfs dfsadmin -safemode wait
timeout 240 bash -c 'until curl -fsS http://127.0.0.1:11000/oozie/versions >/dev/null 2>&1 && (true >/dev/tcp/127.0.0.1/10000) 2>/dev/null; do sleep 3; done'
python3 -B tests/check_go_mo_e2e.py "$evidence" "$version" "$@" 2>&1 | tee "$evidence/run.log"
