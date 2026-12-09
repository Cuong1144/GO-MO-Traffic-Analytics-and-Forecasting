#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source M00/env.sh
export PYTHONPATH="$PWD"
evidence=${GOMO_M06_EVIDENCE:-tests/runtime/m06_20261208}
mkdir -p "$evidence"

mode=$1
version=$2
case "$mode" in
  raw)
    # This fixture is a closed Flume window from the GO-MO pilot.
    args=(--window year=2022/month=01/day=01/hour=03 --refresh-sensors --force)
    ;;
  clean|recovered)
    root=/gomo/m06_checks/$(basename "$evidence")
    marker=$root/request-$mode-$(date +%s)-$$.json
    python3 -B - "$mode" "$evidence" >"$evidence/request-$mode.json" <<'PY'
import json
from pathlib import Path
import sys

mode, directory = sys.argv[1:]
source = json.loads(Path("M09/runtime/acceptance/request.json").read_bytes())
release = json.loads((Path(directory) / "m09-release.json").read_bytes()) if mode == "recovered" else None
print(json.dumps(dict(date_madrid=source["target_start"][:10], clean=source["sources"],
                      recovered=release["ready"] if release else None)))
PY
    hdfs dfs -mkdir -p "$root"
    hdfs dfs -put "$evidence/request-$mode.json" "$marker"
    args=(--analytics-request "$marker")
    ;;
  *) exit 2 ;;
esac
bash M07/run.sh workflow --version "$version" "${args[@]}" | tee "$evidence/$mode-submit.log"
job=$(awk '/^job: / {print $2}' "$evidence/$mode-submit.log")
/opt/gomo/recovery/current/bin/python -B tests/check_m06_shared.py "$job" "$mode" "$evidence" 2>&1 | tee "$evidence/$mode-check.log"
