#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source M00/env.sh
out=${GOMO_TEST_OUTPUT:-tests/runtime/m03_m05_20261208}
mkdir -p "$out"
if [[ ${1:-} == sensors && $EUID == 0 ]]; then
  systemctl start gomo-metastore gomo-hiveserver2 gomo-oozie
fi
timeout 180 bash -c 'until (true >/dev/tcp/127.0.0.1/10000) 2>/dev/null; do sleep 3; done'

case ${1:-} in
  sensors)
    runuser -u gomo --preserve-environment -- timeout 180 hdfs dfsadmin -safemode wait
    bash M03/run.sh 2>&1 | tee "$out/m03-first.log"
    bash M03/run.sh 2>&1 | tee "$out/m03-rerun.log"
    diff <(sed -n 's/^PASS M03 .*metadata_version=\([a-f0-9]*\).*/\1/p' "$out/m03-first.log") \
         <(sed -n 's/^PASS M03 .*metadata_version=\([a-f0-9]*\).*/\1/p' "$out/m03-rerun.log")
    grep -q 'reused=True .*capability=available operation=unknown' "$out/m03-rerun.log"
    ;;
  clean)
    timeout 180 hdfs dfsadmin -safemode wait
    python3 -B M05/test_m05.py 2>&1 | tee "$out/m05-fixture.log"
    ;;
  deploy)
    timeout 120 bash -c 'until curl -fsS http://127.0.0.1:11000/oozie/versions; do sleep 3; done'
    bash M07/run.sh deploy --version "$2" 2>&1 | tee "$out/m07-deploy.log"
    ;;
  workflow)
    version=$2
    expectation=$3
    window=$4
    for _ in {1..30}; do
      if grep -q '^PASS M03 ' "$out/m03-rerun.log"; then break; fi
      sleep 3
    done
    metadata=$(sed -n 's/^PASS M03 .*metadata_version=\([a-f0-9]*\).*/\1/p' "$out/m03-rerun.log")
    [[ $metadata =~ ^[0-9a-f]{64}$ ]]
    case "$expectation" in
      recovered) options=(--refresh-sensors --failure after-archive) ;;
      clean-failure) options=(--failure clean-version) ;;
      *) exit 2 ;;
    esac
    bash M07/run.sh workflow --version "$version" --window "$window" --metadata-version "$metadata" \
      --force "${options[@]}" | tee "$out/m07-$expectation-submit.log"
    job=$(awk '/^job: / {print $2}' "$out/m07-$expectation-submit.log")
    PYTHONPATH="$PWD" python3 -B M07/check.py "$job" --expect "$expectation" --timeout 1600 \
      2>&1 | tee "$out/m07-$expectation.log"
    bash M07/run.sh info "$job" >"$out/m07-$expectation-actions.json"
    if [[ $expectation == recovered ]]; then
      hdfs dfs -cat "/gomo/oozie/m07/runs/$job/_CLEAN_READY" >"$out/_CLEAN_READY.json"
    fi
    ;;
  *) echo 'usage: run_m03_m05.sh sensors|clean|deploy <version>|workflow <version> <expectation> <window>' >&2; exit 2 ;;
esac
