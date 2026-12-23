#!/usr/bin/env bash
set -euo pipefail
[[ $WSL_DISTRO_NAME == GO-MO-P0 && $P6_RUN == p6d && $EUID == 0 ]]
cd "$(dirname "$0")/../.."
out=tests/runtime/lambda2_a18/p6d
bash lambda2/p6/run.sh checks > "$out/checks.log" 2>&1
bash lambda2/p6/run.sh test_cache > "$out/cache.log" 2>&1
bash lambda2/drill.sh lambda2_a18 unit > "$out/regression.log" 2>&1
tail -n 4 "$out/regression.log"
