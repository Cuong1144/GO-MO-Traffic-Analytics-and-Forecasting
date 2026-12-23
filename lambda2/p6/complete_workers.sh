#!/usr/bin/env bash
set -euo pipefail
[[ $WSL_DISTRO_NAME == GO-MO-P0 && $P6_RUN == p6d && $EUID == 0 ]]
cd "$(dirname "$0")/../.."
base=tests/runtime/lambda2_a18
export P3_RUN=p3_p6d P4_RUN=p4_p6d
exec >> "$base/p6d/worker.log" 2>&1
step() {
  [[ ! -s $base/$1.json ]] || return 0
  for unit in live monitor watch; do systemctl is-active --quiet "gomo-v2-p6c-$unit"; done
  date -Ins
  shift
  bash "$@"
}
step p4_p6d/01-resume lambda2/p6/run.sh recover_workers G05
step p3_p6d/01-transport lambda2/p6/run.sh recover_workers G02
step p4_p6d/02-clock lambda2/p4/run.sh clock
step p4_p6d/03-model lambda2/p4/run.sh model
step p4_p6d/04-transfer lambda2/p6/run.sh recover_workers transfer
step p4_p6d/04-sinks lambda2/p6/run.sh recover_workers sinks
step p4_p6d/04-readback lambda2/p4/run.sh verify
