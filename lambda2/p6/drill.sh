#!/usr/bin/env bash
# New finite trial, after the isolated V1 stack is ready. Never reuse a run ID.
set -euo pipefail
[[ $WSL_DISTRO_NAME == GO-MO-P0 && $EUID == 0 ]]
cd "$(dirname "$0")/../.."
run=${P6_RUN:?Choose a new trial}
[[ $run =~ ^p6[a-z0-9_]{1,9}$ ]]
out=tests/runtime/lambda2_a18/$run
[[ -s $out/start.json && -s $out/regression-windows.log && ! -e $out/watch.jsonl ]]
[[ ! -e /var/lib/gomo/v2/$run && ! -e /var/lib/gomo/v2/p3_$run && ! -e /var/lib/gomo/v2/p4_$run ]]
[[ -z $(systemctl list-units --no-legend 'gomo-v2-*') ]]
bash lambda2/p2/api.sh start
systemd-run --unit=gomo-v2-p6-m17 --uid=gomo --collect --working-directory=/opt/gomo-v2/a4 \
  --setenv=WSL_DISTRO_NAME=GO-MO-P0 --property=CPUQuota=35% --property=RuntimeMaxSec=93000 \
  /bin/bash lambda2/run.sh task M17
launch_trial() {
    systemd-run --unit="gomo-v2-$run-$1" --collect --working-directory="$PWD" \
      --setenv=WSL_DISTRO_NAME=GO-MO-P0 --setenv="P6_RUN=$run" --property=MemoryMax=2600M \
      --property=CPUQuota=160% --property=IOWeight=20 --property=RuntimeMaxSec=95000 \
      /bin/bash lambda2/p6/run.sh "${@:2}"
}
wait_for_gate() {
    for ((k=0;k<$2;k++)); do
        if [[ -s $out/$1 ]]; then return 0; fi
        sleep 1
    done
    echo "Missing $1" >&2
    return 1
}
launch_trial watch watch
wait_for_gate watch.jsonl 60
launch_trial fast traffic fast
launch_trial live traffic live
wait_for_gate live.jsonl 90
launch_trial monitor monitor
bash lambda2/p6/run.sh verify
wait_for_gate fast.json 900
bash lambda2/p6/run.sh switch > "$out/switch.log" 2>&1
bash lambda2/p6/workers.sh
bash lambda2/p6/run.sh faults
bash lambda2/p6/run.sh bench
bash lambda2/p6/run.sh profile
bash lambda2/p6/run.sh profile explain
bash lambda2/drill.sh lambda2_a18 unit > "$out/regression.log" 2>&1
bash lambda2/p6/run.sh checks > "$out/checks.log" 2>&1
bash lambda2/p6/run.sh audit
# An open WSL session is needed while the clock runs.
wait_for_gate 07-audit.json 94000
cat "$out/07-audit.json"
