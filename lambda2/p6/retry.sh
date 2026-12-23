#!/usr/bin/env bash
set -euo pipefail
[[ $WSL_DISTRO_NAME == GO-MO-P0 && $EUID == 0 ]]
cd "$(dirname "$0")/../.."
export P6_RUN="${P6_RUN:-p6b}"
[[ $P6_RUN == p6b || $P6_RUN == p6c || $P6_RUN == p6e || $P6_RUN == p6f ]]
base=tests/runtime/lambda2_a18
out=$base/$P6_RUN
[[ -s $base/p6/07-audit.json && -s $base/p6/catchup-post.json && ! -e $out/start.json ]]
for step in {1..90}; do
    if ! systemctl is-active --quiet gomo-v2-p6-live; then break; fi
    sleep 1
done
! systemctl is-active --quiet gomo-v2-p6-live || exit 1
[[ -z $(systemctl list-units --no-legend 'gomo-v2-p6*-live.service' 'gomo-v2-p6*-watch.service' 'gomo-v2-p6*-monitor.service') ]]
[[ ! -e /var/lib/gomo/v2/$P6_RUN/live.sqlite ]]
bash lambda2/p6/run.sh baseline
trial() {
    systemd-run --unit="gomo-v2-$P6_RUN-$1" --collect --working-directory="$PWD" \
        --setenv=WSL_DISTRO_NAME=GO-MO-P0 --setenv=P6_RUN="$P6_RUN" --property=MemoryMax=2600M \
        --property=CPUQuota=160% --property=IOWeight=20 --property=RuntimeMaxSec=94000 \
        /bin/bash lambda2/p6/run.sh "${@:2}"
}
trial watch watch
for i in {1..60}; do test ! -s "$out/watch.jsonl" || break; sleep 1; done
test -s "$out/watch.jsonl"
trial live traffic live
for i in {1..90}; do test ! -s "$out/live.jsonl" || break; sleep 1; done
test -s "$out/live.jsonl"
trial monitor monitor
for i in {1..60}; do test ! -s "$out/resources.jsonl" || break; sleep 1; done
test -s "$out/resources.jsonl"
bash lambda2/p6/run.sh audit > "$out/audit.log" 2>&1
