#!/usr/bin/env bash
# Request a single catch-up pass. No permanent unit, no change to Oozie.
set -euo pipefail
[[ $WSL_DISTRO_NAME == GO-MO-P0 && $EUID == 0 ]]
run=${P5_RUN:-p5}
[[ $run =~ ^p5[a-z0-9_]{0,13}$ ]]
project=$(cd "$(dirname "$0")/../.." && pwd)
case "$*" in
    "g08 --pause") unit=wait; gate=01-wait ;;
    "g08") unit=g08; gate=01-g08 ;;
    "jobs") unit=m07; gate=06-scan ;;
    *) exit 2 ;;
esac
out="$project/tests/runtime/lambda2_a18/$run"
[[ -s $out/watch.jsonl && ! -e $out/finish ]]
name="gomo-v2-$run-$unit"
systemd-run --unit="$name" --collect --on-active=2s --timer-property=AccuracySec=1s \
    --working-directory="$project" --setenv=WSL_DISTRO_NAME=GO-MO-P0 --setenv=P5_RUN="$run" \
    /bin/bash lambda2/p5/run.sh "$@"
for ((i=0;i<600;i++)); do
    if ! systemctl is-active --quiet "$name.timer" && ! systemctl is-active --quiet "$name.service"; then
        journalctl -u "$name.service" --no-pager -o cat -n 30 > "$out/$unit.timer.log"
        grep -Fq "$name.service: Deactivated successfully." "$out/$unit.timer.log"
        test -s "$out/$gate.json"
        exit
    fi
    sleep 1
done
exit 1
