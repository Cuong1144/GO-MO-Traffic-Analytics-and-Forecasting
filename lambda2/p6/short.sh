#!/usr/bin/env bash
set -euo pipefail
[[ $WSL_DISTRO_NAME == GO-MO-P0 && $EUID == 0 && $1 =~ ^p6s[abc][0-9]{1,4}$ ]]
cd "$(dirname "$0")/../.."
base=tests/runtime/lambda2_a18
out=$base/$1
[[ -f "$base/p6f/07-audit.json" && ! -e "$out" && ! -e /var/lib/gomo/v2/$1 ]]
case "${1:3:1}" in
 a) args=(short day); quota=115%; cap=5400;;
 b) args=(short hour); quota=150%; cap=4800;;
 c) args=(short_recovery); quota=85%; cap=1200;;
esac
mkdir "$out"
exec systemd-run --unit="gomo-v2-$1-short" --wait --pipe --collect --working-directory="$PWD" \
    --setenv=WSL_DISTRO_NAME=GO-MO-P0 --setenv=P6_RUN="$1" --property=MemoryMax=1950M \
    --property=CPUQuota="$quota" --property=IOWeight=10 --property=RuntimeMaxSec="$cap" \
    /bin/bash lambda2/p6/run.sh "${args[@]}" > "$out/driver.log" 2>&1
