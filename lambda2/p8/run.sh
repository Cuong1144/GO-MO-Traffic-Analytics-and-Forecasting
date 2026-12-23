#!/bin/bash
set -euo pipefail
[[ $WSL_DISTRO_NAME == GO-MO-P0 && $EUID == 0 && $1 =~ ^p8s[1-9][0-9]{0,3}$ ]]
project=$(cd "$(dirname "$0")/../.." && pwd)
base="$project/tests/runtime/lambda2_a18"
run=$1
shift
for part in "$@"; do
    cpu=100 mem=1024
    case "$part" in
        start|orc|finish|r0|r2|r4) ;;
        kafka) mem=1536 ;;
        r1) cpu=65 ;;
        r3) mem=768 ;;
        *) exit 2 ;;
    esac
    systemd-run --wait --pipe --collect --quiet --unit="gomo-$run-$part" \
        --working-directory="$project" --setenv=WSL_DISTRO_NAME=GO-MO-P0 \
        -p CPUQuota="$cpu%" -p MemoryMax="${mem}M" -p MemorySwapMax=0 \
        -p IOWeight=10 -p CPUWeight=10 -p Nice=15 -p RuntimeMaxSec=300 \
        /bin/bash lambda2/p8/worker.sh "$run" "$part"
done
