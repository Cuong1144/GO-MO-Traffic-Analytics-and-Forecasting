#!/usr/bin/env bash
set -euo pipefail
[[ $P7_CLOCK == wall && $WSL_DISTRO_NAME == GO-MO-P0 ]]
for stage in preflight prepare exercise; do
    bash lambda2/p7/run.sh "$stage"
done
