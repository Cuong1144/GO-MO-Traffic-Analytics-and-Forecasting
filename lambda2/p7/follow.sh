#!/usr/bin/env bash
set -euo pipefail
[[ $P7_CLOCK == wall && $WSL_DISTRO_NAME == GO-MO-P0 && $P7_RUN =~ ^p7[a-z][a-z0-9]{0,6}$ ]]
out=tests/runtime/lambda2_a18/$P7_RUN
[[ -s $out/02-w1.json && ! -e $out/02-aligned.json && ! -e $out/stop ]]
for stage in align forecast archive batch intake verify; do
    [[ ! -e $out/stop ]]
    printf '%s %s\n' "$(date -u +%FT%TZ)" "$stage" >> "$out/stages.log"
    bash lambda2/p7/run.sh "$stage"
done
