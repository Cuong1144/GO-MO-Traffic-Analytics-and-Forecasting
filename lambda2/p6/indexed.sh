#!/usr/bin/env bash
# Fresh database, counters and isolated gateway. Never modify an existing publication.
set -euo pipefail
[[ $WSL_DISTRO_NAME == GO-MO-P0 && $EUID == 0 && $P6_RUN =~ ^p6di[a-z0-9]{0,5}$ ]]
cd "$(dirname "$0")/../.."
out=tests/runtime/lambda2_a18/$P6_RUN
mkdir "$out"
exec > "$out/run.log" 2>&1
for task in trial_store drill restart; do
    for unit in live monitor watch; do systemctl is-active --quiet "gomo-v2-p6c-$unit"; done
    date -Ins
    if [[ $task == trial_store ]]; then
        bash lambda2/p6/run.sh trial_store
    else
        bash lambda2/p6/run.sh advance "$task"
    fi
done
