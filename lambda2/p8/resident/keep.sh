#!/bin/bash
# A foreground WSL client prevents idle shutdown while the clone is in use.
set -eu
[[ ${WSL_DISTRO_NAME:-} == GO-MO-P0 ]]
exec 9>/var/lib/gomo-p8/client.lock
flock -n 9 || exit 0
while systemctl is-enabled --quiet gomo-p8-worker.service && [[ ! -e /var/lib/gomo-p8/release-client ]]; do
    sleep 20
done
