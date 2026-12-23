#!/usr/bin/env bash
set -euo pipefail
[[ $WSL_DISTRO_NAME == GO-MO-P0 && $EUID == 0 ]]
cd "$(dirname "$0")/../.."
unit=gomo-v2-p2-api.service
case "${1:-}" in
    start)
        [[ -z $(ss -lntH sport = :18767) ]] || { echo "Port 18767 busy" >&2; exit 1; }
        systemd-run --unit="$unit" --collect --setenv=WSL_DISTRO_NAME=GO-MO-P0 \
            --working-directory="$PWD" --property=CPUQuota=75% --property=IOWeight=20 \
            --property=MemoryMax=1024M --property=NoNewPrivileges=yes /bin/bash lambda2/p2/run.sh serve
        for i in {1..30}; do
            if curl -fs --max-time 4 http://127.0.0.1:18767/api/status >/dev/null; then exit 0; fi
            sleep 1
        done
        journalctl -u "$unit" -n 8 --no-pager
        exit 1;;
    stop)
        if systemctl is-active --quiet "$unit"; then
            [[ $(systemctl show -p WorkingDirectory --value "$unit") == "$PWD" ]]
            systemctl stop "$unit"
        fi;;
    *) echo "usage: api.sh start|stop" >&2; exit 2;;
esac
