#!/usr/bin/env bash
# systemd services alone do not keep an idle WSL distro running.
while systemctl is-active --quiet gomo-stack-m17 gomo-stack-m11 gomo-stack-g01; do
    sleep 5
done
