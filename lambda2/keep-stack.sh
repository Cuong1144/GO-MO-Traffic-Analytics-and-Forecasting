#!/usr/bin/env bash
set -eu
# Covers timer-only, replay-only and view-only modes, even without M11 or G01.
while systemctl list-units --state=active,activating,deactivating --no-legend --plain \
    'gomo-v2-*.service' 'gomo-v2-*.timer' | grep -q '^gomo-v2-'; do
    sleep 5
done
