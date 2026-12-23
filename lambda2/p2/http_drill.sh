#!/usr/bin/env bash
# Disposable MySQL + private SQLite stores. No service or listener is replaced.
set -euo pipefail
[[ $WSL_DISTRO_NAME == GO-MO-P0 && $EUID == 0 && $1 =~ ^p6dh[a-z0-9]{1,5}$ ]]
cd "$(dirname "$0")/../.."
out="$PWD/tests/runtime/lambda2_a18/$1"
[[ ! -e "$out" && $(realpath -m "$out") == "$out" ]]
mkdir "$out"
exec systemd-run --quiet --wait --pipe --collect --unit=gomo-v2-http-private \
  --working-directory="$PWD" --setenv=WSL_DISTRO_NAME=GO-MO-P0 \
  --setenv=P3_RUN=p3 --setenv=P4_RUN=p4 --setenv=P6_RUN="$1" \
  --property=CPUQuota=75% --property=IOWeight=10 --property=MemoryMax=1850M \
  --property=RuntimeMaxSec=720 --property=MemorySwapMax=0 \
  --property=TemporaryFileSystem=/tmp:size=1300M,mode=1777 \
  --property=InaccessiblePaths=/run/mysqld --property=ProtectSystem=strict \
  --property=ReadWritePaths="$out" /bin/bash lambda2/p2/run.sh http_drill > "$out/driver.log" 2>&1
