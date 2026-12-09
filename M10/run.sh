#!/usr/bin/env bash
set -euo pipefail
repo=$(cd "$(dirname "$0")/.." && pwd)
source "$repo/M00/env.sh"
cd "$repo"
export GOMO_FORECAST_WEBHDFS="${GOMO_FORECAST_WEBHDFS-http://127.0.0.1:19870}"
exec "${GOMO_FORECAST_PYTHON:-python3}" -B -m M10.batch "$@"
