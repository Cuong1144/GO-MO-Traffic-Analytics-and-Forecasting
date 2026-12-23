#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
source "$root/M00/env.sh"
if [[ -z ${GOMO_FORECAST_PYTHON:-} ]]; then
    if [[ -x "$root/.venv-m10/bin/python" ]]; then
        export GOMO_FORECAST_PYTHON="$root/.venv-m10/bin/python"
    elif [[ -x /opt/gomo/recovery/current/bin/python ]]; then
        export GOMO_FORECAST_PYTHON=/opt/gomo/recovery/current/bin/python
        arrow=/var/lib/gomo/m10-test-deps/py310-arrow-25.0.0
        if [[ -d "$arrow" ]]; then export PYTHONPATH="$arrow${PYTHONPATH:+:$PYTHONPATH}"; fi
    fi
fi
export PYTHONPATH="$root${PYTHONPATH:+:$PYTHONPATH}"
exec "${GOMO_FORECAST_PYTHON:-python3}" -B -m M11.realtime "$@"
