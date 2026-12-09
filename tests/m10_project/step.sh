#!/usr/bin/env bash
set -euo pipefail
repo="$PWD/pipeline"
source "$repo/M00/env.sh"
export PYTHONPATH="$repo:/var/lib/gomo/m10-test-deps/py310-arrow-25.0.0"
exec /opt/gomo/recovery/current/bin/python -B "$repo/tests/m10_project/case.py" "$@"
