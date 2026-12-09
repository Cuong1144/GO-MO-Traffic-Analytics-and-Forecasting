#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
source M00/env.sh
export PYTHONPATH="$PWD:/var/lib/gomo/m10-test-deps/py310-arrow-25.0.0"
printf '%s\n' 'Waiting for HiveServer2'
timeout 180 bash -c 'until (true >/dev/tcp/127.0.0.1/10000) 2>/dev/null; do sleep 3; done'
exec /opt/gomo/recovery/current/bin/python -B tests/m10_project/faults.py "$@"
