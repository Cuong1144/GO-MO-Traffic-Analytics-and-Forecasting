#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
source M00/env.sh
export PYTHONPATH="$PWD:/var/lib/gomo/m10-test-deps/py310-arrow-25.0.0"
python=/opt/gomo/recovery/current/bin/python
printf '%s\n' 'Waiting for GO-MO services'
timeout 180 bash -c 'until (true >/dev/tcp/127.0.0.1/10000) 2>/dev/null && curl -fsS http://127.0.0.1:11000/oozie/versions >/dev/null; do sleep 3; done'
exec "$python" -B tests/m10_project/case.py launch "$@"
