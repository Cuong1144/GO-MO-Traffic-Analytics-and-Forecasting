#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export PYTHONNOUSERSITE=1
exec /opt/gomo/kafka-python/bin/python -B -m M12 "$@"
