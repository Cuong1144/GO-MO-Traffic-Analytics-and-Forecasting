#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
exec /opt/gomo/kafka-python/bin/python -I -B M00/stack.py "$@"
