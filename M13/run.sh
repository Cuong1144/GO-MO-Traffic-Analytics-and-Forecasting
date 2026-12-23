#!/usr/bin/env bash
set -euo pipefail
export PYTHONPATH="$(cd "$(dirname "$0")/.." && pwd)"
exec /opt/gomo/kafka-python/bin/python -B -m M13.producer "$@"
