#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ ${1:-} == kafka ]]; then
    shift
    exec /opt/gomo/kafka-python/bin/python -B -u -m M11.kafka_demo "$@"
fi
source M00/env.sh
if [[ -z ${GOMO_FORECAST_PYTHON:-} ]]; then
    if [[ -x "$PWD/.venv-m10/bin/python" ]]; then
        export GOMO_FORECAST_PYTHON="$PWD/.venv-m10/bin/python"
    elif [[ -x /opt/gomo/recovery/current/bin/python ]]; then
        export GOMO_FORECAST_PYTHON=/opt/gomo/recovery/current/bin/python
        arrow=/var/lib/gomo/m10-test-deps/py310-arrow-25.0.0
        if [[ -d "$arrow" ]]; then export PYTHONPATH="$arrow${PYTHONPATH:+:$PYTHONPATH}"; fi
    fi
fi

port=${GOMO_DEMO_PORT:-8766}
batches=${GOMO_DEMO_BATCHES:-10}
interval=${GOMO_DEMO_INTERVAL:-25}
first_clean=${GOMO_DEMO_CLEAN_FIRST:-/gomo/oozie/m07/runs/0000001-261208202357307-oozie-gomo-W/_CLEAN_READY}
second_clean=${GOMO_DEMO_CLEAN_SECOND:-/gomo/oozie/m07/runs/0000012-261208210307021-oozie-gomo-W/_CLEAN_READY}

tag=$(date -u +%Y%m%d%H%M%S)_$$
stream="sim_m11_demo_$tag"
work="tests/runtime/$stream"
database="${GOMO_DEMO_STATE:-/var/lib/gomo/realtime/demo}/$stream.sqlite"
forecast_root="/gomo/m11_demo/$tag/forecast"
hive_database="m11_demo_$tag"
url="http://127.0.0.1:$port"
logs="${database%.sqlite}"

if curl -fsS --max-time 1 "$url/" >/dev/null 2>&1; then
    echo "Cổng $port đang được sử dụng. Chọn GOMO_DEMO_PORT khác." >&2
    exit 1
fi

printf '%s\n' 'Đang chờ HDFS sẵn sàng ghi dữ liệu.'
if ! timeout 120 hdfs dfsadmin -safemode wait; then
    printf '%s\n' 'HDFS chưa sẵn sàng. Kiểm tra NameNode và DataNode rồi chạy lại demo.' >&2
    exit 1
fi
mkdir -p "$logs"

bash M11/run.sh --db "$database" --port "$port" --minute-stream "$stream" \
    --demo-batches "$batches" --demo-interval-seconds "$interval" \
    --forecast-root "$forecast_root" >"$logs/dashboard.log" 2>&1 &
dashboard=$!
minutes_pid=
forecast_pid=
stop_demo() {
    local pid
    for pid in "$forecast_pid" "$minutes_pid" "$dashboard"; do
        if [[ -n "$pid" ]]; then kill "$pid" 2>/dev/null || true; fi
    done
}
trap stop_demo EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
for attempt in {1..25}; do
    if curl -fsS --max-time 1 "$url/api/status" >/dev/null 2>&1; then break; fi
    if ! kill -0 "$dashboard" 2>/dev/null; then cat "$logs/dashboard.log" >&2; exit 1; fi
    sleep 1
done
curl -fsS --max-time 1 "$url/api/status" >/dev/null
printf 'Dashboard %s/ | Luồng %s | %s lô mỗi %s giây\n' "$url" "$stream" "$batches" "$interval"
printf 'Nhật ký %s\n' "$logs"

bash M02/simulate.sh --start 2025-01-17T01:00 --minutes "$batches" --sensors 300 \
    --minute-only --interval-seconds "$interval" --output "$work" >"$logs/minutes.log" 2>&1 &
minutes_pid=$!

forecast_ok=true
for clean in "$first_clean" "$second_clean"; do
    bash M10/run.sh run --ready "$clean" --checkpoint model_du_bao/best_model.pt \
        --root "$forecast_root" --database "$hive_database" >>"$logs/forecast.log" 2>&1 &
    forecast_pid=$!
    if ! wait "$forecast_pid"; then
        forecast_ok=false
        printf 'Lượt M10 gặp lỗi. Xem %s/forecast.log\n' "$logs" >&2
    fi
    forecast_pid=
done

if ! wait "$minutes_pid"; then
    tail -n 10 "$logs/minutes.log" >&2
else
    printf 'M02 đã phát đủ %s lô. Dashboard tiếp tục chạy tại %s/.\n' "$batches" "$url"
fi
minutes_pid=
if "$forecast_ok"; then
    printf 'M10 đã công bố hai lượt dự báo. Theo dõi thời điểm M11 nhận tại %s/dashboard.log.\n' "$logs"
fi
wait "$dashboard"

