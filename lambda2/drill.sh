#!/usr/bin/env bash
# The original WSL distro is never a valid target, including for regression tests.
set -euo pipefail
[[ $WSL_DISTRO_NAME == GO-MO-P0 && $EUID == 0 && $1 =~ ^[a-z0-9_-]+$ ]]
project=$(cd "$(dirname "$0")/.." && pwd)
root="$project/tests/runtime/$1"
test -s "$root/cold.json"
cd "$root/v1"
source M00/env.sh
export PYTHONNOUSERSITE=1 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 HADOOP_USER_NAME=gomo
export PYTHONPATH="$PWD:$PWD/tests:/var/lib/gomo/m10-test-deps/py310-arrow-25.0.0:/var/lib/gomo/m10-test-deps/py310-tzdata-2026.6:/opt/gomo/kafka-python/lib/python3.10/site-packages"
py=/opt/gomo/recovery/current/bin/python
case "$2" in
    restore)
        for _ in $(seq 1 100); do
            if curl -fsS --max-time 2 'http://127.0.0.1:11000/oozie/v2/admin/status?user.name=gomo' 2>/dev/null | grep -q NORMAL &&
               systemctl is-active --quiet gomo-kafka && mysqladmin ping --silent; then break; fi
            sleep 2
        done
        exec "$py" -B "$project/lambda2/restore.py" "$root" "$root/$3";;
    unit)
        exec "$py" -B -m unittest -v test_p1 test_m13 test_m14 test_m15 test_m16 test_m17 \
            M11.test_realtime test_m07_coordination test_m07_forecast test_m06_shared test_m08_shared test_m08_comparison;;
    start)
        test -s "$root/$3/restore.json"
        "$py" -B "$project/lambda2/guard.py" "$root/$3" >&2
        exec bash M00/stack.sh start;;
    sim|csv|batch)
        exec "$py" -B "$project/lambda2/baseline.py" "$root" "$2";;
    install)
        exec "$py" -B "$project/lambda2/install.py" "$root" "$3";;
    check)
        exec "$py" -B "$project/lambda2/check.py" "$root" "$3";;
    *) exit 2;;
esac
