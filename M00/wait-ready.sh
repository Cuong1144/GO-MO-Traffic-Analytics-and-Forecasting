#!/usr/bin/env bash
set -euo pipefail
# Called as gomo by systemd with /etc/gomo/hadoop.env.
for ((attempt=1;attempt<=60;attempt++)); do
  if (true >/dev/tcp/127.0.0.1/19000) 2>/dev/null; then
    timeout 120 "$HADOOP_HOME/bin/hdfs" dfsadmin -safemode wait
    if [[ ${1:-} != metastore ]]; then exit 0; fi
    for ((i=1;i<=60;i++)); do
      if (true >/dev/tcp/127.0.0.1/19083) 2>/dev/null; then exit 0; fi
      sleep 2
    done
    echo "Hive Metastore failed to start" >&2
    exit 1
  fi
  sleep 2
done
echo "NameNode unavailable" >&2
exit 1
