#!/usr/bin/env bash
set -euo pipefail
[[ $EUID == 0 ]] || { echo 'Run as root on GO-MO.' >&2; exit 1; }
cd "$(dirname "$0")"
exec 9>/opt/gomo/.kafka-setup.lock
flock 9
bin=/opt/gomo/kafka/bin
test -x "$bin/kafka-storage.sh" || { echo 'Run M00/kafka/setup.sh first.' >&2; exit 1; }
conf=/etc/gomo/kafka/server.properties
unit=/etc/systemd/system/gomo-kafka.service
data=/var/lib/gomo/kafka
if systemctl is-active --quiet gomo-kafka; then
  if ! cmp -s server.properties "$conf" || ! cmp -s gomo-kafka.service "$unit"; then
    echo "Stop gomo-kafka before applying changed server settings." >&2
    exit 1
  fi
else
  install -m 644 server.properties "$conf"
  install -m 644 gomo-kafka.service "$unit"
  if [[ ! -f $data/meta.properties ]]; then
    if [[ -n $(find "$data" -mindepth 1 -print -quit) ]]; then
      echo "Refusing to format non-empty $data without meta.properties" >&2
      exit 1
    fi
    storage=(runuser -u gomo -- env JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
             LOG_DIR=/var/log/gomo/kafka "$bin/kafka-storage.sh")
    id=$("${storage[@]}" random-uuid)
    "${storage[@]}" format --standalone -t "$id" -c "$conf"
  fi
  systemctl daemon-reload
fi
systemctl enable --now gomo-kafka
runuser -u gomo -- bash ./run.sh provision
