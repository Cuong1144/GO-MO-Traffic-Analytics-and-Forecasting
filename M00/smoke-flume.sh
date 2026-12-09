#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
work=$(mktemp -d /var/lib/gomo/flume.XXXXXX)
target=/gomo/m00/flume-${work##*.}
mkdir "$work/spool"
cd "$work"
cat >"$work/agent.conf" <<EOF
a.sources = spool
a.sinks = hdfs
a.channels = memory
a.sources.spool.type = spooldir
a.sources.spool.spoolDir = $work/spool
a.sources.spool.channels = memory
a.channels.memory.type = memory
a.sinks.hdfs.channel = memory
a.sinks.hdfs.type = hdfs
a.sinks.hdfs.hdfs.path = $target
a.sinks.hdfs.hdfs.fileType = DataStream
a.sinks.hdfs.hdfs.writeFormat = Text
a.sinks.hdfs.hdfs.rollCount = 0
a.sinks.hdfs.hdfs.rollSize = 0
a.sinks.hdfs.hdfs.rollInterval = 5
EOF
flume-ng agent --name a --conf /opt/gomo/flume/conf --conf-file "$work/agent.conf" >"$work/agent.log" 2>&1 &
agent=$!
trap 'kill "$agent" 2>/dev/null || true' EXIT
printf '1001,42\n' >"$work/traffic.csv"
mv "$work/traffic.csv" "$work/spool/"
for ((n=0;n<25;n++)); do
  kill -0 "$agent"
  if [[ -e $work/spool/traffic.csv.COMPLETED ]] && hdfs dfs -ls "$target" 2>/dev/null | grep -Eq '/FlumeData\.[0-9]+$'; then
    [[ $(hdfs dfs -cat "$target/FlumeData.*") == '1001,42' ]]
    echo "PASS Flume SpoolDir -> HDFS $target"
    exit 0
  fi
  sleep 2
done
echo "See $work/agent.log" >&2
exit 1
