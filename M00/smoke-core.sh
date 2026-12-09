#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
cd /var/lib/gomo
run=/gomo/m00/run-$(date +%s)-$$
hdfs dfs -mkdir -p "$run/in"
printf 'gomo hdfs\ngomo yarn\n' | hdfs dfs -put - "$run/in/words"
[[ $(hdfs dfs -cat "$run/in/words") == $'gomo hdfs\ngomo yarn' ]]
echo "PASS HDFS $run"
hadoop jar "$HADOOP_HOME"/share/hadoop/mapreduce/hadoop-mapreduce-examples-*.jar wordcount "$run/in" "$run/out"
hdfs dfs -cat "$run/out/part-r-*" | grep -Fx $'gomo\t2'
echo "PASS YARN MapReduce"
