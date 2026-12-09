#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
work=$(mktemp -d /var/lib/gomo/tez.XXXXXX)
cd "$work"
tag=$(basename "$work" | tr . _)
target="/gomo/m00/$tag"
hdfs dfs -mkdir -p "$target/in"
printf '1001\t10\n1001\t20\n' | hdfs dfs -put - "$target/in/rows"
for ((i=0;i<60;i++)); do
  if (echo >/dev/tcp/127.0.0.1/10000) 2>/dev/null; then break; fi
  sleep 2
done
beeline -u jdbc:hive2://127.0.0.1:10000/default -n gomo --silent=true --showHeader=false --outputformat=tsv2 -e "SET hive.execution.engine=tez; CREATE EXTERNAL TABLE ${tag}(id INT, qty INT) ROW FORMAT DELIMITED FIELDS TERMINATED BY '\\t' LOCATION '$target/in'; SELECT id,SUM(qty) FROM ${tag} GROUP BY id; DROP TABLE ${tag};" > "$work/hive.tsv"
grep -Fx $'1001\t30' "$work/hive.tsv"
echo "PASS HiveServer2 + Metastore + Tez"
cat > check.pig <<EOF
rows = LOAD '$target/in' USING PigStorage('\t') AS (id:int, qty:int);
groups = GROUP rows BY id;
result = FOREACH groups GENERATE group,SUM(rows.qty);
STORE result INTO '$target/pig';
EOF
pig -x tez check.pig
hdfs dfs -cat "$target/pig/part-*" | grep -Fx $'1001\t30'
echo "PASS Pig + Tez"
