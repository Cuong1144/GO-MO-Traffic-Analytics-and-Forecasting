#!/usr/bin/env bash
set -euo pipefail
dir=$(cd "$(dirname "$0")" && pwd)
source "$dir/env.sh"
mysql gomo_sensors <<'SQL'
CREATE TABLE IF NOT EXISTS m00_probe (id INT PRIMARY KEY, label VARCHAR(32));
INSERT IGNORE INTO m00_probe VALUES (1,'traffic'),(2,'sensors');
SQL
run=/gomo/m00/sqoop-$(date +%s)-$$
work=$(mktemp -d /var/lib/gomo/sqoop.XXXXXX)
chown gomo:gomo "$work"
cd "$work"
runuser -u gomo --preserve-environment -- sqoop import --connect 'jdbc:mysql://127.0.0.1:13306/gomo_sensors?sslMode=DISABLED&allowPublicKeyRetrieval=true' --username gomo_sqoop --password-file file:///var/lib/gomo/mysql-sqoop.password --driver com.mysql.cj.jdbc.Driver --table m00_probe --target-dir "$run" --num-mappers 1 --outdir "$work" --bindir "$work"
[[ $(runuser -u gomo --preserve-environment -- hdfs dfs -cat "$run/part-m-*") == $'1,traffic\n2,sensors' ]]
echo "PASS Sqoop MySQL -> HDFS $run"
