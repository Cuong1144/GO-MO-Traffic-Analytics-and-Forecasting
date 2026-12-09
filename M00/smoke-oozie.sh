#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
work=$(mktemp -d /var/lib/gomo/workflow.XXXXXX)
path=/gomo/m00/workflow-${work##*.}
oozie=/opt/gomo/oozie-rpm/usr/share/oozie/bin/oozie
export OOZIE_URL=http://127.0.0.1:11000/oozie
cat >"$work/workflow.xml" <<EOF
<workflow-app xmlns="uri:oozie:workflow:0.5" name="gomo-m00">
  <start to="write"/>
  <action name="write"><fs><mkdir path="hdfs://127.0.0.1:19000$path/result"/></fs>
    <ok to="done"/><error to="failed"/></action>
  <kill name="failed"><message>HDFS mkdir failed</message></kill>
  <end name="done"/>
</workflow-app>
EOF
hdfs dfs -mkdir -p "$path/app"
hdfs dfs -put "$work/workflow.xml" "$path/app/"
printf 'oozie.wf.application.path=hdfs://127.0.0.1:19000%s/app\nuser.name=gomo\n' "$path" > "$work/job.properties"
for ((i=0;i<30;i++)); do
  if curl -fsS "$OOZIE_URL/versions" >/dev/null 2>&1; then break; fi
  sleep 2
done
output=$("$oozie" job -config "$work/job.properties" -run)
job=$(sed -n 's/^job: //p' <<<"$output")
[[ -n $job ]]
echo "Oozie workflow $job"
for ((i=0;i<30;i++)); do
  "$oozie" job -info "$job" > "$work/result"
  status=$(awk '/^Status *:/ {print $NF; exit}' "$work/result")
  case "$status" in
    SUCCEEDED) hdfs dfs -test -d "$path/result"; echo "PASS Oozie -> HDFS $job"; exit 0 ;;
    KILLED|FAILED) cat "$work/result"; exit 1 ;;
  esac
  sleep 2
done
exit 1
