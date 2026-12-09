#!/usr/bin/env bash
# Run from PowerShell with wsl -d GO-MO -u root -- bash M00/verify.sh
set -euo pipefail
cd "$(dirname "$0")"
source ./env.sh
logdir=$(mktemp -d /var/log/gomo/verify.XXXXXX)
echo "Logs: $logdir"
units=(mysql gomo-{namenode,datanode,resourcemanager,nodemanager,historyserver,metastore,hiveserver2,oozie})
deadline=$((SECONDS + 120))
while :; do
  unavailable=()
  for unit in "${units[@]}"; do
    systemctl is-active --quiet "$unit" || unavailable+=("$unit")
  done
  if (("${#unavailable[@]}" == 0)); then break; fi
  if ((SECONDS >= deadline)); then
    printf 'Service unavailable: %s\n' "${unavailable[@]}" >&2
    exit 1
  fi
  sleep 2
done
java -version
mysql -Nse 'SELECT VERSION(), @@port; SELECT SCHEMA_VERSION FROM gomo_metastore.VERSION'
runuser -u gomo --preserve-environment -- bash /etc/gomo/wait-ready.sh metastore
for part in core flume sqoop tez oozie recovery; do
  echo "Checking $part"
  cmd=(runuser -u gomo -- bash "smoke-$part.sh")
  if [[ $part == sqoop ]]; then cmd=(bash smoke-sqoop.sh); fi
  if ! setsid --wait timeout 420 "${cmd[@]}" </dev/null > "$logdir/$part.log" 2>&1; then
    tail -35 "$logdir/$part.log" >&2
    exit 1
  fi
  grep '^PASS ' "$logdir/$part.log"
  if [[ $part == recovery ]]; then grep '^M00_' "$logdir/$part.log"; fi
done
echo "All M00 checks passed."
