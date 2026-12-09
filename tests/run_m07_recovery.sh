#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
source "$root/M00/env.sh"
export PYTHONPATH="$root"

version=$1
window=$2
snapshot=$3
fault=$4
case "$fault" in
  after-pig) expected_commit='INJECTED after Pig commit, before archive' ;;
  after-archive) expected_commit='INJECTED after archive commit, before receipt' ;;
  *) echo "Expected after-pig or after-archive" >&2; exit 2 ;;
esac

args=(workflow --version "$version" --window "$window" --snapshot "$snapshot" --force --failure "$fault")
submission=$(bash "$root/M07/run.sh" "${args[@]}")
job=$(sed -n 's/^job: //p' <<< "$submission")
[[ "$job" =~ ^[A-Za-z0-9_-]+-W$ ]]
echo "WORKFLOW $job ($fault)"
python3 -B "$root/M07/check.py" "$job" --expect recovered --timeout 900

info=$(bash "$root/M07/run.sh" info "$job")
launcher() {
  printf '%s' "$info" | python3 -c 'import json, sys; print(next(a["externalId"] for a in json.load(sys.stdin)["actions"] if a["name"] == sys.argv[1]))' "$1"
}
first=$(launcher verify-and-archive)
second=$(launcher recover-publication)
for _ in {1..12}; do
  first_log=$(yarn logs -applicationId "$first" 2>/dev/null || true)
  second_log=$(yarn logs -applicationId "$second" 2>/dev/null || true)
  if grep -Fq "$expected_commit" <<< "$first_log" && grep -Fq 'RECOVER reuse Pig' <<< "$second_log"; then
    grep -Fm1 "$expected_commit" <<< "$first_log"
    grep -Fm1 'RECOVER reuse Pig' <<< "$second_log"
    if [[ "$fault" == after-archive ]]; then
      grep -Fm1 'RECOVER reuse verified archive' <<< "$second_log"
    else
      grep -Fm1 'PASS M08' <<< "$second_log"
    fi
    echo "PASS launcher evidence for $fault"
    exit 0
  fi
  sleep 5
done
echo "Expected recovery evidence not available in YARN logs" >&2
exit 1
