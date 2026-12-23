#!/usr/bin/env bash
set -euo pipefail
[[ $WSL_DISTRO_NAME == GO-MO-P0 && $EUID == 0 ]]
cd "$(dirname "$0")/../.."
run=${P6_RUN:-p6}
[[ $run =~ ^p6[a-z0-9_]{0,9}$ ]]
out=tests/runtime/lambda2_a18/$run
[[ -s $out/watch.jsonl && ! -e $out/finish ]]
export P3_RUN=p3_$run P4_RUN=p4_$run
exec >> "$out/workers.log" 2>&1
for task in transport warm resume clock model transfer sinks verify; do
    phase=p4
    if [[ $task == transport ]]; then phase=p3; fi
    date -Ins
    python3 - "$task" "$phase" "$out" <<'PY'
import resource, subprocess, sys, time
task, phase, out = sys.argv[1:]
start = time.monotonic()
r = subprocess.run(["bash","lambda2/"+phase+"/run.sh",task])
u = resource.getrusage(resource.RUSAGE_CHILDREN)
with open(out+"/workers.tsv","a") as fp:
    print(task,time.monotonic()-start,u.ru_utime,u.ru_stime,u.ru_maxrss,u.ru_inblock,u.ru_oublock,r.returncode,sep="\t",file=fp)
sys.exit(r.returncode)
PY
done
