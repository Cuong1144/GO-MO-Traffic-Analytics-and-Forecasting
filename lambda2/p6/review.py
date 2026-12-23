"""Read-only Windows checkpoint for p6b. Does not start WSL or replace the final audit."""
from datetime import datetime
from hashlib import sha256
import json
from pathlib import Path
import time

ROOT = Path(__file__).resolve().parents[2]
BASE = ROOT/"tests/runtime/lambda2_a18"
LIVE = next((BASE/run for run in ("p6f","p6e","p6c") if (BASE/run/"progress.json").is_file()), BASE/"p6b")


def read(path):
    return json.loads(path.read_bytes())


def lines(path):
    with path.open("rb") as f:
        return [json.loads(row) for row in f if row.endswith(b"\n")]


def percentile(values,q=.95):
    v = sorted(values)
    if v:
        i = (len(v)-1)*q
        return v[int(i)]+(v[min(len(v)-1,int(i)+1)]-v[int(i)])*(i-int(i))


def original():
    baseline = read(BASE/"cold.json")
    disk = (ROOT/"M00/runtime/wsl/ext4.vhdx").stat()
    changed = [name for name,digest in baseline["files"].items()
               if not (ROOT/name).is_file() or sha256((ROOT/name).read_bytes()).hexdigest()!=digest]
    return dict(files=len(baseline["files"]),changed=changed,
                vhdx_size_unchanged=disk.st_size==baseline["size"],
                vhdx_timestamp_unchanged=disk.st_mtime_ns==baseline["source_mtime_ns"])


def progress():
    live = lines(LIVE/"live.jsonl")
    fast = lines(BASE/"p6/fast.jsonl")
    resources = lines(LIVE/"resources.jsonl")
    probes = lines(LIVE/"watch.jsonl")
    errors = sum("error" in r for r in resources+probes)
    alerts = 0
    lag = {}
    drifts = []
    for i,row in enumerate(live):
        if (row["i"]!=i or row["t"]!=live[0]["t"]+i or row["unique"]!=4439
                or ("w2" in row)!=(i%15==14) or ("fid" in row)!=(i>=179 and i%15==14)
                or (i<180 and any(row.get(k)!=fast[i].get(k) for k in
                                  ("raw","t","sha","positions","unique","w2")))):
            drifts.append(i)
    for r in resources:
        for port,m in r.get("monitors",{}).items():
            alerts += bool(m["alerts"] or m["stale"])
            for branch,p,committed,end,backlog in m["positions"]:
                lag.setdefault((port,branch,p),[]).append(backlog)
    gap = max((b["t"]-a["t"] for a,b in zip(probes,probes[1:])),default=None)
    latest = read(LIVE/"progress.json")
    last = {"/".join(map(str,k)):v[-1] for k,v in lag.items()}
    audit = LIVE/"07-audit.json"
    delays = [r["g06_s"] for r in live if "fid" in r]
    stale = time.time()-probes[-1]["t"]>60 or time.time()-live[-1]["at"]>150
    state = "FINAL" if audit.exists() else ("CHECK" if stale or (LIVE/"interrupted.json").exists()
                                            else "IN_PROGRESS")
    trial = [r["pilot"] for r in resources if "pilot" in r]
    return dict(run=LIVE.name,state=state,final_audit=read(audit)["status"] if audit.exists() else None,
                candidate_samples=len(trial),candidate_p95_ms=percentile(r["ms"] for r in trial),
                minutes=len(live),target=1440,first_cycle_compared=min(len(live),180),drift_indices=drifts,
                w2=sum("w2" in r for r in live),forecasts=len(delays),w1_p95_s=percentile(r["w1_s"] for r in live),
                boundary_p95_s=percentile(r["from_boundary_s"] for r in live),g06_p95_s=percentile(delays),
                late_minutes=sum(r["arrival_s"]>=60 for r in live),pending=latest["pending"],
                probes=len(probes),resources=len(resources),errors=errors,alerts=alerts,max_gap_s=gap,
                last_probe=datetime.fromtimestamp(probes[-1]["t"]).astimezone().isoformat(),
                partitions=len(last),nonzero_or_unknown_lag={k:v for k,v in last.items() if v!=0},
                peak_lag=max((x for v in lag.values() for x in v if x is not None),default=None))


def pilot(trial):
    path = BASE/trial
    result = read(path/"t07.json")
    parity = read(path/"parity.json")
    services = read(path/"services.json")
    raw = read(path/"http-ms.json")
    before = read(BASE/"p6b/start.json")["services"]
    source = {name:sha256((ROOT/"lambda2"/folder/name).read_bytes()).hexdigest()
              for folder,name in [("p2","serve.py"),("p6","candidate.py"),("p6","pilot.py"),("p6","tune.py")]}
    ready = read(path/"readiness.json")
    modes = ready["modes"]
    points = read(BASE/"p6/points.json")
    checks = dict(source=source==result["source"],
                  readiness=ready["status"]=="PASS" and ready["services_unchanged"]
                  and all(modes[m]["ready_s"]>=modes[m]["http_s"]>0 for m in ("view","live","batch"))
                  and modes["live"]["worker"]["w1"]["version"]==modes["batch"]["worker"]["w1"]["version"]
                  and modes["batch"]["worker"]["batch"]["changed"]==0,
                  keys=points["status"]=="PASS" and points["keys"]==799020
                  and points["forecasts"]==53268 and points["retry"],
                  services=services["before"]==services["after"]==before,
                  parity=parity["status"]=="PASS" and parity["responses"]==64,
                  refreshed=result["refreshed_age"] and result["refreshed_monitor"],
                  complete=result["status"]=="PASS" and result["after"]["pilot"]["daily"]["n"]==4439)
    for mode,level,n in (("repeat",1,60),("repeat",2,120),("new_sensor",1,32),("rotate",2,64)):
        v1,v2,trial_ms = [raw[f"{mode}/{port}/{level}"] for port in (8767,18767,28770)]
        checks[mode+str(level)] = (len(v1)==len(v2)==len(trial_ms)==n
                                   and percentile(trial_ms)<=percentile(v1,.99))
    return dict(status="PASS" if all(checks.values()) else "HOLD",checks=checks)


if __name__=="__main__":
    print(json.dumps(dict(checked=datetime.now().astimezone().isoformat(),original=original(),t06=progress(),
                          pilot={k:pilot(k) for k in ("p6perf2","p6perf3")},authority="V1",
                          active_v2_port=18767,candidate_port=28770),indent=2))
