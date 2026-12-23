"""Prepare P8 using the existing clone and saved logs. No live clients or service control."""
from datetime import datetime,timezone
from hashlib import sha256
import json
import time

from lambda2.p6.review import BASE, LIVE, lines, original, progress
from lambda2.p7.status import state
from lambda2.p7.recheck import replay
from .inventory import inventory
from .limits import require
from .performance import trial,compare

TRIALS = {"p6e":"p7d","p6f":"p7e"}


def positions(sample,now):
    require(-30<=now-sample["at"]<90 and not sample.get("error") and sample["pending"]==0,"stale or pending")
    rows = []
    for port,n in (("8767",7),("18767",8)):
        m = sample["monitors"][port]
        expected = {(f"G{i:02}",p) for i in range(1,n+1) for p in range(3)}
        require(not m["alerts"] and not m["stale"] and len(m["positions"])==len(expected),"unsafe monitor")
        for group,p,cursor,end,lag in m["positions"]:
            require((group,p) in expected and type(cursor) is int and 0<=cursor==end and lag==0,"unsafe offset")
            expected.remove((group,p))
            rows.append(dict(group=port+"/"+group,partition=p,next=cursor,end=end))
    return rows


def gates(t06,p7,audit,final):
    # These gates describe the two clone trials only. Never infer a full-stream cutover.
    blockers = []
    partner = TRIALS.get(t06["run"])
    if not (partner and t06["state"]=="FINAL" and t06["minutes"]==1440 and
            t06["w2"]==96 and t06["forecasts"]==85 and not t06["drift_indices"] and
            audit.get("finished") and audit.get("t06_status")=="PASS" and audit.get("minutes")==1440):
        blockers.append("T06")
    if audit.get("status")!="PASS":
        blockers.append("P6_overall")
    if not (partner and p7["trial"]==partner and p7["mode"]=="wall" and p7["state"]=="REHEARSAL_COMPLETE"
            and p7["w1_check"].get("samples")==60 and p7["forecasts"]==4
            and p7["batch"].get("hours")==24 and p7["handoffs"].get("partitions")==45
            and p7["timer_receipts"]==4 and final.get("run")==partner and final.get("clock")=="wall"
            and final.get("status")=="PASS" and final.get("elapsed_day_observed") is True
            and final.get("failed_probe_sessions")==[]):
        blockers.append("P7_wall")
    return dict(status="HOLD",pending_trials=blockers,
                pending_evidence=["whole_stream_cut","post_cut_week","fallback_and_retention",
                                  "remaining_readers_and_schedules","controlled_recovery","before_after"],
                authority="V1",promote=False,retire=False,delete=False)


def collect():
    require(BASE.name=="lambda2_a18" and BASE.resolve()==BASE and LIVE.name in TRIALS,"unexpected clone")
    wall = TRIALS[LIVE.name]
    manifest = {}
    def read(name):
        path = BASE/name
        require(path.resolve()==path and path.is_relative_to(BASE),"unexpected input")
        raw = path.read_bytes()
        manifest[name] = sha256(raw).hexdigest()
        return json.loads(raw)
    cold = read("cold.json")
    pre = read(wall+"/00-preflight.json")
    require(pre["run"]==wall and pre["clock"]=="wall" and pre["trial"]==LIVE.name and
            pre["production"] is False and pre["v1"]==read(LIVE.name+"/start.json")["services"],"trial scope")
    catalog = inventory(BASE,cold["files"])
    trials = [trial(s,read) for s in ("p6perf2","p6perf3")]
    delta = compare(*trials)
    checks = {k:read(k+".json")["status"] for k in ("p2/02-catalog","p5/01-g08","p5/04-reports",
             "p5/06-audit","p5/06-scan","p6d/non-t06","p7x/09-rehearsal")}
    require(set(checks.values())=={"PASS"},"prior checks")
    returned = replay(BASE/"p7x")
    prior = read("p7x/00-preflight.json")
    after = read("p7x/isolation.json")
    require(prior["v1"]==after["v1"]==read("p6e/start.json")["services"]
            and prior["units"]==after["units"],"service mismatch")
    if LIVE.name=="p6f":
        restart = read("p6f/restart-check.json")
        a,b = (read(folder+"/before.json") for folder in ("p6e","p6f"))
        require(restart["status"]=="PASS" and restart["prior"]=="p6e" and restart["positions"]==45
                and pre["v1"]==read("p6f/recovered.json")["services"] and pre["v1"].keys()==prior["v1"].keys()
                and all(a[k]==b[k] for k in ("forecast","network","offsets","minute")),"recovery mismatch")
    for name in ("ledger","return","comparison","08-jobs"):
        read("p7x/"+name+".json")
    snapshot = original()
    require(not snapshot["changed"] and snapshot["vhdx_size_unchanged"] and
            snapshot["vhdx_timestamp_unchanged"],"original changed")
    t06 = progress()
    p7 = state(wall)
    audit = read(LIVE.name+"/07-audit.json") if (LIVE/"07-audit.json").is_file() else {}
    final = read(wall+"/09-rehearsal.json") if (BASE/wall/"09-rehearsal.json").is_file() else {}
    sample = lines(LIVE/"resources.jsonl")[-1]
    # After the end of T06 the final sample is historical only.
    now = time.time()
    offsets = positions(sample,now) if -30<=now-sample["at"]<90 else []
    watch = lines(LIVE/"watch.jsonl")
    gaps = [dict(start=a["t"],end=b["t"],seconds=b["t"]-a["t"])
            for a,b in zip(watch,watch[1:]) if b["t"]-a["t"]>60]
    interruptions = BASE/wall/"interruptions.jsonl"
    incidents = dict(t06_gaps=gaps,probe_errors=[r for r in watch if "error" in r],
                     p7_stops=lines(interruptions) if interruptions.exists() else [])
    return dict(checked=datetime.now().astimezone().isoformat(),clone="GO-MO-P0",source_commit=cold["commit"],
                original=snapshot,inventory=catalog,baselines=trials,delta=delta,prior=checks,
                rollback=returned,t06=t06,p7=p7,incidents=incidents,decision=gates(t06,p7,audit,final),files=manifest,
                monitor=dict(at=sample["at"],positions=offsets,fresh=bool(offsets),retention="UNMEASURED"))


def recovery_template(sample):
    missing = dict.fromkeys(("begin","arrival_rps","service_rps","oldest_age_s","ttl_s",
                             "retained_bytes","limit_bytes","write_Bps"))
    rows = sample["positions"] if sample["fresh"] else [
        dict(group=f"{port}/G{i:02}",partition=p,next=None,end=None)
        for port,n in ((8767,7),(18767,8)) for i in range(1,n+1) for p in range(3)]
    return dict(mode="offline",measured_at=None,pause_s=None,restart_s=None,reserve_s=None,
                checkpoint=sample["at"] if sample["fresh"] else None,rows=[dict(row,**missing) for row in rows])


def output(data):
    root = BASE/"p8prep"
    require(root.resolve()==root,"output redirected")
    root.mkdir(exist_ok=True)
    folder = root/datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    folder.mkdir()
    for key,value in data.items():
        with (folder/(key+".json")).open("x",encoding="utf-8") as f:
            json.dump(value,f,ensure_ascii=False,allow_nan=False,indent=2)
    return folder


if __name__=="__main__":
    data = collect()
    out = output(dict(summary={k:v for k,v in data.items() if k not in {"inventory","baselines","delta","monitor"}},
                      recovery_template=recovery_template(data["monitor"]),
                      **{k:data[k] for k in ("inventory","baselines","delta","monitor")}))
    print(out)
    print(data["decision"])
