"""Independent readback of p6f + p7e. Never restart a run or issue publication rights."""
from datetime import datetime
import json
import sys
import time
from lambda2.p6.review import BASE,read,progress,original
from . import timing
from .ledger import STEPS
from .recheck import verify_receipts

T06,P7 = BASE/"p6f",BASE/"p7e"


def require(ok,message):
    if not ok:
        raise ValueError(message)


def span(rows,key,limit,minimum):
    times = [row[key] for row in rows]
    require(len(times)>=2 and times[-1]-times[0]>=minimum,"short monitoring interval")
    gaps = [b-a for a,b in zip(times,times[1:])]
    require(all(0<gap<=limit for gap in gaps) and not any("error" in r for r in rows),"monitor interrupted")
    return dict(count=len(times),seconds=times[-1]-times[0],max_gap_s=max(gaps))


def t06():
    report = read(T06/"07-audit.json")
    now = progress()
    require(now["run"]=="p6f" and report.get("finished") and report["t06_status"]=="PASS" and
            not report["t06_blockers"] and now["minutes"]==1440 and now["w2"]==96 and
            now["forecasts"]==85 and not now["drift_indices"] and not now["errors"] and
            not now["alerts"] and not now["nonzero_or_unknown_lag"] and now["partitions"]==45,
            "T06 audit incomplete or failed")
    elapsed = read(T06/"live.json")["seconds"]
    require(elapsed>=86400 and now["w1_p95_s"]<5 and now["g06_p95_s"]<15,"T06 timing")
    return dict(seconds=elapsed,p6_status=report["status"],p6_blockers=report["blockers"],
                http=span(timing.records(T06/"watch.jsonl"),"t",60,86400),
                monitor=span(timing.records(T06/"resources.jsonl"),"at",90,86310))


def p7():
    def doc(label):
        result = read(P7/(label+".json"))
        require(result["run"]=="p7e" and result["clock"]=="wall" and result["status"]=="PASS",label)
        return result
    require(doc("00-preflight")["trial"]=="p6f" and not (P7/"interruptions.jsonl").exists(),"P7 scope")
    final = doc("09-rehearsal")
    require(final["elapsed_day_observed"] and not final["failed_probe_sessions"] and
            final["rollback"]==list(reversed(STEPS)) and final["preserved_ids"]==final["preserved_archives"]==5
            and final["comparison_delta"]==[0,0,0] and not final["promote"],"rollback or history")
    cuts = timing.records(P7/"switches.jsonl")
    require([s["feature"] for s in cuts]==list(STEPS),"switch history")
    w1 = timing.w1(P7,timing.records(BASE/"p6/fast.jsonl"))
    fc = doc("03-forecast")
    require(fc["observed_s"]>=3600 and fc["history"] and doc("04-archive")["retry"],"forecast timing")
    forecasts = timing.forecasts(timing.records(P7/"forecasts.jsonl"),cuts[1]["at"],cuts[1]["cut"],fc["ids"])
    batch = doc("05-batch")
    start = read(P7/"batch-progress.json")["start"]
    require(batch["observed_s"]>=86400 and batch["at"]-start>=86400 and batch["midnight"]
            and batch["late_recovered"],"Batch timing")
    day = timing.day(timing.records(P7/"batch.jsonl"),start,cuts[3]["cut"])
    require(len(timing.records(P7/"history-hours.jsonl"))==24,"independent daily control")
    jobs = doc("08-jobs")
    t = doc("07-raw")["end"]
    verify_receipts(jobs,t,[doc(f"tick-7-{t}-{i}") for i in range(4)])
    handoffs = timing.handoffs(timing.records(P7/"handoff-checks.jsonl"),True)
    require(handoffs["generations"]==list(range(1,8)),"missing cut verification")
    return dict(w1=w1,forecasts=forecasts,day=day,batch_seconds=batch["observed_s"],handoffs=handoffs)


def summary():
    result = dict(checked=datetime.now().astimezone().isoformat(),promote=False,authority="V1")
    for label,fn in (("p6f",t06),("p7e",p7),("original",original)):
        try:
            result[label]=fn()
        except (OSError,KeyError,IndexError,ValueError,TypeError) as exc:
            result[label]=dict(error=str(exc))
    snapshot = result["original"]
    clean = not snapshot.get("changed",True) and snapshot.get("vhdx_size_unchanged") and snapshot.get("vhdx_timestamp_unchanged")
    result["timed_trials"] = "PASS" if clean and all("error" not in result[k] for k in ("p6f","p7e")) else "HOLD"
    return result


def follow():
    require(read(P7/"00-preflight.json")["trial"]=="p6f","scope")
    deadline = time.time()+29*3600
    while time.time()<deadline:
        if (T06/"07-audit.json").is_file() and any((P7/k).exists() for k in
                ("09-rehearsal.json","interruptions.jsonl")):
            break
        time.sleep(30)
    data = summary()
    with (T06/"combined.json").open("x",encoding="utf-8") as f:
        json.dump(data,f,indent=2)
    print(json.dumps(data))


if __name__=="__main__":
    if sys.argv[1:]==["--follow"]:
        follow()
    else:
        print(json.dumps(summary(),indent=2))
