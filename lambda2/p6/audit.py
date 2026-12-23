"""Verify the frozen gates and continuous evidence. Never cut over on partial data."""
from contextlib import closing,ExitStack
import json
import time
from collections import defaultdict
import numpy as np
from M11 import realtime
from .common import base,STATE,OUT,RUN,owner,previous,require,save,passed
from .proxy import PORT,Route,handler,serve,fetch
from .switch import TRIAL,QUERY,cut
from .verify import status


def read(name):
    return json.loads((OUT/(name+".json")).read_bytes())


def lines(name):
    with (OUT/(name+".jsonl")).open() as f:
        return [json.loads(line) for line in f if line.endswith("\n")]


def restart():
    proof = previous("02-routing")
    logs = lines("fast")
    with ExitStack() as stack:
        cuts = {}
        for path,name,port in zip(proof["databases"],("v1","v2"),(28768,28769),strict=True):
            path = STATE/path
            require(path.resolve().parent==STATE and path.is_file(),"Untrusted db")
            with closing(base.ro(path)) as db:
                cuts[name] = cut(db,logs)
            stack.enter_context(serve(port,realtime.handler(path)))
        require(cuts["v1"]==cuts["v2"],"Different catch-up state")
        route = Route.recover(cuts)
        require(route.current==("v1",2),"Lost routing state")
        stack.enter_context(serve(PORT,handler(route)))
        for path,fid in zip((QUERY,TRIAL),proof["ids"],strict=True):
            data = status(PORT,path+"&forecast_id="+fid)
            obs = data["observed"]
            require(data["forecast"]["release"]["id"]==fid,"Lost forecast ID")
            if path==TRIAL:
                require(obs["revision"]==180 and obs["latest"]["checksum"]==logs[-1]["sha"],"Trial drift")
            else:
                require(obs["latest"]["checksum"]==read("before")["minute"],"V1 drift")
        require(fetch(PORT,TRIAL)[3]=="2","Wrong generation")
        try:
            Route.recover(dict(v1={},v2={}))
        except ValueError:
            pass
        else:
            raise ValueError("Accepted missing checkpoint")
        passed("06-restart",generation=2,restored=proof["ids"],minutes=180,denied_missing=True)


def fixed():
    if RUN in ("p6b","p6c","p6e","p6f"):
        parent = OUT.parent/"p6"
        first = json.loads((parent/"07-audit.json").read_bytes())
        require(first["finished"] and first["status"]=="HOLD" and first["errors"]>=2
                and first["max_gap"]>60,"Missing interrupted trial")
        require(json.loads((parent/"catchup-post.json").read_bytes())["lag"]==0,"Backlog")
        return json.loads((parent/"05-profile.json").read_bytes())["above_v1_p99"]
    def prior(phase,stage):
        value = json.loads((OUT.parent/phase/(stage+".json")).read_bytes())
        require(value.get("status")=="PASS",stage)
        return value
    fast = previous("fast")
    require((fast["raw"],fast["keys"],fast["minutes"],fast["w2_keys"],fast["forecasts"])==
            (803459,799020,180,53268,1),"T01")
    require(previous("04-bench")["live"]["keys"]==fast["keys"],"Pointwise readback")
    checked = prior("p5","03-reconcile")
    require(checked["changed"]==0 and len(checked["hours"])==3 and
            all(x["keys"]==17756 for x in checked["hours"].values()),"Hourly")
    p3,p4 = "p3_"+RUN,"p4_"+RUN
    g02 = prior(p3,"01-transport")
    require(g02["duplicates"]==12 and g02["conflicts"]==1 and previous("03-faults")["region_missing"]==1000,
            "T02")
    policy = prior("p3","05-policy")
    require(policy["empty_quarter"] and policy["lagging"] and len(policy["madrid"])==3,"Policy")
    require(prior(p4,"01-warm")["slots"]==11 and prior(p4,"01-resume")["different"]==0 and
            prior(p4,"04-transfer")["parts"]==27,"Worker recovery")
    for branch in ("G06","G07"):
        path = OUT.parent/p4/("partial-"+branch+".json")
        require(json.loads(path.read_bytes())["partial"]==[1,26,27,0],"Missing interruption")
    sinks = prior(p4,"04-readback")
    require(sinks["sql_equal"] and sinks["hive_equal"] and sinks["rows"]==53268,"G06/G07")
    batch = prior(p4,"05-batch")
    require(len([x for x in batch["sessions"] if x["origin"].startswith("2022-01-08")])==3,"M10 history")
    require(prior("p5","06-jobs")["m10_failed"]==3 and len(prior("p5","05-recovery")["tests"])==4,"M09/M10")
    require(previous("03-faults")["backlog"]==0 and previous("01-api")["forecasts"]==9,"API")
    require(previous("02-routing")["errors"]==0 and previous("06-restart")["minutes"]==180,"Restore")
    for file,n in (("regression",57),("regression-windows",8)):
        log = (OUT/(file+".log")).read_text()
        require(f"Ran {n} tests" in log and "OK" in log.splitlines(),"Regression")
    return previous("05-profile")["above_v1_p99"]


def assess(done):
    slow = fixed()
    probes = lines("watch")
    resources = lines("resources")
    samples = lines("live")
    delays = [r["g06_s"] for r in samples if "fid" in r]
    def p95(vals):
        return float(np.percentile(vals,95)) if vals else None
    errors = [r for r in probes+resources if "error" in r]
    alerts = sum(any(m["alerts"] for m in r["monitors"].values()) for r in resources if "monitors" in r)
    complete = len(samples)==1440 and (OUT/"live.json").is_file()
    missed = max(0,len(samples)//15-11)-len(delays)
    require(all(r["i"]==i and r["t"]==samples[0]["t"]+i and r["unique"]==4439
                for i,r in enumerate(samples)),"Missing minute")
    lat = dict(w1=p95([r["w1_s"] for r in samples]),raw=p95([r["from_raw_s"] for r in samples]),
               w1_boundary=p95([r["from_boundary_s"] for r in samples]),
               forecast=p95(delays),forecast_boundary=p95([r["quarter_end_s"] for r in samples if "fid" in r]))
    blockers = []
    lag = defaultdict(list)
    for row in resources:
        for port,m in row.get("monitors",{}).items():
            for branch,partition,committed,end,backlog in m["positions"]:
                lag[f"{port}/{branch}/{partition}"].append(backlog or 0)
    max_lag = {k:max(v) for k,v in lag.items()}
    last_lag = {k:v[-1] for k,v in lag.items()}
    times = [r["t"] for r in probes]
    gap = max((b-a for a,b in zip(times,times[1:])),default=0)
    pilot = None
    if RUN in ("p6c","p6e","p6f"):
        readings = [r["pilot"] for r in resources if "pilot" in r]
        pilot = dict(samples=len(readings),p95_ms=p95([r["ms"] for r in readings]),
                     control_p95_ms=p95([r["control_ms"] for r in readings]))
        resource_gap = max((b["at"]-a["at"] for a,b in zip(resources,resources[1:])),default=0)
        if not readings or len(readings)!=len(resources) or resource_gap>90:
            blockers.append("pilot_monitor_gap")
        if any(m["stale"] or any(pos[-1] is None for pos in m["positions"])
               for r in resources for m in r.get("monitors",{}).values()):
            blockers.append("missing_m17_data")
        if done and (times[-1]-times[0]<86400 or resources[-1]["at"]-resources[0]["at"]<86310):
            blockers.append("insufficient_monitor_coverage")
    if gap>60 or len(lag)!=45 or any(last_lag.values()):
        blockers.append("monitor_gap_or_backlog")
    if slow:
        blockers.append("V2_HTTP_above_V1_p99")
    if not complete:
        blockers.append("incomplete_24h")
    if errors or alerts or missed:
        blockers.append("monitor_or_missing_forecast")
    if complete:
        result = previous("live")
        require(result["seconds"]>=86400 and len(delays)==85 and result["w2"]==96 and
                len({r["fid"] for r in samples if "fid" in r})==85,"Incomplete horizon")
        require(result["keys"]==1440*4439 and result["raw"]==803459*8 and
                all(("w2" in r)==(r["i"]%15==14) and ("fid" in r)==(r["i"]>=179 and r["i"]%15==14)
                    for r in samples),"Bad forecast cadence")
        require(len({r["day"] for r in samples})==2 and
                all(a["positions"][p]<b["positions"][p] for a,b in zip(samples,samples[1:]) for p in "012"),
                "Day boundary or input partition drift")
        if lat["w1"]>=5 or lat["forecast"]>=15:
            blockers.append("latency")
    if done:
        if not (OUT/"final.json").exists() or not read("final")["ready"] or not read("start")["ready"] or (
            read("final")["services"]!=read("start")["services"] or read("before")!=read("after")):
            blockers.append("baseline_changed")
    report = dict(status="HOLD" if blockers else "PASS",checked=time.time(),source="V1",blockers=blockers,
                  samples=len(probes),errors=len(errors),alerts=alerts,resources=len(resources),
                  max_gap=gap,peak_lag=max_lag,last_lag=last_lag,
                  w2=sum("w2" in r for r in samples),peak_worker_kib=max(r["peak_kib"] for r in samples),
                  max_delay_s=max(r["arrival_s"] for r in samples),late_over_minute=sum(r["arrival_s"]>=60 for r in samples),
                  minutes=len(samples),forecasts=len(delays),missed=missed,p95_s=lat,
                  observed_wall_s=samples[-1]["at"]-samples[0]["at"],finished=done)
    if pilot is not None:
        report["pilot"] = pilot
        report["t06_blockers"] = [b for b in blockers if b!="V2_HTTP_above_V1_p99"]
        report["t06_status"] = "PASS" if done and not report["t06_blockers"] else "HOLD"
    save("07-audit" if done else "interim",report)
    print(json.dumps(report))


def finalize():
    try:
        assess(True)
    except Exception as exc:
        save("07-audit",dict(status="HOLD",source="V1",error=str(exc)))
        raise


if __name__=="__main__":
    with owner("gateway"):
        if RUN not in ("p6b","p6c","p6e","p6f"):
            restart()
        assess(False)
