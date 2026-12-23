"""Acceptance for seven non-duration P6 checks. No writes to the live trial."""
from datetime import datetime
from pathlib import Path
import json
import math
import sys

from .review import BASE,original,read,lines,percentile

OUT = BASE/"p6d"


def require(ok,name):
    if not ok:
        raise ValueError(name)


def proof(run,name):
    data = read(BASE/run/(name+".json"))
    require(data.get("status")=="PASS",run+"/"+name)
    return data


def workers():
    result = {}
    for name in ("G02","G05","G06","G07","Hive"):
        data = read(OUT/(name+".json"))
        ready,catch = data["ready_s"],data["catchup_s"]
        require(data["worker"]==name and 0<ready<60 and catch>0 and
                math.isclose(ready+catch,data["total_s"]),name+" recovery")
        result[name] = data
    g02 = proof("p3_p6d","01-transport")
    crash = read(BASE/"p3_p6d/crash.json")
    require(g02["committed"]==crash["local"]==result["G02"]["offsets"] and
            not any(crash["broker"].values()) and g02["clean"]==1084 and g02["conflicts"]==1,"G02")
    warm = proof("p4_p6d","01-warm")
    resume = proof("p4_p6d","01-resume")
    require(warm["slots"]==11 and warm["parts"]==0 and resume["different"]==0 and
            resume["rows"]==53268 and resume["queued"]==1,"G05")
    transfer = proof("p4_p6d","04-transfer")
    for branch in ("G06","G07"):
        partial = read(BASE/("p4_p6d/partial-"+branch+".json"))
        require(partial["partial"]==[1,26,27,0] and not any(partial["committed"].values())
                and result[branch]["offsets"]==transfer["offsets"] and sum(transfer["offsets"].values())==28,
                branch+" commit")
    sinks = proof("p4_p6d","04-sinks")
    check = proof("p4_p6d","04-readback")
    require(sinks["forecast_id"]==resume["forecast_id"] and check["rows"]==53268 and
            check["ids"]==4439 and check["sql_equal"] and check["hive_equal"],"Readback")
    require(not read(BASE/"p4_p6d/waiting.json")["ready"] and
            not read(BASE/"p4_p6d/before-commit.json")["visible"] and
            not read(BASE/"p4_p6d/after-commit.json")["hive_ready"],"Premature marker")
    return result


def verify_series(series):
    require(series and {g for g,n,ms in series}=={0,1,2} and
            {n for g,n,ms in series}==set(range(176,181)) and
            all(0<ms<10000 and (g==1 or n==(176 if g==0 else 180)) for g,n,ms in series) and
            all(g<=h and n<=m<=n+1 for (g,n,_),(h,m,_) in zip(series,series[1:])),"Sequence")
    return [ms for i,(g,n,ms) in enumerate(series) if i and n>series[i-1][1]]


def latency(samples):
    results = {}
    for level,n in (("1",60),("2",120)):
        old,new = (samples[level][port] for port in ("28872","28873"))
        require(len(old)==len(new)==n and all(math.isfinite(x) and x>0 for x in old+new),"Sample size")
        threshold = percentile(old,.99)
        p95 = percentile(new)
        results[level] = dict(n=n,v1_p99=threshold,v2_p95=p95,met=p95<=threshold)
    return results


def route(run):
    path = BASE/run
    initial = proof(run,"init")
    stage = proof(run,"switch")
    restart = proof(run,"restart")
    series = read(path/"continuous.json")
    cold = verify_series(series)
    require(stage["requests"]==len(series) and stage["errors"]==0 and stage["drained"] and
            stage["sequence"]==["v1","v2","v1"] and stage["rollback_s"]>0,"Switch")
    require(restart["generation"]==2 and restart["minutes"]==180 and restart["denied_missing"] and
            restart["ids"]==stage["ids"]==initial["ids"] and len(set(stage["ids"]))==2,"Restart")
    changes = lines(path/"rehearsal-routing.jsonl")
    require([(r["name"],r["generation"]) for r in changes if "name" in r]==[("v2",1),("v1",2)]
            and [set(r["changed"]) for r in changes if "refused" in r]==[
                {"snapshot"},{"checkpoint"},{"positions"},{"positions","version","totals","minutes","forecasts"},
                {"forecasts"}],"Barriers")
    require(all(r["status"] in (200,400,404) for r in lines(path/"rehearsal-http.jsonl")),"HTTP errors")
    refresh = lines(path/"refresh.jsonl")
    require({r["gen"] for r in refresh}==set(range(1,6)) and
            all(r["checks"]["points"]["n"]==53268 and r["checks"]["daily"]["n"]==4439 and
                r["checks"]["recent"]["n"]==266340 for r in refresh),"Pilot reload")
    generations = [proof(run,"gen-"+str(i)) for i in range(1,6)]
    require(sum(g["counts"]["observation"] for g in generations)==799020 and
            [g["barrier"]["minutes"] for g in generations]==list(range(176,181)) and
            set(generations[-1]["barrier"]["forecasts"])==set(stage["ids"]),"Serving rows")
    timing = latency(read(path/"latency-samples.json"))
    reported = read(path/"latency.json")
    require((reported["status"]=="PASS")==all(v["met"] for v in timing.values()),"Latency report")
    return dict(indexed=initial.get("indexed",False),requests=len(series),rollback_s=stage["rollback_s"],
                cold_ms=cold,peak_cold_ms=max(cold),gateway_p95_ms=percentile(r[2] for r in series),
                gateway_p99_ms=percentile((r[2] for r in series),.99),warm=timing,
                barrier=generations[-1]["barrier"])


def accept(*,baseline="P0"):
    fast = proof("p6","fast")
    hours = proof("p5","03-reconcile")
    require((fast["raw"],fast["keys"],fast["minutes"],fast["w2"],fast["w2_keys"],fast["forecasts"])==
            (803459,799020,180,12,53268,1) and hours["changed"]==0 and
            len(hours["hours"])==3 and all(v["keys"]==17756 for v in hours["hours"].values()),"T01")
    transport = proof("p3_p6d","01-transport")
    policy = proof("p3","05-policy")
    faults = proof("p6","03-faults")
    require(transport["duplicates"]==12 and transport["conflicts"]==1 and faults["region_missing"]==1000
            and policy["empty_quarter"] and len(policy["madrid"])==3 and
            len(proof("p4_p6d","02-clock")["skipped"])==4,"T02")
    timings = workers()
    require(faults["backlog"]==0 and faults["alerts"]==2 and faults["readback_each"]==4
            and len(proof("p5","05-recovery")["tests"])==4 and proof("p5","06-jobs")["m10_failed"]==3,"T04")
    api = proof("p6","01-api")
    require(api["streams"]==17 and api["forecasts"]==9 and proof("p6","02-routing")["errors"]==0,"T05")
    points = proof("p6","points")
    require(points["keys"]==799020 and points["forecasts"]==53268 and points["retry"] and
            len(proof("p6perf3","readiness")["modes"])==3,"Resource tests")
    before,after = route("p6d"),route("p6di")
    require(after["indexed"] and before["barrier"]==after["barrier"],"Unequal final cut")
    expiry = proof("p6d","retention")
    require(expiry["lag"]==0 and expiry["injected_gap_blocked"] and
            .8*expiry["ttl_ms"]<=min(expiry["ages_ms"])<=expiry["committed_age_ms"]<expiry["ttl_ms"]
            and proof("p6d","midnight")["rolling_preserved"] and proof("p5","06-scan")["completed"]==4,"T08")
    tests = {"regression-windows":8,"regression":57,"checks":7,"cache":11,"accept-tests":6}
    for name,count in tests.items():
        log = (OUT/(name+".log")).read_text(encoding="utf-8-sig")
        require(f"Ran {count} tests" in log and "OK" in log.splitlines(),name)
    safety = original()
    require(not safety["changed"] and safety["files"]==248,"Source changed")
    if baseline=="P0-R1":
        from .revision import verify
        safety=dict(baseline=baseline,p0=safety,**verify())
    else:
        require(baseline=="P0" and safety["vhdx_size_unchanged"]
                and safety["vhdx_timestamp_unchanged"],"Source changed")
    require(read(OUT/"isolation.json")["status"]=="PASS","Clone services")
    passed = all(x["met"] for x in after["warm"].values()) and after["peak_cold_ms"]<before["peak_cold_ms"]
    stages = {k:"PASS" for k in ("T01","T02","T03","T04","T05","T07","T08")}
    if not passed:
        stages["T07"]="HOLD"
    return dict(scope="GO-MO-P0, non-T06 only",checked=datetime.now().astimezone().isoformat(),
                status="PASS" if passed else "HOLD",stages=stages,authority="V1",promote=False,
                workers=timings,baseline=before,indexed=after,tests=tests,original=safety)


if __name__=="__main__":
    import argparse
    parser=argparse.ArgumentParser()
    parser.add_argument("--baseline",choices=["P0","P0-R1"],default="P0")
    result = accept(baseline=parser.parse_args().baseline)
    print(json.dumps(result,indent=2))
    sys.exit(0 if result["status"]=="PASS" else 1)
