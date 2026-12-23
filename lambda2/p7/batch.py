"""Couple report and M08 at an hourly boundary. Explicitly labelled repeated event hours."""
from contextlib import closing
from datetime import datetime,timezone
from decimal import Decimal
import json
import time
from M09.common import MADRID
from . import gates,timing,history_check,comparisons
from .common import OUT
from .common import (BASE,STATE,STREAM,START,CLOCK,base,p4,CAT,require,previous,owner,read,digest,
                     encoded,safety,event,save)
from .dashboard import Dashboard

HOURS = range(START,START+180,60)


def local(t):
    return datetime.fromtimestamp(t*60,timezone.utc).astimezone(MADRID)


def sources():
    v1 = read(BASE/"p5/04-reports.json")["scopes"]["archive"]
    proofs = read(BASE/"p5/03-reconcile.json")["hours"]
    version = read(BASE/"p5/06-scan.json")["version"]
    results = []
    for h in HOURS:
        folder = f"/gomo/v2/p5/m07/{STREAM}/{version}/g1/{h}"
        payload = base.get(folder+"/manifest.json")
        published = json.loads(payload)
        proof = base.get(f"/gomo/v2/p5/m08/{h}.json")
        require(base.get(folder+"/_M06_READY").strip()==digest(payload).encode() and
                digest(encoded(published["plan"]))==version and published["period"]==str(h) and
                digest(proof)==proofs[str(h)]["sha"],"M07/M08 drift")
        check = json.loads(proof)
        require(check["differences"]==v1["differences"]==0 and check["g08"]["catalog"]==CAT["id"]
                and digest(encoded(check["clean"]))==published["plan"]["clean"][str(h)],"Wrong version")
        def projection(rows,coverage):
            metrics = {m:v for label,m,*v in rows if label==str(h//60)}
            require(len(metrics)==3 and all(len(v)==7 for v in metrics.values()),"Missing metric")
            return dict(metrics=metrics,coverage=coverage,source=h,reconciliation=digest(proof))
        a = projection(v1["totals"],check["g01"]["coverage_hash"])
        b = projection(published["totals"],check["g08"]["coverage"])
        require(a==b,"Hourly comparison")
        results.append((a,b))
    return results


def aggregate(day,rows):
    hours = [h for h in rows if local(h).date()==day]
    require(len(hours)==24 and all(local(h).hour==i for i,h in enumerate(sorted(hours))),"Incomplete day")
    return {k:[str(sum(Decimal(rows[h]["metrics"][k][j]) for h in hours)) for j in range(7)]
            for k in rows[hours[0]]["metrics"]}


def run(book,api):
    prev = previous("04-archive")
    src = sources()
    require(book.read()[1]["Batch-M08"]=="v1","Unexpected comparison owner")
    proof = comparisons.install(src)
    comparisons.check_http(api,proof,"v1")
    api.comparison_sha = proof["sha"]
    t = int(datetime(2022,1,9,tzinfo=MADRID).timestamp()//60)
    require(t>=prev["end"] and t%60==0,"Cut")
    pair = gates.paired("Batch-M08",t,t-60,*src[-1],17756,prev["ids"],prev["positions"],
                        "P5 archived totals, G01/G08 coverage and M07 manifests",relabelled=True,
                        comparison_sha=proof["sha"],version_m08=proof["version"])
    control = None
    if CLOCK=="wall":
        control,_ = history_check.read_control(BASE/"p7day")
        require(control["start"]==t and control["scope"]!=STREAM,"Wrong control day or stream")
        now = time.time()
        gates.pace(now,3600-now%3600,api.checked)
    gen = gates.switch(book,"Batch-M08",t,pair)
    begin = time.time()
    comparisons.check_http(api,proof,"v2")
    save("comparison",status="PASS",generation=gen,readers=["v1","v2"],**proof)
    rows = [{},{}]
    late = t+7*60
    for i in range(24):
        safety()
        gates.pace(begin,(i+1)*3600,api.checked)
        h = t+i*60
        if control:
            # The independent cohort has its own 4,418 sensors. It cannot update M11.
            event("history-hours",**history_check.compare_hour(BASE/"p7day",control,h))
        save("batch-progress",start=begin,hours=i+1,required=24,elapsed=time.time()-begin,
             errors=api.errors,requests=len(api.samples),event_hour=h)
        for idx,name in enumerate(("v1","v2")):
            if h==late and idx==1:
                continue
            path = STATE/f"{name}-{h}.json"
            p4.immutable(path,encoded(dict(src[i%3][idx],hour=h)))
            rows[idx][h] = read(path)
        if h==late:
            require(api.probe()[0]["batch"]["hour"]==late-60,"Partial hour leaked")
            continue
        if h==late+60:
            require(book.read(minute=late)[1]["Batch-M08"]=="v2" and
                    book.read(minute=t-60)[1]["Batch-M08"]=="v1","Late ownership")
            path = STATE/f"v2-{late}.json"
            p4.immutable(path,encoded(dict(src[7%3][1],hour=late)))
            rows[1][late] = read(path)
        require(rows[0]==rows[1] and len(rows[1])==i+1,"Incomplete series")
        both = {name:dict(row[h],owner=name,count=len(row)) for name,row in zip(("v1","v2"),rows)}
        book.checkpoint(gen,"Batch-M08",both)
        route = api.probe()[0]
        require(route["batch"]==both["v2"] and route["comparisons"]=="v2","Split source")
        event("batch",h=h,through=i+1,day=local(h).isoformat(),sha=digest(encoded(rows[0][h])))
    end = t+1440
    require(local(end).date()!=local(t).date() and local(end).hour==0,"Midnight")
    daily = [aggregate(local(t).date(),r) for r in rows]
    require(daily[0]==daily[1],"Daily mismatch")
    save("day",start=t,end=end,totals=daily[0],source_hours=list(HOURS),repeated=8)
    evidence = {}
    if control:
        evidence = timing.day(timing.records(OUT/"batch.jsonl"),begin,t)
        hourly = timing.records(OUT/"history-hours.jsonl")
        require([r["hour"] for r in hourly]==list(range(t,end,60)) and
                sum(r["rows"] for r in hourly)==control["rows"] and
                history_check.read_control(BASE/"p7day")[0]==control,"Incomplete history control")
        evidence.update(control_scope=control["scope"],control_sha=control["digest"],control_rows=control["rows"])
    comparisons.check_http(api,proof,"v2")
    return gen,dict(hours=24,midnight=True,late_recovered=True,late=late,source_hours=3,timing=evidence,
                    comparison_sha=proof["sha"],
                    observed_s=time.time()-begin,ids=prev["ids"],positions=prev["positions"],end=end,
                    digest=digest(encoded(daily[1])))


if __name__=="__main__":
    with owner():
        book = gates.ledger()
        with Dashboard(book).opened() as api:
            gen,result = run(book,api)
        gates.approve(book,gen,"Batch-M08","05-batch",**result)
