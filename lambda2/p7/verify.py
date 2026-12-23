"""Read both replicas again before rolling back a fork of the seven-step publication log."""
from contextlib import closing
from datetime import datetime
import json
from M10 import batch
from lambda2.p6.switch import point_hash
from . import gates,serving,catalog,comparisons
from .common import (LOG,OUT,STATE,STREAM,CLOCK,V1,V2,ROWS,base,previous,require,owner,services,
                     digest,encoded,read,passed,save)
from .intake import raw,snapshot
from .ledger import Ledger,STEPS
from .dashboard import Dashboard


def fork(book,name):
    trial = Ledger(STATE/(name+".sqlite"),STREAM,CLOCK)
    with closing(book.connect()) as src,closing(trial.connect()) as dest:
        src.backup(dest)
    return trial


def replicas():
    jobs = previous("08-jobs")
    ids = jobs["ids"]
    checked = {}
    with closing(base.ro(V1)) as a,closing(base.ro(V2)) as b,closing(serving.connect("read")) as sql,sql.cursor() as c:
        for fid in ids:
            c.execute("SELECT * FROM forecast_point WHERE id=%s ORDER BY sid,horizon",(fid,))
            points = c.fetchall()
            require(len(points)==53268 and digest(encoded(points))==point_hash(a,fid)==point_hash(b,fid),
                    "G06 backup incomplete")
            checked[fid] = point_hash(a,fid)
        for db in (a,b):
            require([r[0] for r in db.execute("SELECT checksum FROM minute_batch ORDER BY revision")]==
                    [r["sha"] for r in ROWS],"Standby behind")
        c.execute("SELECT checksum FROM minute_batch ORDER BY revision")
        require([r[0] for r in c.fetchall()]==[r["sha"] for r in ROWS],"W1 SQL history")
    archive = previous("04-archive")
    path = archive["marker"].rsplit("/",1)[0]
    require(base.get(archive["marker"]).strip()==digest(base.get(path+"/manifest.json")).encode() and
            digest(base.get(path+"/data/"+batch.FILE))==archive["sha"]==digest((STATE/"legacy.orc").read_bytes()),
            "G07 backup conflict")
    day = read(OUT/"day.json")
    for h in range(day["start"],day["end"],60):
        require(read(STATE/f"v1-{h}.json")==read(STATE/f"v2-{h}.json"),"Missing Batch")
    require(raw()==previous("07-raw")["raw"],"G01 changed")
    snapshot()
    require(read(STATE/"v1-sensors.json")==read(STATE/"v2-sensors.json"),"Snapshot mismatch")
    for h in jobs["markers"]:
        from .common import ROOT
        folder = ROOT+f"/m07/{STREAM}/g7/{h}"
        data = base.get(folder+"/manifest.json")
        require(data==(STATE/f"legacy-job-{h}.json").read_bytes() and
                base.get(folder+"/_M06_READY").strip()==digest(data).encode(),"Job marker")
    return dict(G06=checked,W1=[r["sha"] for r in ROWS],G07=archive["sha"],
                M03=previous("06-snapshot")["snapshot"],G01=previous("07-raw")["raw"],
                M07=jobs["markers"],**{"Batch-M08":day["totals"]})


def run():
    start = previous("00-preflight")
    book = gates.ledger()
    history = book.export()
    require([r["feature"] for r in history["switches"]]==list(STEPS) and len(history["accepted"])==7 and
            not history["frozen"],"Incomplete trial")
    jobs = previous("08-jobs")
    verified = replicas()
    archive = previous("04-archive")
    index = catalog.build(jobs["ids"],previous("03-forecast")["fallback_archives"])
    require(digest(encoded(index))==archive["catalog_sha"] and
            book.read(STREAM,with_catalog=True)[3]==index["v2"],"G07 catalog drift")
    proof_m08 = previous("comparison")
    require(proof_m08["sha"]==previous("05-batch")["comparison_sha"],"M08 baseline drift")
    locked = fork(book,"correction")
    last = locked.read(STREAM,with_batch=True)[3]
    locked.freeze(7,"Batch-M08","V2-only correction")
    try:
        locked.checkpoint(7,"Batch-M08",{})
    except ValueError:
        pass
    else:
        raise ValueError("Correction leaked")
    require(locked.read(STREAM,with_batch=True)[3]==last,"Last verified report changed")
    locked.checkpoint(7,"M07",jobs["markers"])
    trial = fork(book,"return")
    gen = 7
    with Dashboard(trial).opened() as api:
        api.comparison_sha = proof_m08["sha"]
        comparisons.check_http(api,proof_m08,"v2")
        catalog.check_http(api,jobs["ids"],index,"v2")
        for i,step in enumerate(reversed(STEPS)):
            old = json.loads(history["switches"][6-i]["proof"])
            t = jobs["end"]+i*60
            proof = dict(old,from_minute=t,ids=jobs["ids"],digest=digest(encoded(verified[step])),
                         reference="P7 replica readback",keys={"G06":5*53268,"W1":180*4439}.get(step,old["keys"]))
            if step in ("G06","W1"):
                proof["watermark"] = previous("03-forecast")["last"] if step=="G06" else ROWS[-1]["t"]
                proof["partitions"] = json.loads(history["switches"][1]["proof"])["partitions"]
            gen = trial.change(gen,step,t,"v1",proof,proof,"backups verified")
            route,n = api.probe(jobs["ids"][-1],True)
            owners = trial.read()[1]
            require(n==180 and route["generation"]==gen and owners[step]=="v1" and
                    route["observed"]==owners["W1"] and route["forecast"]==owners["G06"] and
                    route["batch"]["owner"]==owners["Batch-M08"],"Rollback route")
            require(trial.read(minute=t-1)[1][step]=="v2","Rollback rewrote history")
            if step=="Batch-M08":
                comparisons.check_http(api,proof_m08,"v1")
            if step=="G07":
                catalog.check_http(api,jobs["ids"],index,"v1")
        catalog.check_http(api,jobs["ids"],index,"v1")
        comparisons.check_http(api,proof_m08,"v1")
    require(set(trial.read()[1].values())=={"v1"} and book.export()==history,"Pilot scope leaked")
    save("return",**trial.export())
    now = services()
    from .common import stable_services
    stable_services(start,now)
    save("isolation",**now)
    failed = [r for r in map(json.loads,(OUT/"http.jsonl").read_text().splitlines()) if r["errors"]]
    passed("09-rehearsal",features=list(STEPS),rollback=list(reversed(STEPS)),preserved_ids=len(jobs["ids"]),
           preserved_archives=len(index["v1"]),comparison_hours=proof_m08["hours"],
           comparison_sha=proof_m08["sha"],comparison_delta=proof_m08["delta"],
           freeze=True,services=len(now["v1"]),failed_probe_sessions=failed,production=False,promote=False,
           elapsed_day_observed=CLOCK=="wall" and previous("05-batch")["observed_s"]>=86400,
           real_day_accepted=False,t06_accepted=False)


if __name__=="__main__":
    with owner():
        run()
