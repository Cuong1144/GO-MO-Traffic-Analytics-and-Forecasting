"""T06-C. Crash only private child processes at SQLite transaction boundaries."""
from contextlib import closing
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
import numpy as np
from M11 import store
from M14.windows import timestamp
from lambda2.p3 import ring
from .common import base, OUT, RUN, STATE, STREAM, owner, passed, save, require, append, p4
from .review import read, lines
from .short import baseline
from .switch import transfer, point_hash

SOURCE = STATE.parent/"p6/fast.sqlite"
REF = lines(OUT.parent/"p6/fast.jsonl")
OLD = read(OUT.parent/"p4/01-resume.json")["forecast_id"]
N = 65
# (durable outbox count, durable M11 count, acknowledged count)
CUTS = {"start":(0,0,0),"before_commit":(59,59,59),"after_commit":(61,60,60),"before_ack":(63,63,62)}


def guard():
    require(not (OUT/"stop").exists() and shutil.disk_usage(STATE).free>12*1024**3,"Local stop or space")


def restore(db,source):
    meta,_ = ring.unpack(source.execute("SELECT body FROM outbox ORDER BY t LIMIT 1").fetchone()[0])
    live = ring.Ring(db,STREAM,meta["ids"])
    n,ack = db.execute("SELECT count(*),coalesce(sum(delivered),0) FROM outbox").fetchone()
    obs = db.execute("SELECT count(*) FROM minute_batch").fetchone()[0]
    if n:
        require(live.t==REF[n-1]["t"] and
                {str(k):v for k,v in db.execute("SELECT p,n FROM position")}==REF[n-1]["positions"],"Bad checkpoint")
    else:
        require(live.t is None,"Orphan state")
    return live,(n,obs,ack)


def worker(kind,start,fault):
    path = STATE/(kind+".sqlite")
    guard()
    with closing(store.connect(path)) as db,closing(base.ro(SOURCE)) as source:
        live,counts = restore(db,source)
        require(counts==CUTS[start],"Unexpected durable boundary")
        append("opened",dict(kind=kind,stage=start,counts=counts))
        for i in range(counts[2],N):
            guard()
            t = REF[i]["t"]
            version,payload = source.execute("SELECT version,body FROM outbox WHERE t=?",(t,)).fetchone()
            meta,values = ring.unpack(payload)
            if i>=counts[0]:
                db.execute("BEGIN IMMEDIATE")
                got = live.advance(db,t,values[0],{int(k):v for k,v in meta["offsets"].items()})
                require(np.array_equal(got,values),"Recovered ring mismatch")
                if fault=="before_commit" and i==59:
                    os._exit(71)
                db.commit()
                if fault=="after_commit" and i==60:
                    os._exit(72)
            observed = db.execute("SELECT version,body FROM outbox WHERE t=?",(t,)).fetchone()
            require(tuple(observed)==(version,payload),"Outbox mismatch")
            event = timestamp(t).isoformat()
            info = json.loads(source.execute("SELECT summary FROM minute_batch WHERE event=?",(event,)).fetchone()[0])
            samples = [(sid,*[int(row[k]) if row[k+1] else None for k in (1,3,5)])
                       for sid,row in zip(meta["ids"],values[0,:-1],strict=True)]
            revision = store.apply_minute(db,info,samples)
            require(revision==(None if i<counts[1] else i+1),"Lost or duplicated minute")
            if fault=="before_ack" and i==62:
                os._exit(73)
            require(store.apply_minute(db,info,samples) is None,"Repeated input changed totals")
            with db:
                require(db.execute("UPDATE outbox SET delivered=1 WHERE t=? AND delivered=0",(t,)).rowcount==1,"ACK")
            if i==counts[2]:
                append("resumed",dict(kind=kind,stage=start,minute=i+1,duplicate=revision is None))
        require(restore(db,source)[1]==(N,N,N),"End checkpoint")


def proof(path):
    with closing(base.ro(path)) as db:
        result = {}
        for name,sql,expected in [
            ("keys","SELECT stream,event,sid,flow,occupancy,speed FROM observation ORDER BY stream,event,sid",N*4439),
            ("totals","SELECT * FROM observed_total ORDER BY stream,day,sid",4440),
            ("minutes","SELECT event,checksum,revision FROM minute_batch ORDER BY revision",N),
            ("windows","SELECT t,version,delivered FROM outbox ORDER BY t",N),
            ("offsets","SELECT p,n FROM position ORDER BY p",3)]:
            h = hashlib.sha256()
            n = 0
            for row in db.execute(sql):
                h.update(repr(tuple(row)).encode()+b"\n")
                n += 1
            require(n==expected,"Incomplete "+name)
            result[name] = dict(n=n,sha=h.hexdigest())
        require([r[0] for r in db.execute("SELECT checksum FROM minute_batch ORDER BY revision")]==
                [r["sha"] for r in REF[:N]],"Minute checksum drift")
        result["forecast"] = point_hash(db,OLD)
        return result


def run():
    require(not (OUT/"before.json").exists(),"New run required")
    before = baseline()
    save("before",before)
    proofs = {}
    durations = []
    for kind in ("control","recovered"):
        path = STATE/(kind+".sqlite")
        require(not path.exists(),"Fresh SQLite required")
        store.initialize(path)
        with closing(store.connect(path)) as db,closing(base.ro(p4.p3.REF)) as ref:
            ring.init(db)
            transfer(db,ref,OLD)
            saved = point_hash(ref,OLD)
        steps = [("start","done",0)] if kind=="control" else [
            ("start","before_commit",71),("before_commit","after_commit",72),
            ("after_commit","before_ack",73),("before_ack","done",0)]
        for start,fault,code in steps:
            guard()
            at = time.time()
            proc = subprocess.run([sys.executable,"-B","-m",__spec__.name,kind,start,fault],timeout=360)
            require(proc.returncode==code,"Unexpected exit "+str(proc.returncode))
            opened = lines(OUT/"opened.jsonl")[-1]
            resumed = lines(OUT/"resumed.jsonl")[-1]
            require(all(x["kind"]==kind and x["stage"]==start for x in (opened,resumed)) and
                    resumed["duplicate"]==(start=="before_ack"),"Wrong resume")
            durations.append(dict(kind=kind,stage=start,exit=code,open_s=opened["at"]-at,
                                  first_ack_s=resumed["at"]-opened["at"],total_s=time.time()-at))
        proofs[kind] = proof(path)
        require(proofs[kind]["forecast"]==saved,"Historical ID drift")
    require(proofs["control"]==proofs["recovered"],"Different recovery")
    after = baseline()
    save("after",after)
    require(before==after,"Shared state changed")
    passed("result",run=RUN,profile="recovery",faults=3,minutes=N,proofs=proofs,timings=durations,
           forecast_id=OLD,authority="V1",promote=False,elapsed_24h=False)


if __name__=="__main__":
    require(re.fullmatch("p6sc[0-9]{1,4}",RUN),"Dedicated recovery run")
    if len(sys.argv)==1:
        with owner("short-recovery"):
            run()
    else:
        kind,start,fault = sys.argv[1:]
        require(kind in ("control","recovered") and start in CUTS and fault in (*CUTS,"done"),"Invalid child")
        worker(kind,start,fault)
