"""Three scoped changes. All cut times beyond the sealed range refer to the pilot clock."""
from contextlib import closing
from hashlib import sha256
import json
import sqlite3
from M03.sensor_metadata import json_bytes
from M16.raw import store
from lambda2.p2 import catalog
from . import gates
from .budget import yield_to_measurements
from .batch import HOURS,local,sources
from .common import (BASE,STATE,ROOT,STREAM,CAT,SNAP,base,p4,require,previous,owner,read,digest,
                     encoded,safety,event)
from .dashboard import Dashboard


def snapshot():
    old = catalog.legacy(SNAP)
    new = catalog.from_mysql(SNAP)
    snap = catalog.read(CAT["id"])
    require(len(old)==CAT["n"] and json_bytes(new)==json_bytes(snap["rows"])==json_bytes(old) and
            snap["capability"]["version"]==CAT["version"],"Snapshot mismatch")
    return old,snap["rows"]


def raw():
    baseline = read(BASE/"p2/01-raw.json")
    result = {}
    with closing(base.ro(base.STATE/"p0-raw.sqlite")) as old,closing(base.ro(base.STATE/"raw.sqlite")) as new:
        for p in range(3):
            safety()
            yield_to_measurements()
            expected = baseline["offsets"][str(p)]
            n = expected["first"]
            h = sha256()
            boundary = None
            query = "SELECT off,raw,hour FROM journal WHERE p=? AND stream=? AND archived=1 ORDER BY off"
            for a,b in zip(old.execute(query,(p,STREAM)),new.execute(query,(p,STREAM)),strict=True):
                require(tuple(a)==tuple(b) and a[0]==n,"Partition gap or changed payload")
                if a[2]==local(HOURS[1]).strftime("%Y-%m-%dT%H") and boundary is None:
                    boundary = n
                h.update(n.to_bytes(8,"big")+sha256(a[1]).digest())
                n += 1
            require(boundary and expected==dict(first=expected["first"],last=n-1,
                    n=n-expected["first"],digest=h.hexdigest()),"Raw digest mismatch")
            result[str(p)] = dict(first=expected["first"],cut=boundary,next=n,sha=h.hexdigest())
    return result


def schedule(book,gen,t,rows,tick=None):
    # Miss the middle trigger. Re-scan all due periods, including after a lost acknowledgement.
    with closing(sqlite3.connect(STATE/"jobs.sqlite")) as db:
        db.execute("CREATE TABLE IF NOT EXISTS jobs(hour PRIMARY KEY,attempts,done)")
        with db:
            db.executemany("INSERT OR IGNORE INTO jobs VALUES(?,0,0)",[(t+i*60,) for i in range(3)])
        def commit(h):
            index = (h-t)//60
            require(book.read(minute=h)[1]["M07"]=="v2","Wrong job owner")
            data = encoded(dict(hour=h,source=rows[index][1],stream=STREAM,generation=gen))
            path = ROOT+f"/m07/{STREAM}/g{gen}/{h}"
            old = STATE/f"legacy-job-{h}.json"
            p4.immutable(old,encoded(dict(hour=h,source=rows[index][0],stream=STREAM,generation=gen)))
            store(path+"/manifest.json",data)
            marker = path+"/_M06_READY"
            store(marker,(digest(data)+"\n").encode())
            require(base.get(path+"/manifest.json")==old.read_bytes()==data and
                    base.get(marker).strip()==digest(data).encode(),"Marker lost")
            return base.get(marker,"GETFILESTATUS")["FileStatus"]["modificationTime"]
        marks = {}
        deadlines = (t,t+120,t+120,t+120)
        for due in (deadlines[:3] if tick is None else (deadlines[tick],)):
            if tick==1 and db.execute("SELECT attempts,done FROM jobs WHERE hour=?",(t+60,)).fetchone()==(1,0):
                # The worker lost its receipt after the intended unacknowledged write.
                marks[t+60] = commit(t+60)
                break
            pending = db.execute("SELECT hour,attempts FROM jobs WHERE done=0 AND hour<=? ORDER BY hour",(due,)).fetchall()
            for h,attempt in pending:
                mark = commit(h)
                require(marks.setdefault(h,mark)==mark,"Replayed marker changed")
                with db:
                    db.execute("UPDATE jobs SET attempts=attempts+1,done=? WHERE hour=?",(int(h!=t+60 or attempt>0),h))
                if h==t+60 and attempt==0:
                    break
        expected = ([(1,1),(0,0),(0,0)] if tick==0 else
                    [(1,1),(1,0),(0,0)] if tick==1 else [(1,1),(2,1),(1,1)])
        require(db.execute("SELECT attempts,done FROM jobs ORDER BY hour").fetchall()==expected,
                "Missed or repeated job")
        # A fresh scanner must also verify previously acknowledged work after a restart.
        for h, in db.execute("SELECT hour FROM jobs WHERE done=1 ORDER BY hour"):
            marker = ROOT+f"/m07/{STREAM}/g{gen}/{h}/_M06_READY"
            parent = marker.rsplit("/",1)[0]
            expected = (STATE/f"legacy-job-{h}.json").read_bytes()
            require(base.get(parent+"/manifest.json")==expected and
                    base.get(marker).strip()==digest(expected).encode(),"Committed job missing")
            after = base.get(marker,"GETFILESTATUS")["FileStatus"]["modificationTime"]
            require(marks.setdefault(h,after)==after,"Marker changed after acknowledgement")
        require(set(marks)==({t} if tick==0 else {t,t+60} if tick==1 else {t,t+60,t+120}),"Incomplete job log")
    return marks


def cycle(book,api):
    prior = previous("05-batch")
    t = prior["end"]
    ids,positions = prior["ids"],prior["positions"]
    def change(feature,t,left,right,n,reference,**extra):
        proof = gates.paired(feature,t,t-60,left,right,n,ids,positions,reference,**extra)
        return gates.switch(book,feature,t,proof)
    def accept(gen,feature,stage,end,**evidence):
        require(api.probe(ids[0],True)[0]["generation"]==gen and not api.errors,"Reader error")
        gates.approve(book,gen,feature,stage,cycle=True,missing=0,end=end,ids=ids,positions=positions,**evidence)
    if book.read()[0]<5:
        a,b = snapshot()
        gen = change("M03",t,json.loads(json_bytes(a)),b,len(a),SNAP)
        for tag,doc in (("v1",a),("v2",b)):
            p4.immutable(STATE/(tag+"-sensors.json"),json_bytes(doc))
        for h in (t-60,t,t+60):
            name = book.read(minute=h)[1]["M03"]
            require(read(STATE/(name+"-sensors.json"))==b,"Snapshot activation")
        book.checkpoint(gen,"M03",dict(effective=t,snapshot=CAT["id"],version=CAT["version"]))
        accept(gen,"M03","06-snapshot",t+60,sensors=len(b),snapshot=CAT["id"])
    t = previous("06-snapshot")["end"]
    if book.read()[0]<6:
        cuts = raw()
        n = sum(v["next"]-v["first"] for v in cuts.values())
        require(n==803459,"Raw count")
        old = {k:v["sha"] for k,v in cuts.items()}
        new = {k:v["digest"] for k,v in read(BASE/"p2/01-raw.json")["offsets"].items()}
        gen = change("G01",t,old,new,n,"P0 and P2 journals",raw=cuts)
        for p,cut in cuts.items():
            ranges = {name:[cut[lo],cut[hi]] for name,lo,hi in (("v1","first","cut"),("v2","cut","next"))}
            require(ranges["v1"][1]==ranges["v2"][0] and cut["first"]<cut["cut"]<cut["next"],"Handoff")
            book.checkpoint(gen,"G01-"+p,ranges)
        accept(gen,"G01","07-raw",t+120,records=n,raw=cuts)
    t = previous("07-raw")["end"]
    data = sources()
    if book.read()[0]==6:
        gen = change("M07",t,[x for x,y in data],[y for x,y in data],len(data),"P5 missed-tick rehearsal")
    else:
        gen = book.read()[0]
        require(gen==7 and book.read()[1]["M07"]=="v2","Invalid retry")
    from .tick import cycle as timed_cycle
    marks,invocations = timed_cycle(gen,t,api)
    require(schedule(book,gen,t,data)==marks,"Reopened scanner changed markers")
    book.checkpoint(gen,"M07",marks)
    accept(gen,"M07","08-jobs",t+180,markers=marks,attempts=[1,2,1],timers=invocations)


if __name__=="__main__":
    with owner(),Dashboard(gates.ledger()).opened() as api:
        cycle(api.book,api)
