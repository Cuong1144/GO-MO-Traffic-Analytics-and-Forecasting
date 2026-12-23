"""G02/G03/G04 on the new journal. W1 must survive serialization before serving."""
from collections import defaultdict
from contextlib import closing
from time import monotonic
import json
import numpy as np
from M11 import store
from M13.events import FIELDS,encode
from M14.clean import clean
from M14.windows import timestamp
from M17 import state
from M09.common import MADRID
from lambda2.p3 import ring,contract
from lambda2.p2 import catalog
from .common import (STREAM,START,N,WORK,OUT,guard,check,done,require,prior,base,
                     read,digest,percentile)

LIVE = (OUT/"m03.json").exists()
if LIVE:
    from .sensors import snapshot
    CAT = prior("m03")["catalog"]
    SNAP = CAT["id"]
else:
    SNAP = "sqoop_daa556f2647ede7977bd2b0c"
    CAT = read(OUT.parent/"p2/02-catalog.json")["versions"][SNAP]


def current_catalog():
    return snapshot(CAT) if LIVE else catalog.read(CAT["id"])


def run():
    check()
    source = prior("03-g01")
    ids = prior("axis")["ids"]
    snap = current_catalog()
    if LIVE:
        prior("g034")
        with closing(base.ro(WORK/"pins.sqlite")) as pins:
            require(list(map(tuple,pins.execute("SELECT origin,version FROM w3_pin WHERE stream=? ORDER BY origin",
                    (STREAM,))))==[(t*60,CAT["id"]) for t in range(START,START+180,15)],"Catalog pins")
    require(len(snap["rows"])==CAT["n"] and all(str(s) in snap["rows"] for s in ids),"Catalog")
    path = WORK/"speed.sqlite"
    require(not path.exists(),"Fresh workspace required")
    store.initialize(path)
    times,frames,trace = [],[],{}
    pos = dict.fromkeys(range(3),0)
    with closing(store.connect(path)) as db,closing(base.ro(WORK/"raw.sqlite")) as src:
        if LIVE:
            (WORK/"speed.sqlite.ready").touch()
            db.execute("ATTACH DATABASE ? AS g02",((WORK/"clean.sqlite").as_uri()+"?mode=ro",))
        ring.init(db)
        db.execute("CREATE TABLE w2(t INTEGER,sid INTEGER,body BLOB,PRIMARY KEY(t,sid)) WITHOUT ROWID")
        db.execute("PRAGMA cache_size=-98304")
        db.execute("PRAGMA wal_autocheckpoint=8192")
        reader = ring.Ring(db,STREAM,ids)
        groups = defaultdict(list)
        for i in range(180):
            guard()
            t = START+i
            local = timestamp(t).astimezone(MADRID)
            group = db.execute("SELECT sid,p,off,body FROM g02.clean WHERE event=? ORDER BY sid",
                         (timestamp(t).isoformat(),)) if LIVE else src.execute("""SELECT sid,p,off,raw FROM journal WHERE hour=? AND minute=?
                         AND stream=? AND archived=1 ORDER BY sid""",
                         (local.strftime("%Y-%m-%dT%H"),local.minute,STREAM))
            items = []
            for sid,p,off,body in group:
                rec = json.loads(body) if LIVE else clean(json.loads(body),str(sid).encode())
                require(rec["event_time"]==timestamp(t).isoformat() and rec["stream_id"]==STREAM,"Misrouted")
                if i==179 and sid==1001:
                    event = json.loads(src.execute("SELECT raw FROM journal WHERE p=? AND off=?",(p,off)).fetchone()[0])
                    require(event["event_id"]==rec["event_id"],"Broken Raw lineage")
                    trace = dict(partition=p,offset=off,raw=event)
                groups[sid].append(rec)
                items.append(rec)
                pos[p]+=1
            require([r["sensor_id"] for r in items]==ids,"Missing or repeated minute key")
            started = monotonic()
            with db:
                db.execute("BEGIN IMMEDIATE")
                if LIVE:
                    sent = min(state.millis(r["ingested_at"]) for r in items)
                    state.start(db,"G03",STREAM,t*60,sent)
                    if i%15==0:
                        state.start(db,"G04",STREAM,t*60,sent)
                reader.advance(db,t,ring.frame(ids,items),pos)
            version,payload = db.execute("SELECT version,body FROM outbox WHERE t=?",(t,)).fetchone()
            meta,arr = ring.unpack(payload)
            require(digest(payload)==version and meta["ids"]==ids and meta["t"]==t,"W1 version")
            rows = [(sid,*[int(r[k]) if r[k+1] else None for k in (1,3,5)])
                    for sid,r in zip(ids,arr[0,:-1],strict=True)]
            require(rows==[(r["sensor_id"],*[r[f] for f in FIELDS]) for r in items],"Changed W1")
            minute = dict(stream=STREAM,event=timestamp(t).isoformat(),day_madrid=ring.day(t),
                          checksum=digest(encode(rows)),time_madrid=local.isoformat(),source="kafka",
                          marker="w1:"+version,quality=dict(expected_sensors=N,received_sensors=N))
            if LIVE:
                reasons = [q["reasons"] for r in items for q in r["quality"].values()]
                minute["quality"].update(missing_sensors=N-len(items),duplicate_rows=len(items)-len(set(r[0] for r in rows)),
                    malformed_rows=0,unexpected_sensor_rows=0,conflicting_sensors=0,
                    invalid_measure_cells=sum("out_of_range" in q for q in reasons),
                    missing_measure_cells=sum(bool(q) for q in reasons),
                    unqualified_rows=sum(all(x is None for x in r[1:]) for r in rows))
            require(store.apply_minute(db,minute,rows)==i+1,"Revision")
            if i==179:
                require(store.apply_minute(db,minute,rows) is None,"Duplicate minute")
                trace.update(w1=rows[ids.index(1001)],version=version,checksum=minute["checksum"])
            with db:
                db.execute("UPDATE outbox SET delivered=1 WHERE t=?",(t,))
            times.append(monotonic()-started)
            if i%15==14:
                pack = []
                for sid in ids:
                    d = contract.build(STREAM,sid,t-14,1,groups[sid],CAT["version"])
                    require(d["status"]=="complete","Incomplete W2")
                    if i==179 and sid==1001:
                        trace["quarter"] = {k:d[k] for k in (*FIELDS,"event_id","event_time")}
                    pack.append((t-14,sid,encode(d)))
                with db:
                    db.executemany("INSERT INTO w2 VALUES(?,?,?)",pack)
                    if LIVE:
                        state.finish(db,"G04",STREAM,(t-14)*60,digest(b"".join(r[2] for r in pack)),len(pack)/N)
                frames.append(t-14)
                groups.clear()
                print("W1",i+1,"W2",len(frames),flush=True)
        require(list(pos.values())==prior("02-raw")["offsets"] and len(frames)==12 and
                db.execute("SELECT count(*) FROM observation").fetchone()[0]==source["keys"]==N*180 and
                db.execute("SELECT count(*) FROM w2").fetchone()[0]==12*N and
                np.array_equal(arr[-1,-1],db.execute("SELECT "+store.TOTAL_COLUMNS+
                   " FROM observed_total WHERE stream=? AND sid=-1",(STREAM,)).fetchone()[:]),"W1 or W2 totals")
    done("04-speed",positions=pos,minutes=180,keys=N*180,frames=frames,w2=N*12,
         w1_p95_s=percentile(times),catalog=CAT["id"],trace=trace)


if __name__=="__main__":
    run()
