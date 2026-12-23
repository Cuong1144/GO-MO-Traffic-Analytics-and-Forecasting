"""Scheduled single-owner collector. SQLite is durable before any Kafka commit."""
from contextlib import closing
import json
import sqlite3
import time
import sys
import pyarrow as pa
from confluent_kafka import Consumer, TopicPartition
from M12 import clients, admin
from M13.events import FIELDS
from lambda2.p3 import contract as w
from .common import (STATE, GROUP, TOPIC, HOURS, STREAM, frames, require, owner, previous, passed)
from .storage import CAT, SNAP, folder, fingerprint, write_orc, publish, local

ROUTE = clients.Route("p5",GROUP,TOPIC)
PLAN = {f["t"]:f["v2"] for f in frames}


def receive(db,ends,limit):
    cuts = dict(db.execute("SELECT p,n FROM offsets"))
    remote = admin.offsets(admin.connect(),ROUTE)
    require(all((remote[p] or 0)<=cuts[p]<=ends[p] for p in cuts),"Lost local offset")
    with closing(Consumer({"bootstrap.servers":clients.BOOTSTRAP,"group.id":GROUP,
            "enable.auto.commit":False,"enable.auto.offset.store":False,"auto.offset.reset":"error",
            "allow.auto.create.topics":False,"session.timeout.ms":10000,
            "heartbeat.interval.ms":2000,"group.protocol":"classic"})) as client:
        def positions():
            return [TopicPartition(TOPIC,p,n) for p,n in cuts.items()]
        client.assign(positions())
        deadline = time.monotonic()+240
        while cuts!=ends and limit:
            require(time.monotonic()<deadline,"G08 timeout")
            batch = client.consume(min(limit,500),timeout=1)
            with db:
                for msg in batch:
                    require(not msg.error(),str(msg.error()))
                    p,n = msg.partition(),msg.offset()
                    require(cuts[p]==n<ends[p],"Offset gap")
                    d = w.g08(msg.value(),msg.key())
                    t,sid = w.slot(d),d["sensor_id"]
                    require(t in PLAN and d["stream_id"]==STREAM and d["sensor_metadata_version"]==CAT["version"],
                            "Unexpected source")
                    old = db.execute("SELECT eid FROM pending WHERE t=? AND sid=?",(t,sid)).fetchone()
                    if old:
                        require(old[0]==d["event_id"],"Conflicting W2")
                    else:
                        db.execute("INSERT INTO pending VALUES(?,?,?,?,?,?)",(t,sid,d["event_id"],p,n,msg.value()))
                    cuts[p]+=1
                    limit-=1
                db.executemany("UPDATE offsets SET n=? WHERE p=?",[(n,p) for p,n in cuts.items()])
        require(all(not tp.error for tp in client.commit(offsets=positions(),asynchronous=False)),"Commit")
    require(admin.offsets(admin.connect(),ROUTE)==cuts,"Broker mismatch")
    return cuts


def deadlines(first):
    # Four quarter deadlines during the finite replay, 15 min apart.
    return [first+i*900 for i in range(4)]


def classify(counts,deadline,now):
    if len(counts)!=4 or any(n>4439 for n in counts):
        return "quarantined"
    if any(n<4439 and now>=due for n,due in zip(counts,deadlines(deadline))):
        return "quarantined"
    if min(counts)<4439:
        return "waiting"
    return "stored"


def release(db,h):
    counts = {}
    rows = []
    for t in range(h,h+60,15):
        ids = []
        for sid,eid,p,n,body in db.execute("SELECT sid,eid,p,off,body FROM pending WHERE t=? ORDER BY sid",(t,)):
            d = json.loads(body)
            ids.append(eid)
            counts.setdefault(str(sid),[]).append([d["valid"][k] for k in FIELDS])
            rows.append(dict(t=t,sid=sid,p=p,off=n,w2=body))
        require(w.digest(ids)==PLAN[t],"Unpinned W2 frame")
    require(len(counts)==4439 and all(len(x)==4 for x in counts.values()),"Changed sensor set")
    path = folder("g08",h)+"/staging/w2.orc"
    sha = write_orc(path,pa.Table.from_pylist(rows))
    doc = dict(source="G08",stream=STREAM,utc=[h,h+60],madrid=local(h).isoformat(),
               raw=fingerprint(h),snapshot=SNAP,catalog=CAT["id"],metadata=CAT["version"],
               version=2,frames=[PLAN[t] for t in range(h,h+60,15)],rows=len(rows),
               sensors=w.digest(sorted(map(int,counts))),coverage=w.digest(counts),file=path,sha256=sha)
    return publish("g08",h,doc,"_G08_RECEIPT")


def run():
    ends = {int(p):n for p,n in previous("00-replay")["ends"].items()}
    with owner("g08"),closing(sqlite3.connect(STATE/"g08.sqlite")) as db:
        db.executescript("""
        PRAGMA journal_mode=WAL;
        PRAGMA synchronous=FULL;
        CREATE TABLE IF NOT EXISTS offsets(p PRIMARY KEY,n);
        INSERT OR IGNORE INTO offsets VALUES(0,0),(1,0),(2,0);
        CREATE TABLE IF NOT EXISTS pending(t,sid,eid,p,off,body,PRIMARY KEY(t,sid),UNIQUE(p,off));
        CREATE TABLE IF NOT EXISTS hours(h PRIMARY KEY,deadline,status,receipt);
        """)
        with db:
            db.executemany("INSERT OR IGNORE INTO hours VALUES(?,?,'waiting',NULL)",
                           [(h,time.time()+1800+i*3600) for i,h in enumerate(HOURS)])
        first = sys.argv[1:]==["--pause"]
        cuts = receive(db,ends,4500 if first else sum(ends.values()))
        result = {}
        for h,deadline,status,receipt in db.execute("SELECT * FROM hours ORDER BY h").fetchall():
            sizes = [db.execute("SELECT count(*) FROM pending WHERE t=?",(t,)).fetchone()[0]
                     for t in range(h,h+60,15)]
            if status=="waiting":
                status = classify(sizes,deadline,time.time())
                if status=="stored":
                    try:
                        receipt = release(db,h)
                    except ValueError:
                        with db:
                            db.execute("UPDATE hours SET status='quarantined' WHERE h=?",(h,))
                        raise
                with db:
                    db.execute("UPDATE hours SET status=?,receipt=? WHERE h=?",(status,receipt,h))
            result[h] = dict(status=status,slots=sizes,receipt=receipt,deadlines=deadlines(deadline))
        if cuts!=ends:
            require(not any(r["receipt"] for r in result.values()),"Premature release")
            passed("01-wait",cuts=cuts,hours=result)
        else:
            require(all(r["receipt"] for r in result.values()) and classify([4439]*3+[0],10,2710)=="quarantined"
                    and classify([4439]*3+[0],11,2710)=="waiting","Incomplete release or deadline")
            passed("01-g08",cuts=cuts,hours=result,deadline_test=True)


if __name__=="__main__":
    run()
