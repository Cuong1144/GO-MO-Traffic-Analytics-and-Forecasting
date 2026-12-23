"""Bounded G04 with durable outbox. G05 and G08 consume W2 on distinct trial groups."""
from contextlib import closing
from itertools import groupby
import json

from M11 import store
from M13.events import encode
from M17 import state
from . import contract as w, transport as bus
from .common import STATE, base, require, owner, previous, passed

PATH = STATE/"G04.sqlite"


def init(db):
    db.executescript("""
      CREATE TABLE IF NOT EXISTS observations(stream,t,sid,step,eid,body,
        PRIMARY KEY(stream,t,sid)) WITHOUT ROWID;
      CREATE TABLE IF NOT EXISTS outgoing(stream,start,sid,version,body,done DEFAULT 0,
        PRIMARY KEY(stream,start,sid)) WITHOUT ROWID;
      CREATE TABLE IF NOT EXISTS receipts(branch,stream,start,sid,version,body,
        PRIMARY KEY(branch,stream,start,sid)) WITHOUT ROWID;
      CREATE TABLE IF NOT EXISTS offsets(branch,p,n,PRIMARY KEY(branch,p));
    """)


def persist(db,branch,positions):
    for p,n in positions.items():
        db.execute("""INSERT INTO offsets VALUES(?,?,?) ON CONFLICT(branch,p) DO UPDATE SET n=excluded.n
                      WHERE excluded.n>=n""",(branch,p,n))
        require(db.execute("SELECT changes()").fetchone()[0]==1,"Cursor moved backwards")


def stage(db,records,positions):
    with db:
        db.execute("BEGIN IMMEDIATE")
        for m in records:
            r = json.loads(m.value())
            stream,sid,t = r["stream_id"],r["sensor_id"],w.slot(r)
            require(m.key()==str(sid).encode() and r["clean_version"]==1,"Unexpected G04 input")
            identity = stream,t,sid
            db.execute("INSERT OR IGNORE INTO observations VALUES(?,?,?,?,?,?)",
                       (*identity,r["interval_min"],r["event_id"],m.value()))
            require(db.execute("SELECT eid FROM observations WHERE stream=? AND t=? AND sid=?",identity
                    ).fetchone()[0]==r["event_id"],"Conflicting Clean")
            state.record(db,"G04",m.partition(),m.offset(),r)
        cuts = db.execute("SELECT stream,min(step),max(step),min(t),max(t) FROM observations GROUP BY stream").fetchall()
        for stream,step,other,first,last in cuts:
            require(step==other and (last+step)%15==0,"Need an aligned, finished replay")
            for start in range(first-first%15,last+step,15):
                rows = db.execute("""SELECT sid,body FROM observations WHERE stream=? AND t>=? AND t<?
                                     ORDER BY sid,t""",(stream,start,start+15))
                versions = []
                for sid,group in groupby(rows,lambda r:r[0]):
                    doc = w.build(stream,sid,start,step,[json.loads(r[1]) for r in group])
                    versions.append(doc["event_id"])
                    db.execute("INSERT OR IGNORE INTO outgoing(stream,start,sid,version,body) VALUES(?,?,?,?,?)",
                               (stream,start,sid,doc["event_id"],encode(doc)))
                    require(db.execute("SELECT version FROM outgoing WHERE stream=? AND start=? AND sid=?",
                                       (stream,start,sid)).fetchone()[0]==doc["event_id"],"Changed published W2")
                state.finish(db,"G04",stream,start*60,w.digest(versions))
        persist(db,"G04",positions)
    while True:
        batch = db.execute("SELECT stream,start,sid,body FROM outgoing WHERE done=0 ORDER BY stream,start,sid LIMIT 500").fetchall()
        if not batch:
            return
        bus.send(bus.W2,((str(sid).encode(),body) for stream,t,sid,body in batch))
        with db:
            db.executemany("UPDATE outgoing SET done=1 WHERE stream=? AND start=? AND sid=?",[tuple(r[:3]) for r in batch])


def receive(db,group,records,positions):
    decode = {"G05":w.g05,"G08":w.g08}[group]
    with db:
        db.execute("BEGIN IMMEDIATE")
        for m in records:
            item = decode(m.value(),m.key())
            key = group,item["stream_id"],w.slot(item),item["sensor_id"]
            db.execute("INSERT OR IGNORE INTO receipts VALUES(?,?,?,?,?,?)",(*key,item["event_id"],encode(item)))
            require(db.execute("SELECT version FROM receipts WHERE branch=? AND stream=? AND start=? AND sid=?",
                               key).fetchone()[0]==item["event_id"],"Conflicting W2")
        persist(db,group,positions)


def run():
    previous("03-contract")
    client = bus.admin.connect()
    store.initialize(PATH)
    groups = {}
    with closing(store.connect(PATH)) as db:
        init(db)
        for group in ("G04","G05","G08"):
            with owner(group):
                def handle(records,targets):
                    if group=="G04":
                        stage(db,records,targets)
                    else:
                        receive(db,group,records,targets)
                targets = bus.consume(group,handle)
                require(bus.admin.offsets(client,bus.route(group))==targets,"Unconfirmed positions")
                groups[group]=targets
        rows = db.execute("SELECT stream,start,sid,body FROM outgoing WHERE done=1 ORDER BY stream,start,sid").fetchall()
        require(len(rows)==76,"W2 count")
        for stream,t,sid,body in rows:
            expected = json.loads(body)
            received = dict(db.execute("SELECT branch,body FROM receipts WHERE stream=? AND start=? AND sid=?",
                                       (stream,t,sid)))
            require(received=={"G05":encode(w.legacy(expected)),"G08":body},"Decoder result")
        flag_rows = [json.loads(r[3]) for r in rows if r[0]==bus.HISTORY]
        require(len(flag_rows)==4 and all(r["expected"]==r["received"]==1 for r in flag_rows)
                and [r["traffic_intensity"] for r in flag_rows]==[21,21,None,None]
                and flag_rows[1]["sensor_occupancy"] is None,"15m quality lost")
        passed("04-wire",groups=groups,minutes=90,quarters=6,w2=len(rows),direct=len(flag_rows),
               g05=len(rows),g08=len(rows),topic=bus.W2,legacy_topic=bus.k.GROUPS["G05"].topic)


if __name__=="__main__":
    with owner("wire"):
        run()
