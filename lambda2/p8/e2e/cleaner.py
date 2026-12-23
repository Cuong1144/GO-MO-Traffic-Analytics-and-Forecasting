"""Transport real clean events through G02 -> G03 and G04 on the private cluster."""
from contextlib import closing
from hashlib import sha256
import json
import sqlite3
from confluent_kafka import Consumer,Producer,TopicPartition
from M14.clean import clean
from M13.events import encode
from lambda2.p8.transport import HOST
from .common import (STREAM,START,WORK,OUT,N,prior,guard,check,done,require)
from .live import running,ROUTES,NAME,commit


def batches(branch,cuts):
    route = ROUTES[branch]
    c = Consumer({"bootstrap.servers":HOST,"group.id":route.group_id,
                  "enable.auto.commit":False,"enable.auto.offset.store":False,
                  "allow.auto.create.topics":False,"max.poll.interval.ms":600000})
    try:
        tp = [TopicPartition(route.topic,p,0) for p in range(3)]
        require([c.get_watermark_offsets(t,timeout=10) for t in tp]==[(0,n) for n in cuts],"Watermarks")
        require(all(t.offset==0 for t in c.committed(tp,timeout=10)),"Group already advanced")
        c.assign(tp)
        positions = [0]*3
        while positions!=cuts:
            guard()
            data = c.consume(10000,timeout=3)
            require(data,"Stalled")
            for m in data:
                p = m.partition()
                require(not m.error() and positions[p]==m.offset()<cuts[p],"Gap")
                positions[p]+=1
            yield data,positions
            commit(c,branch,positions)
            if sum(positions)%200000==0:
                print(branch,sum(positions))
    finally:
        c.close()


def publish(cuts):
    writer = Producer({"bootstrap.servers":HOST,"acks":"all","enable.idempotence":True,
                       "compression.type":"lz4","message.timeout.ms":30000})
    ack = [0]*3
    ids = set(prior("axis")["ids"])
    errors = []
    hashes = [sha256() for _ in cuts]
    def callback(err,msg):
        p = msg.partition()
        if err or msg.offset()!=ack[p]:
            errors.append(str(err or "offset"))
        else:
            ack[p]+=1
    for batch,positions in batches("G02",cuts):
        for msg in batch:
            doc = clean(json.loads(msg.value()),msg.key(),ids)
            require(doc["stream_id"]==STREAM,"Wrong stream")
            payload = encode(doc)
            p = msg.partition()
            hashes[p].update(payload+b"\n")
            writer.poll(0)
            writer.produce(NAME["clean"],key=msg.key(),value=payload,partition=p,on_delivery=callback)
        require(not writer.flush(35) and not errors and ack==positions,"G02 delivery")
    done("g02",offsets=ack,sha=[h.hexdigest() for h in hashes])


def consume(branch,db,cuts):
    expected = prior("g02")["sha"]
    hashes = [sha256() for _ in cuts]
    for batch,positions in batches(branch,cuts):
        rows = []
        for msg in batch:
            p,body = msg.partition(),msg.value()
            hashes[p].update(body+b"\n")
            if branch=="G03":
                d = json.loads(body)
                require(d["stream_id"]==STREAM and msg.key()==str(d["sensor_id"]).encode(),"G03 key")
                rows.append((d["event_time"],d["sensor_id"],p,msg.offset(),body))
        with db:
            if rows:
                db.executemany("INSERT INTO clean VALUES(?,?,?,?,?)",rows)
            else:
                # G04 may reference the G03 inbox only if every byte and position matches.
                for p in range(3):
                    r = db.execute("SELECT sha FROM cuts WHERE branch='G03' AND p=? AND n=?",(p,positions[p])).fetchone()
                    if r:
                        require(r[0]==hashes[p].hexdigest(),"G04 prefix drift")
            db.executemany("INSERT OR REPLACE INTO cuts VALUES(?,?,?,?)",
                [(branch,p,n,hashes[p].hexdigest()) for p,n in enumerate(positions)])
            if positions==cuts:
                require([h.hexdigest() for h in hashes]==expected,"Different clean payloads")
    return [h.hexdigest() for h in hashes]


def run():
    check()
    prior("03-g01")
    cuts = prior("02-raw")["offsets"]
    with running():
        if not (OUT/"g02.json").exists():
            publish(cuts)
        with closing(sqlite3.connect(WORK/"clean.sqlite")) as db:
            db.executescript("""PRAGMA journal_mode=WAL;
                 PRAGMA cache_size=-98304;
                 CREATE TABLE clean(event,sid,p,off,body,PRIMARY KEY(event,sid)) WITHOUT ROWID;
                 CREATE TABLE cuts(branch,p,n,sha,PRIMARY KEY(branch,p,n));""")
            hashes = {g:consume(g,db,cuts) for g in ("G03","G04")}
            require(hashes["G03"]==hashes["G04"] and db.execute("SELECT count(*) FROM clean").fetchone()[0]==N*180,
                    "Fan-out")
    done("g034",sha=hashes,offsets=cuts)


if __name__=="__main__":
    run()
