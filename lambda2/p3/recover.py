"""Replay the durable G03 cut through the policy path and check G04 and MySQL after restart."""
from contextlib import closing
import json
import time
import numpy as np
from confluent_kafka import Consumer, TopicPartition
from M11 import store
from M13.events import encode
from lambda2.p2.schema import connect
from . import policy, sink, engine, ring, stream, transport as bus
from .common import base, STATE, PREFIX, require, passed, owner, previous


def source():
    """Read an exact, already committed cut without subscribing or committing any offsets."""
    expected = {int(k):v for k,v in previous("02-kafka")["positions"].items()}
    with closing(Consumer({"bootstrap.servers":bus.k.BOOTSTRAP,"group.id":PREFIX+"inspect",
                           "enable.auto.commit":False,"enable.auto.offset.store":False,
                           "auto.offset.reset":"error","allow.auto.create.topics":False})) as c:
        parts = [TopicPartition(bus.CLEAN,p,0) for p in expected]
        require(all(c.get_watermark_offsets(tp,timeout=5)==(0,expected[tp.partition]) for tp in parts),
                "Kafka cut is no longer available")
        c.assign(parts)
        seen = dict.fromkeys(expected,0)
        deadline = time.monotonic()+45
        while seen!=expected:
            require(time.monotonic()<deadline,"Incomplete Kafka history")
            for m in c.consume(2000,timeout=1):
                p = m.partition()
                require(not m.error() and m.offset()==seen[p] and seen[p]<expected[p],"Gap in Clean")
                seen[p]+=1
                doc = json.loads(m.value())
                require(m.key()==str(doc["sensor_id"]).encode(),"Key mismatch")
                if doc["interval_min"]==1:
                    require(doc["stream_id"]==bus.STREAM,"Unexpected source")
                    yield doc,p,m.offset()


def verify():
    previous("05-policy")
    path = STATE/("restored-"+str(time.time_ns())+".sqlite")
    store.initialize(path)
    with closing(store.connect(path)) as db:
        policy.init(db)
        policy.configure(db,bus.STREAM,bus.T,bus.T,bus.IDS,policy.Rules(partition_clock=True))
        for doc,p,offset in source():
            policy.accept(db,doc,p,offset,bus.T)
        require(policy.advance(db,bus.STREAM,bus.T)==bus.T+89,"Wrong event-time cut")
    # Reopen from the persisted window, then close only after the explicit replay end.
    with closing(store.connect(path)) as db,closing(base.ro(engine.LIVE)) as live,closing(base.ro(stream.PATH)) as g04:
        policy.advance(db,bus.STREAM,bus.T+90,bus.T+90)
        n = 0
        for t,body in db.execute("SELECT t,body FROM outbox ORDER BY t"):
            old = live.execute("SELECT body FROM outbox WHERE stream=? AND t=? AND delivered=1",(bus.STREAM,t)).fetchone()
            require(old and np.array_equal(ring.unpack(body)[1],ring.unpack(old[0])[1]),"W1 policy drift")
            n+=1
        q = 0
        for t,body in db.execute("SELECT t,body FROM closed"):
            for doc in json.loads(body)["data"]:
                key = bus.STREAM,t,doc["sensor_id"]
                old = g04.execute("SELECT body FROM outgoing WHERE stream=? AND start=? AND sid=? AND done=1",key).fetchone()
                require(old and old[0]==encode(doc),"W2 policy drift")
                q+=1
        require((n,q)==(90,72),"Incomplete policy replay")
    with connect("read") as con:
        total = 0
        for dbpath in (engine.HIST,engine.LIVE):
            with closing(base.ro(dbpath)) as db:
                require(db.execute("PRAGMA quick_check").fetchone()[0]=="ok","SQLite health")
                for name,t,body,done in db.execute("SELECT stream,t,body,delivered FROM outbox"):
                    require(done and sink.read(con,name,t)==body,"W1 readback failed")
                    total+=1
        require(total==270,"Expected 270 published minutes")
    passed("05-recovery",mysql_minutes=total,policy_w1=n,policy_w2=q,automatic=89,explicit=1,
           snapshot=path.name)


if __name__=="__main__":
    with owner("recover"):
        verify()
