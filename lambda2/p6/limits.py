"""T08 on a fresh Kafka topic and two Madrid minutes, without changing broker defaults."""
from contextlib import closing
from datetime import datetime
import json
import time
import numpy as np
from confluent_kafka import Consumer,TopicPartition
from confluent_kafka.admin import NewTopic,ConfigResource,ResourceType
from M09.common import MADRID
from M11 import store
from M12 import admin,clients
from M13.events import encode
from M14.windows import timestamp
from M17 import state,monitor
from lambda2.p3 import ring
from .common import STATE,RUN,STREAM,base,require,owner,passed,digest

def midnight():
    path = STATE/"midnight.sqlite"
    require(not path.exists(),"Fresh test only")
    store.initialize(path)
    start = int(datetime(2022,1,8,23,59,tzinfo=MADRID).timestamp())//60
    with closing(base.ro(base.STATE.parent/"p6/fast.sqlite")) as ref:
        records = list(ref.execute("SELECT body FROM outbox ORDER BY t LIMIT 2"))
    days = []
    for i,(body,) in enumerate(records):
        meta,frames = ring.unpack(body)
        ids = meta["ids"]
        frame = frames[0]
        t = start+i
        day = ring.day(t)
        days.append(day)
        samples = [(sid,*[int(r[k]) if r[k+1] else None for k in (1,3,5)])
                   for sid,r in zip(ids,frame[:-1],strict=True)]
        doc = dict(stream=STREAM,event=timestamp(t).isoformat(),day_madrid=day,source="kafka",
                   marker="midnight-"+str(i),checksum=digest(encode(samples)),
                   quality=dict(expected_sensors=4439,received_sensors=4439))
        with closing(store.connect(path)) as db:
            ring.init(db)
            reader = ring.Ring(db,STREAM,ids)
            with db:
                db.execute("BEGIN IMMEDIATE")
                data = reader.advance(db,t,frame,meta["offsets"])
            require(store.apply_minute(db,doc,samples)==i+1 and store.apply_minute(db,doc,samples) is None,
                    "Midnight duplicate")
            rows = list(db.execute("SELECT sid,"+store.TOTAL_COLUMNS+" FROM observed_total WHERE day=? ORDER BY sid",
                                   (day,)))
            require([x[0] for x in rows]==[-1]+ids and
                    np.array_equal(np.array([tuple(x)[1:] for x in rows[1:]+rows[:1]]),data[-1])
                    and np.array_equal(frame,data[-1]),"Wrong day totals")
            require(np.array_equal(data[1],frames[1]),"Rolling 5m reset at midnight")
            require(len(ids)==4439 and db.execute("SELECT count(*) FROM outbox").fetchone()[0]==i+1,"Gap")
    require(days==["2022-01-08","2022-01-09"],"No date change")
    passed("midnight",days=days,keys=8878,duplicates=0,restored=True,rolling_preserved=True)


def retention():
    name = "gomo.v2."+RUN+".expiry"
    group = name+"-reader"
    ttl = 60000
    a = admin.connect()
    require(name not in a.list_topics(timeout=5).topics,"Existing topic")
    cfg = dict(clients.TOPICS[clients.RAW].config(),**{"retention.ms":str(ttl)})
    a.create_topics([NewTopic(name,3,1,config=cfg)])[name].result(timeout=20)
    config = next(iter(a.describe_configs([ConfigResource(ResourceType.TOPIC,name)]).values())).result()
    require(config["retention.ms"].value==str(ttl) and
            config["message.timestamp.type"].value=="LogAppendTime","Topic clock")
    producer = clients.producer()
    for p in range(3):
        for i in range(2):
            producer.produce(name,partition=p,value=encode([p,i]))
    require(not producer.flush(20),"Kafka delivery")
    opts = {"bootstrap.servers":clients.BOOTSTRAP,"group.id":group,"enable.auto.commit":False,
            "enable.auto.offset.store":False,"allow.auto.create.topics":False,"auto.offset.reset":"error"}
    with closing(Consumer(opts)) as client,closing(store.connect(":memory:")) as db:
        db.executescript(state.SCHEMA)
        partitions = [TopicPartition(name,p,0) for p in range(3)]
        client.assign(partitions)
        high = {p:client.get_watermark_offsets(tp,timeout=5) for p,tp in enumerate(partitions)}
        require(list(high.values())==[(0,2)]*3,"Kafka limits")
        pending = [dict(topic=name,partition=p,lag=2,cursor=0,begin=0,end=2,committed=0,
                        retention_ms=ttl,retention_bytes=int(cfg["retention.bytes"])) for p in range(3)]
        stamps = monitor.oldest(pending)
        require(len(stamps)==3,"Missing oldest messages")
        wait = max(stamps.values())+int(.82*ttl)-state.now()
        if wait>0:
            time.sleep(wait/1000)
        pending_age = [state.now()-stamps[name,p,0] for p in range(3)]
        require(max(pending_age)<ttl and all("retention_time" in monitor.risk(r,age,0,.8)
                for r,age in zip(pending,pending_age)),"No early warning")
        # Inject a lost lower bound only into the guard. Never delete broker data.
        try:
            state.guard(db,"G06",client,partitions,{**high,1:(1,2)})
        except RuntimeError as exc:
            require("retention gap p=1" in str(exc),"Wrong block")
        else:
            raise ValueError("Skipped a gap")
        state.guard(db,"G06",client,partitions,high)
        seen = set()
        for _ in range(6):
            msg = client.poll(3)
            require(msg and not msg.error() and json.loads(msg.value())==[msg.partition(),msg.offset()],"Message drift")
            seen.add((msg.partition(),msg.offset()))
            with db:
                state.record(db,"G06",msg.partition(),msg.offset(),{})
        require(len(seen)==6 and state.positions(db,"G06")==dict.fromkeys(range(3),2),"Missing messages")
        client.commit(offsets=[TopicPartition(name,p,2) for p in range(3)],asynchronous=False)
        state.guard(db,"G06",client,partitions)
        require(all(tp.offset==2 for tp in client.committed(partitions,timeout=5)),"Commit drift")
        age = state.now()-min(stamps.values())
        require(age<ttl,"Missed retention")
    passed("retention",topic=name,ttl_ms=ttl,ages_ms=pending_age,committed_age_ms=age,
           lag=0,committed=[2]*3,injected_gap_blocked=True)


if __name__=="__main__":
    require(RUN.startswith("p6d"),"Private trial required")
    with owner("limits"):
        midnight()
        retention()
