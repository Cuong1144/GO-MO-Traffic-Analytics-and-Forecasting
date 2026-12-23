"""Finite, single-owner Kafka runs on per-trial topics, never on a V1 route."""
from contextlib import closing
from datetime import timedelta
import json
import os
import subprocess
import sys
import time

from confluent_kafka import Consumer, TopicPartition
from M11 import store
from M12 import admin, clients as k
from M13 import events as e
from M14 import worker
from M17 import state
from .common import STATE, PREFIX, OUT, RUN, owner, passed, require, save

RAW,CLEAN,DLQ,W2 = (PREFIX+t for t in (k.RAW,k.CLEAN,k.DLQ,k.QUARTER))
IDS = json.loads(open("M00/g01-sensors.json").read())
START = e.instant("2022-01-10T09:00:00Z")
T = int(START.timestamp())//60
STREAM = "sim_"+RUN
HISTORY = "history_"+RUN
PATH = STATE/"G02.sqlite"


def route(group):
    r = k.GROUPS[group] if group!="G08" else k.Route("p3","gomo-hourly",k.QUARTER)
    return k.Route("p3",PREFIX+r.group_id,PREFIX+r.topic)


def send(topic, pairs):
    require(topic in (RAW,W2),"Wrong producer")
    writer = k.producer()
    errors = []
    def ack(err,msg):
        if err:
            errors.append(str(err))
    for key,body in pairs:
        writer.produce(topic,key=key,value=body,on_delivery=ack)
        writer.poll(0)
    require(not writer.flush(35) and not errors,errors)


def consume(group,handle):
    r = route(group)
    client = Consumer({"bootstrap.servers":k.BOOTSTRAP,"group.id":r.group_id,
        "enable.auto.commit":False,"enable.auto.offset.store":False,"auto.offset.reset":"earliest",
        "session.timeout.ms":10000,"heartbeat.interval.ms":2000,"allow.auto.create.topics":False,
        "partition.assignment.strategy":"range","group.protocol":"classic"})
    client.subscribe([r.topic])
    try:
        deadline = time.monotonic()+75
        pending = []
        targets = None
        while time.monotonic()<deadline:
            records = client.consume(4000,timeout=.6)
            assigned = client.assignment()
            if not assigned and not records:
                continue
            require({tp.partition for tp in assigned}=={0,1,2},"P3 requires all partitions")
            if targets is None:
                bounds = {tp.partition:client.get_watermark_offsets(tp,timeout=5) for tp in assigned}
                targets = {p:h for p,(lo,h) in bounds.items()}
                current = {tp.partition:max(tp.offset,0) for tp in client.committed(assigned,timeout=5)}
                require(all(lo==0 and current[p]<=h for p,(lo,h) in bounds.items()),"Retention gap")
            for m in records:
                p = m.partition()
                require(not m.error() and m.topic()==r.topic and m.offset()==current[p],"Delivery gap")
                current[p]+=1
                pending.append(m)
            if targets==current:
                handle(pending,targets)
                result = client.commit(offsets=[TopicPartition(r.topic,p,n) for p,n in targets.items()],
                                       asynchronous=False)
                require(len(result)==3 and not any(tp.error for tp in result),"Broker commit")
                return targets
        raise TimeoutError(group)
    finally:
        client.close()


def raw_events():
    rows = list(e.simulation(IDS,START,90,RUN))
    rows.extend(rows[:12])
    rows.append(e.event("sim",RUN,IDS[0],START,1,[99999,10,2],"N","0"))
    for i in range(4):
        rows.append(e.event("history",RUN,IDS[i],START+timedelta(minutes=15*i),15,[21,33,42],
                            ["N","N","E","N"][i],["0","010","0",None][i]))
    for item in rows:
        yield str(item["sensor_id"]).encode(), e.encode(dict(item,ingested_at=START.isoformat()))


def g02(crash):
    with owner("G02"):
        store.initialize(PATH)
        with closing(store.connect(PATH)) as db:
            worker.initialize(db)
            def ingest(messages,targets):
                worker.ingest(db,"G02",messages,None)
                require(state.positions(db,"G02")==targets,"Missing local cut")
                if crash:
                    os._exit(91)
                worker.flush(db,"G02",k.producer(),PREFIX)
            return consume("G02",ingest)


def probe():
    client = admin.connect()
    topics = {PREFIX+t:k.TOPICS[t] for t in (k.RAW,k.CLEAN,k.DLQ,k.QUARTER)}
    if not (STATE/"topics").exists():
        require(not set(topics).intersection(client.list_topics(timeout=5).topics),"Foreign trial")
        admin.create_topics(client,topics)
        (STATE/"topics").write_text(PREFIX)
    admin.check_topics(client,topics)
    # Refresh metadata after the KRaft controller elects the new partition leaders.
    client = admin.connect()
    def count(topic):
        for attempt in range(10):
            try:
                return sum(admin.end_offsets(client,[topic]).values())
            except admin.KafkaException as exc:
                if attempt==9 or exc.args[0].code()!=admin.KafkaError.NOT_LEADER_FOR_PARTITION:
                    raise
                time.sleep(1)
    rows = list(raw_events())
    if not count(RAW):
        send(RAW,rows)
    require(count(RAW)==len(rows),"Unexpected Raw cut")
    if not (OUT/"crash.json").exists():
        result = subprocess.run([sys.executable,"-B","-m","lambda2.p3.transport","crash"],timeout=100)
        require(result.returncode==91,"G02 fault not injected")
        offsets = admin.offsets(client,route("G02"))
        with closing(store.connect(PATH)) as db:
            require(not any(offsets.values()) and sum(state.positions(db,"G02").values())==len(rows)
                    and db.execute("SELECT count(*) FROM m14_queue").fetchone()[0]==1085,"Unsafe restart")
            save("crash",dict(local=state.positions(db,"G02"),broker=offsets,outbox=1085))
    started = time.monotonic()
    committed = g02(False)
    elapsed = time.monotonic()-started
    require(count(CLEAN)==1084 and count(DLQ)==1 and admin.offsets(client,route("G02"))==committed,"G02 counts")
    with closing(Consumer({"bootstrap.servers":k.BOOTSTRAP,"group.id":PREFIX+"check",
                          "enable.auto.commit":False})) as c:
        c.assign([TopicPartition(DLQ,p,0) for p in range(3)])
        msg = c.poll(10)
        require(msg and not msg.error() and json.loads(msg.value())["reason"]=="conflicting_measurement","Wrong DLQ")
    passed("01-transport",raw=len(rows),clean=count(CLEAN),duplicates=12,conflicts=1,
           committed=committed,seconds_to_commit=elapsed,group=route("G02").group_id,topic=RAW)


if __name__=="__main__":
    if sys.argv[1:]==["crash"]:
        g02(True)
    else:
        with owner("transport"):
            probe()
