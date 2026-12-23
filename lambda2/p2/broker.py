"""Compare P2 deliveries, broker keys, journal, receipts and HDFS bytes without joining G01."""
from contextlib import closing
import json
import re
import time

from confluent_kafka import Consumer, TopicPartition
from lambda2.routing import DB, STATUS, TOPICS, HDFS
from .common import OUT, files, get, guard, passed, previous, require, ro, sha


def verify():
    guard()
    previous("05-api")
    topic = TOPICS["RAW"]
    deadline = time.monotonic()+90
    while True:
        report = json.loads(STATUS.read_bytes())
        parts = [r for r in report["partitions"] if r["branch"]=="G01"]
        if (report.get("groups",{}).get("G01")=="ready" and time.time()*1000-report["at_ms"]<15000
                and len(parts)==3 and all(r["lag"]==0 and r["end"]==r["committed"]==r["local_next"]
                                          for r in parts)):
            break
        require(time.monotonic()<deadline,"G01 lag or stale M17")
        time.sleep(1)
    tests = {}
    for path in sorted(OUT.glob("p2_*.log")):
        receipt, = [json.loads(s) for s in path.read_text().splitlines() if s.startswith("{")]
        require(receipt["topic"]==topic and receipt["acknowledged"]==384,"Unexpected delivery")
        tests[receipt["stream_id"]] = receipt
    require(tests,"No probe")
    expect = {}
    chunks = 0
    with closing(ro(DB["G01"])) as db:
        require(not db.execute("SELECT 1 FROM handed").fetchone(),"Unexpected handoff")
        for stream,delivery in tests.items():
            require(re.fullmatch("sim_p2_[0-9]+",stream),"Unexpected stream")
            path = HDFS+"/raw/stream="+stream+"/year=2022/month=01/day=10/hour=10"
            entries = {f["pathSuffix"] for f in files(path)}
            require(not any("READY" in f or "OWNER" in f for f in entries),"Unexpected marker")
            data = {}
            for name in entries:
                if not re.fullmatch("_p[0-2]-[0-9]+-[0-9]+[.]json",name):
                    continue
                meta = json.loads(get(path+"/"+name))
                content = get(path+"/"+name[1:]+"l")
                require(sha(content)==meta["sha256"],name)
                chunks+=1
                for off,row in zip(meta["offsets"],content.splitlines(),strict=True):
                    key = (meta["partition"],off)
                    require(key not in data and key not in expect,"Repeated offset")
                    data[key]=row
            logged = {(p,o):body for p,o,body in db.execute(
                "SELECT p,off,raw FROM journal WHERE stream=? AND archived=1",(stream,))}
            sent = {(int(p),off) for p,n in delivery["next_offsets"].items()
                    for off in range(n-delivery["partitions"][p],n)}
            require(data==logged and set(data)==sent and len(data)==384,"Receipt mismatch")
            expect.update(data)
    starts = [TopicPartition(topic,p,min(o for k,o in expect if k==p)) for p in range(3)]
    with closing(Consumer({"bootstrap.servers":"127.0.0.1:9092","group.id":"gomo-v2-p2-inspect",
                          "enable.auto.commit":False,"enable.auto.offset.store":False,"auto.offset.reset":"error"})) as c:
        c.assign(starts)
        deadline = time.monotonic()+30
        while expect:
            require(time.monotonic()<deadline,"Missing broker data")
            for msg in c.consume(500,timeout=1):
                require(not msg.error(),msg.error())
                k = (msg.partition(),msg.offset())
                if k in expect:
                    body = expect.pop(k)
                    require(msg.value()==body and msg.key()==str(json.loads(body)["sensor_id"]).encode(),
                            "Kafka payload or key mismatch")
    passed("broker-raw",streams=list(tests),records=384*len(tests),chunks=chunks,different=0,
           handoffs=0,committed={r["partition"]:r["committed"] for r in parts})


if __name__=="__main__":
    verify()
