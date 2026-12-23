"""Fresh M13 traffic through private Kafka to a durable, scoped G01 archive."""
from contextlib import closing
from datetime import datetime,timezone
from time import monotonic
from unittest.mock import patch
from confluent_kafka import Consumer,Producer,TopicPartition
from confluent_kafka.admin import NewTopic
from M11 import store
from M12.clients import TOPICS,RAW
from M13 import producer
from M13.events import simulation
from M16 import raw
from lambda2.p8.transport import broker,HOST as ENDPOINT
from .common import (WORK,OUT,ROOT,TAG,STREAM,START,N,p4,require,save,done,check,
                     guard,services,read,base,digest,encoded)


def main(shared_trial=False):
    if shared_trial:
        from .live import running,commit
        from .common import prior
        check()
        ids = prior("axis")["ids"]
        context = running()
    else:
        WORK.mkdir()
        guard()
        save("baseline",status="PASS",services=services(),root=ROOT)
        ids = sorted(map(int,p4.predictor().sensor_ids))
        require(len(set(ids))==len(ids)==N and 1001 in ids,"Model axis")
        save("axis",status="PASS",ids=ids,checkpoint=p4.CHECKPOINT)
        context = broker(WORK,guard)
    path = WORK/"raw.sqlite"
    store.initialize(path)
    topic = "gomo."+TAG+".raw"
    t0 = monotonic()
    with context as (admin,folder,cluster):
        if not shared_trial:
            admin.create_topics([NewTopic(topic,3,1,config=TOPICS[RAW].config())])[topic].result(timeout=15)
        else:
            require(not (OUT/"01-m13.json").exists(),"Raw already sent")
            (WORK/"raw.sqlite.ready").touch()
        def events():
            from .common import HOST
            if "feed" in HOST:
                from lambda2.p8.resident.feed import STATE,checksum,observations
                path=STATE/"inbox"/f"{START}.jsonl.gz"
                require(not path.is_symlink() and checksum(path)==HOST["feed"]["sha"],"Input drift")
                rows=observations(path,ids,START,TAG)
            else:
                rows=simulation(ids,datetime.fromtimestamp(START*60,timezone.utc),180,TAG)
            for i,item in enumerate(rows):
                if i%(N*15)==0:
                    guard()
                    print("M13 minute",i//N,flush=True)
                yield item
            if "feed" in HOST:
                require(checksum(path)==HOST["feed"]["sha"],"Input changed")
        def writer():
            return Producer({"bootstrap.servers":ENDPOINT,"enable.idempotence":True,"acks":"all",
                             "partitioner":"murmur2_random","message.timeout.ms":30000})
        if STREAM.startswith("sensor_"):
            from lambda2.p8.resident.feed import publish_file
            report=publish_file(events(),writer(),topic,
                lambda item,n:producer.snapshot(WORK/"preview.json",item,n),N)
        else:
            with patch.object(producer,"producer",writer):
                report = producer.publish(events(),preview=WORK/"preview.json",topic=topic)
        preview = read(WORK/"preview.json")
        require(report["acknowledged"]==preview["acknowledged"]==N*180 and
                report["stream_id"]==STREAM and len(report["partitions"])==3,"M13 delivery")
        done("01-m13",cluster=cluster,report=report,elapsed=monotonic()-t0)
        c = Consumer({"bootstrap.servers":ENDPOINT,"group.id":TAG+"-G01" if shared_trial else TAG,"enable.auto.commit":False,
                      "enable.auto.offset.store":False,"allow.auto.create.topics":False})
        offsets = [0,0,0]
        tp = [TopicPartition(topic,i,0) for i in range(3)]
        try:
            ends = [c.get_watermark_offsets(t,timeout=10) for t in tp]
            require(ends==[(0,report["next_offsets"][i]) for i in range(3)],"Kafka bounds")
            c.assign(tp)
            with closing(store.connect(path)) as db:
                raw.initialize(db)
                db.execute("PRAGMA cache_size=-98304")
                db.execute("PRAGMA wal_autocheckpoint=8192")
                while sum(offsets)<N*180:
                    guard()
                    batch = c.consume(8000,timeout=2)
                    require(batch,"Kafka stalled")
                    with db:
                        for msg in batch:
                            p = msg.partition()
                            require(not msg.error() and msg.offset()==offsets[p],"Kafka gap")
                            raw.stage(db,p,msg.offset(),msg.value())
                            offsets[p]+=1
                    if shared_trial and (sum(offsets)%40000==0 or sum(offsets)==N*180):
                        commit(c,"G01",offsets)
                    if sum(offsets)%80000==0:
                        print("journal",sum(offsets),flush=True)
                require(offsets==[x[1] for x in ends] and db.execute(
                    "SELECT count(*) FROM journal WHERE stream=?",(STREAM,)).fetchone()[0]==N*180,"Raw size")
                db.execute("CREATE INDEX minute_index ON journal(hour,minute,sid)")
                db.commit()
        finally:
            c.close()
        del admin
    done("02-raw",offsets=offsets,seconds=monotonic()-t0,broker_closed=not shared_trial)
    archive()


def archive():
    path = WORK/"raw.sqlite"
    with closing(store.connect(path)) as db:
        raw.archive_pending(db,ROOT+"/raw")
        require(db.execute("SELECT count(*) FROM journal WHERE archived=1").fetchone()[0]==N*180,"Archive pending")
        keys = list(map(tuple,db.execute("SELECT hour,minute,count(distinct sid) FROM journal GROUP BY hour,minute ORDER BY 1,2")))
        require(len(keys)==180 and all(k[2]==N for k in keys),"Missing sensor")
    done("03-g01",keys=N*180,hours=sorted(set(r[0] for r in keys)),root=ROOT+"/raw",minutes=len(keys))


if __name__=="__main__":
    main()
