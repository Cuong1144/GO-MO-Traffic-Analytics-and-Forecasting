"""Reduced synthetic sensor file through private KRaft, independent of the resident queue."""
import os, json, gzip, sqlite3
from tempfile import TemporaryDirectory
from pathlib import Path
from datetime import datetime,timezone
from lambda2.p8.transport import broker,HOST,Producer,NewTopic,Consumer,TopicPartition
from lambda2.p8.resident.feed import observations,publish_file,scan,BASE
from M13.producer import snapshot
if os.getenv("WSL_DISTRO_NAME")!="GO-MO-P0":
    raise RuntimeError("Clone only")
def idle():
    if json.loads(Path("/var/lib/gomo-p8/progress").read_bytes())["stage"]!="idle":
        raise RuntimeError("Worker busy")
idle()
ids=json.loads((BASE/"e2e2/axis.json").read_bytes())["ids"]
start=29454300
with TemporaryDirectory(dir="/tmp") as tmp,sqlite3.connect(":memory:") as db:
    work=Path(tmp)
    (work/"inbox").mkdir()
    (work/"rejected").mkdir()
    db.execute("create table queue(name primary key,attempts,state,run)")
    db.execute("create table feeds(name primary key,sha)")
    path=work/"inbox"/f"{start}.jsonl.gz"
    with gzip.open(path,"wt") as f:
        for minute in [start,start+1]:
            for sid in ids:
                print(json.dumps(dict(sensor_id=sid,event_time=datetime.fromtimestamp(minute*60,timezone.utc).isoformat(),
                      interval_min=1,traffic_intensity=5,sensor_occupancy=2,avg_speed=30,read_error="N",
                      is_interpolated="0")),file=f)
    for _ in range(2):
        scan(db,work,ids,2)
    if db.execute("SELECT count(*) FROM queue").fetchone()[0]!=1:
        raise ValueError("Queue")
    with broker(work,idle) as (admin,folder,cluster):
        topic="p8.sensor.check"
        admin.create_topics([NewTopic(topic,3,1)])[topic].result(timeout=15)
        cfg={"bootstrap.servers":HOST}
        result=publish_file(observations(path,ids,start,"probe",2),Producer(dict(cfg,**{"enable.idempotence":True})),
            topic,lambda row,n:snapshot(work/"preview",row,n),len(ids))
        client=Consumer(dict(cfg,**{"group.id":"check","enable.auto.commit":False}))
        try:
            ends=[client.get_watermark_offsets(TopicPartition(topic,p),timeout=8) for p in range(3)]
            if sum(n for _,n in ends)!=result["acknowledged"] or result["acknowledged"]!=8878 or len(result["partitions"])!=3:
                raise ValueError("Incomplete")
            print(json.dumps(dict(cluster=cluster,offsets=ends,delivery=result)))
        finally:
            client.close()
