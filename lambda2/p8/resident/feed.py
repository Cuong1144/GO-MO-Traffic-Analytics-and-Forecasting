"""Atomic drop folder. Each UTC minute key identifies one three-hour input."""
import json, sqlite3, sys, time, os, re, gzip, hashlib, zlib
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
from pathlib import Path

STATE=Path("/var/lib/gomo-p8")
BASE=Path("/opt/gomo-p8/tests/runtime/lambda2_a18")


def observations(path, ids, start, tag, minutes=180):
    from M13.events import sensor_events
    local=ZoneInfo("Europe/Madrid")
    hours=[datetime.fromtimestamp((start+i)*60,local) for i in range(0,minutes,60)]
    if start%60 or hours[0].date()!=hours[-1].date() or len(set(x.hour for x in hours))!=len(hours):
        raise ValueError("Window must align with distinct hours of one Madrid day")
    with gzip.open(path,"rb") as f:
        for t in range(start,start+minutes):
            expected=datetime.fromtimestamp(t*60,timezone.utc).isoformat()
            for sensor in ids:
                line=f.readline(2049)
                if not line or len(line)>2048:
                    raise ValueError("Missing or oversized row")
                row=next(sensor_events([line],tag))
                if row["sensor_id"]!=sensor or row["event_time"]!=expected or row["interval_min"]!=1:
                    raise ValueError("Wrong sensor, order or minute")
                yield row
        if f.read(1):
            raise ValueError("Trailing records")


def publish_file(events, writer, topic, snapshot, size):
    """Bound the in-flight file data to one minute and verify every Kafka ack."""
    from M13.events import encode
    counts, offsets, errors = {}, {}, []
    def ack(error, msg):
        if error:
            errors.append(str(error))
            return
        p=msg.partition()
        counts[p]=counts.get(p,0)+1
        offsets[p]=msg.offset()+1
    sent=0
    for item in events:
        if sent==0:
            first=item
        payload=dict(item,ingested_at=datetime.now(timezone.utc).isoformat(timespec="milliseconds"))
        writer.poll(0)
        writer.produce(topic,key=str(item["sensor_id"]).encode(),value=encode(payload),on_delivery=ack)
        sent+=1
        if sent%size==0:
            if writer.flush(35) or errors or sum(counts.values())!=sent:
                raise RuntimeError("Incomplete sensor delivery")
            snapshot(payload,sent)
    if not sent or sent%size:
        raise ValueError("Partial minute")
    return dict(topic=topic,stream_id=first["stream_id"],acknowledged=sent,partitions=counts,
                next_offsets=offsets,first=first["event_time"],last=item["event_time"])


def checksum(path):
    h=hashlib.sha256()
    with path.open("rb") as f:
        for b in iter(lambda:f.read(1048576),b""):
            h.update(b)
    return h.hexdigest()


def scan(db,state,ids,minutes=180):
    for path in sorted((state/"inbox").glob("*.jsonl.gz")):
        if not re.fullmatch(r"[0-9]{8}\.jsonl\.gz",path.name) or path.is_symlink() or not path.is_file():
            continue
        start=int(path.name[:8])
        key="sensor:"+str(start)
        if db.execute("SELECT 1 FROM queue WHERE name=?",(key,)).fetchone():
            continue
        try:
            if path.stat().st_size>256*2**20:
                raise ValueError("Too large")
            sha=checksum(path)
            for _ in observations(path,ids,start,"check",minutes):
                pass
            if sha!=checksum(path):
                raise ValueError("Input changed")
        except (ValueError,KeyError,TypeError,EOFError,gzip.BadGzipFile,zlib.error,StopIteration,RuntimeError,OverflowError) as exc:
            print("Rejected",path.name,str(exc)[:150],flush=True)
            path.rename(state/"rejected"/(str(time.time_ns())+"-"+path.name))
            continue
        with db:
            db.execute("INSERT INTO feeds VALUES(?,?)",(key,sha))
            db.execute("INSERT INTO queue VALUES(?,0,'pending',NULL)",(key,))
        print("Accepted",key,sha,flush=True)


if __name__=="__main__":
    if os.getenv("WSL_DISTRO_NAME")!="GO-MO-P0":
        raise RuntimeError("Clone only")
    sys.path.insert(0,str(BASE/"v1"))
    ids=json.loads((BASE/"e2e2/axis.json").read_bytes())["ids"]
    for name in ("inbox","rejected"):
        (STATE/name).mkdir(exist_ok=True)
    db=sqlite3.connect(STATE/"queue.db",timeout=20)
    db.execute("CREATE TABLE IF NOT EXISTS feeds(name TEXT PRIMARY KEY,sha TEXT)")
    db.execute("CREATE TABLE IF NOT EXISTS queue(name TEXT PRIMARY KEY,attempts INTEGER,state TEXT,run TEXT)")
    while True:
        scan(db,STATE,ids)
        time.sleep(5)
