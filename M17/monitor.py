"""Read-only Kafka and SQLite snapshots. No subscription or offset updates."""
from contextlib import closing
from pathlib import Path
import sqlite3
import time

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import ConfigResource, OffsetSpec, ResourceType

from M12 import admin as kafka
from M12.clients import BOOTSTRAP, GROUPS, PARTITIONS
from M17 import state


DEFAULT_DBS = [Path("/var/lib/gomo")/name for name in (
    "m14/clean.sqlite","m14/aggregation.sqlite","m16/dashboard.sqlite",
    "m16/raw.sqlite","m16/archive.sqlite")]


def unread_bytes(topic, partition, offset):
    # Conservative upper bound: include the whole segment containing the cursor.
    folder = Path("/var/lib/gomo/kafka")/f"{topic}-{partition}"
    files = sorted((int(p.stem),p.stat().st_size) for p in folder.glob("*.log") if p.stem.isdigit())
    if not files:
        return None
    start = max((i for i,(base,_) in enumerate(files) if base <= offset), default=0)
    return sum(size for _,size in files[start:])


def oldest(rows):
    pending = {}
    for r in rows:
        if r["lag"]:
            pending.setdefault((r["topic"],r["partition"]),set()).add(r["cursor"])
    result = {}
    if not pending:
        return result
    reader = Consumer({"bootstrap.servers":BOOTSTRAP,"group.id":"gomo-m17-readonly",
                       "enable.auto.commit":False,"enable.auto.offset.store":False,
                       "allow.auto.create.topics":False,"auto.offset.reset":"error",
                       "queued.max.messages.kbytes":1024})
    try:
        while pending:
            targets = {k:offsets.pop() for k,offsets in pending.items()}
            pending = {k:v for k,v in pending.items() if v}
            reader.assign([TopicPartition(t,p,n) for (t,p),n in targets.items()])
            limit = time.monotonic()+4
            while targets and time.monotonic()<limit:
                msg = reader.poll(.2)
                if msg is None or msg.error():
                    continue
                key = msg.topic(),msg.partition()
                if key in targets and msg.offset() >= targets[key]:
                    reader.pause([TopicPartition(*key)])
                    result[(*key,targets.pop(key))] = msg.timestamp()[1]
    finally:
        reader.close()
    return result


def risk(row, age, size, fraction):
    flags = []
    if row["committed"] is not None and row["committed"] > row["end"]:
        flags.append("offset_ahead")
    if row["begin"] > (row["committed"] or 0):
        flags.append("retention_gap")
    if row["lag"]:
        if age is None:
            flags.append("unknown_age")
        elif row["retention_ms"] > 0 and age >= fraction*row["retention_ms"]:
            flags.append("retention_time")
        if row["retention_bytes"] > 0:
            if size is None:
                flags.append("unknown_size")
            elif size >= fraction*row["retention_bytes"]:
                flags.append("retention_size")
    return flags


def partitions(admin, fraction=.8, prefix=""):
    groups = {g:r._replace(topic=prefix+r.topic,group_id=prefix+r.group_id) for g,r in GROUPS.items()}
    topics = {r.topic for r in groups.values()}
    configs = {}
    for resource,future in admin.describe_configs([ConfigResource(ResourceType.TOPIC,t) for t in topics],
                                                   request_timeout=15).items():
        cfg = future.result()
        configs[resource.name] = int(cfg["retention.ms"].value),int(cfg["retention.bytes"].value)
    states = kafka.group_states(admin)
    checkpoints = {g:kafka.offsets(admin,r) for g,r in groups.items()}
    requests = {TopicPartition(t,p):OffsetSpec.earliest() for t in topics for p in range(PARTITIONS)}
    begins = {(tp.topic,tp.partition):f.result().offset for tp,f in admin.list_offsets(requests,request_timeout=15).items()}
    ends = kafka.end_offsets(admin,topics)
    rows = []
    for g,r in groups.items():
        for p,n in checkpoints[g].items():
            lo,hi = begins[r.topic,p],ends[r.topic,p]
            cursor = max(lo,n or 0)
            retention,cap = configs[r.topic]
            rows.append(dict(branch=g,group=r.group_id,topic=r.topic,partition=p,committed=n,
                             begin=lo,end=hi,cursor=cursor,lag=max(0,hi-cursor),retention_ms=retention,
                             retention_bytes=cap,status=states.get(r.group_id,"ABSENT")))
    times = oldest(rows)
    for row in rows:
        key = row["topic"],row["partition"],row["cursor"]
        ts = times.get(key)
        age = state.now()-ts if ts is not None and ts >= 0 else None
        size = unread_bytes(*key) if row["lag"] else 0
        row.update(oldest_unread_ms=age,unread_bytes_upper=size,alerts=risk(row,age,size,fraction))
    return rows


def local(paths):
    now = state.now()
    counters, spans, faults, sinks, archives, unavailable = {}, [], [], [], [], []
    sources = []
    for path in set(paths):
        try:
            with closing(sqlite3.connect(path.resolve().as_uri()+"?mode=ro",uri=True,timeout=3)) as db:
                db.row_factory = sqlite3.Row
                db.execute("BEGIN")
                for row in db.execute("SELECT * FROM m17_partition"):
                    key = row["branch"],row["p"]
                    if key in counters:
                        raise ValueError(f"Duplicate local state for {key}")
                    counters[key] = dict(local_next=row["n"],records=row["records"],errors=row["errors"],
                                         late=row["late"],error_rate=row["errors"]/row["records"],
                                         event_age_ms=now-row["event_ms"] if row["event_ms"] else None,
                                         ingest_latency_ms=row["last_ms"]-row["sent_ms"] if row["sent_ms"] else None)
                faults.extend(dict(r) for r in db.execute("SELECT * FROM m17_fault"))
                if db.execute("SELECT 1 FROM m17_span WHERE branch='G04' LIMIT 1").fetchone():
                    sources.append(path)
                for g in ("G03","G04","G05"):
                    for row in db.execute("""SELECT * FROM m17_span WHERE branch=? ORDER BY
                                             coalesce(finished,started) DESC LIMIT 100""",(g,)):
                        item = dict(row)
                        if row["started"]:
                            item["wait_ms"] = (row["finished"] or now)-row["started"]
                        if row["sent"] and row["finished"]:
                            item["latency_ms"] = row["finished"]-row["sent"]
                        if g == "G05":
                            item["inference_ms"] = item.pop("work_ms")
                        spans.append(item)
                sinks.extend(dict(r) for r in db.execute("SELECT * FROM m17_sink ORDER BY started DESC LIMIT 100"))
                archives.extend(dict(r,latency_ms=r["finished"]-r["sent"] if r["sent"] else None) for r in
                                db.execute("SELECT * FROM m17_archive ORDER BY finished DESC LIMIT 20"))
        except sqlite3.Error as exc:
            unavailable.append(dict(path=str(path),reason=str(exc)))
    sent = {(s["stream"],s["stamp"]):s["sent"] for s in spans if s["branch"]=="G04"}
    # G07 can be many hours behind G04. Resolve the exact label even outside the display sample.
    missing = {(r["stream"],r["stamp"]) for r in sinks+spans
               if r["branch"] in ("G05","G06","G07") and r["finished"]} - sent.keys()
    for path in sources:
        if not missing:
            break
        with closing(sqlite3.connect(path.resolve().as_uri()+"?mode=ro",uri=True,timeout=3)) as db:
            for key in missing:
                row = db.execute("SELECT sent FROM m17_span WHERE branch='G04' AND stream=? AND stamp=?",key).fetchone()
                if row:
                    sent[key] = row[0]
    for row in sinks + [s for s in spans if s["branch"]=="G05"]:
        start = sent.get((row["stream"],row["stamp"]))
        if start and row["finished"] and start <= row["finished"]:
            row["latency_ms"] = row["finished"]-start
    return counters,dict(windows=spans,sinks=sinks,raw_hdfs=archives,faults=faults,unavailable=unavailable)


def snapshot(admin, paths, fraction=.8, prefix=""):
    rows = partitions(admin,fraction,prefix)
    counters,report = local(paths)
    for row in rows:
        row.update(counters.get((row["branch"],row["partition"]),{}))
        if row.get("local_next") is not None and row["local_next"] < (row["committed"] or 0):
            row["alerts"].append("state_behind")
    return dict(report,at_ms=state.now(),partitions=rows,
                alerts=[f"{r['branch']} p{r['partition']} {a}" for r in rows for a in r["alerts"]]
                +[f"{r['branch']} {r['reason']}" for r in report["faults"]])
