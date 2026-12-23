"""Run one durable G02, G03 or G04 consumer on GO-MO."""
import argparse
from contextlib import closing
from datetime import datetime, timezone
import fcntl
import json
from pathlib import Path

from confluent_kafka import KafkaException, TopicPartition

from M11 import store
from M12.clients import stop_requested
from M12.clients import CLEAN, DLQ, GROUPS, PARTITIONS, QUARTER, consumer, producer
from M13.events import encode, instant
from M14 import windows
from M14.clean import clean
from M17 import state


def initialize(db):
    db.executescript("""
    PRAGMA cache_size=-32768;
    CREATE TABLE IF NOT EXISTS m14_seen(stream,sid,stamp,step,eid,PRIMARY KEY(stream,sid,stamp,step)) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS m14_resolution(stream PRIMARY KEY,step);
    CREATE TABLE IF NOT EXISTS m14_clock(branch,stream,latest,boundary,PRIMARY KEY(branch,stream));
    CREATE TABLE IF NOT EXISTS m14_grid(stream TEXT PRIMARY KEY,first INTEGER,until INTEGER,ids TEXT);
    CREATE TABLE IF NOT EXISTS m14_sample(branch,stream,sid,minute,step,start,eid,flow,occ,speed,
        PRIMARY KEY(branch,stream,sid,minute,step)) WITHOUT ROWID;
    CREATE INDEX IF NOT EXISTS m14_blocks ON m14_sample(branch,stream,start,sid,step,minute);
    CREATE TABLE IF NOT EXISTS m14_quality(stream,minute,sid,reasons,PRIMARY KEY(stream,minute,sid));
    CREATE TABLE IF NOT EXISTS m14_offsets(branch,p,next_offset,PRIMARY KEY(branch,p));
    CREATE TABLE IF NOT EXISTS m14_queue(id INTEGER PRIMARY KEY,branch,topic,k,payload);
    """)


def queue(db, branch, topic, item):
    db.execute("INSERT INTO m14_queue(branch,topic,k,payload) VALUES(?,?,?,?)",
               (branch, topic, str(item.get("sensor_id", "invalid")).encode(), encode(item)))


def accept(db, branch, payload, key, catalog=None):
    raw = payload if isinstance(payload, dict) else json.loads(payload)
    if branch == "G02":
        item = clean(raw, key, catalog)
        stream, sid, stamp, step = (item[k] for k in ("stream_id","sensor_id","event_time","interval_min"))
        db.execute("INSERT OR IGNORE INTO m14_resolution VALUES(?,?)", (stream, step))
        if db.execute("SELECT step FROM m14_resolution WHERE stream=?", (stream,)).fetchone()[0] != step:
            raise ValueError("mixed_resolution")
        identity = stream, sid, stamp, step
        prior = db.execute("SELECT eid FROM m14_seen WHERE stream=? AND sid=? AND stamp=? AND step=?", identity).fetchone()
        if prior:
            if prior[0] != item["event_id"]:
                raise ValueError("conflicting_measurement")
            return
        db.execute("INSERT INTO m14_seen VALUES(?,?,?,?,?)", (*identity, item["event_id"]))
        queue(db, branch, CLEAN, item)
    else:
        if raw["clean_version"] != 1 or str(raw["sensor_id"]).encode() != key:
            raise ValueError("invalid_clean")
        windows.stage(db, branch, raw)


def ingest(db, branch, records, catalog):
    offsets = {}
    with db:
        db.execute("BEGIN IMMEDIATE")
        for msg in records:
            if msg.error():
                raise KafkaException(msg.error())
            p, off = msg.partition(), msg.offset()
            offsets[p] = off+1
            saved = db.execute("SELECT next_offset FROM m14_offsets WHERE branch=? AND p=?", (branch,p)).fetchone()
            if saved and off < saved[0]:
                continue
            db.execute("SAVEPOINT measurement")
            reason = None
            item = {}
            try:
                item = json.loads(msg.value())
                if not isinstance(item, dict):
                    raise ValueError("Expected an event object")
                accept(db, branch, item, msg.key(), catalog)
            except (TypeError, KeyError, ValueError, AttributeError, OverflowError) as exc:
                db.execute("ROLLBACK TO measurement")
                reason = str(exc)
                queue(db, branch, DLQ, dict(reason=str(exc), branch=branch, partition=p, offset=off,
                                            topic=msg.topic(), raw=(msg.value() or b"").decode(errors="replace")))
            state.record(db, branch, p, off, item, reason, msg.value())
            db.execute("INSERT OR REPLACE INTO m14_offsets VALUES(?,?,?)", (branch,p,off+1))
            db.execute("RELEASE measurement")
    return offsets


def flush(db, branch, writer, prefix):
    errors = []
    def ack(error, msg):
        if error:
            errors.append(str(error))
    while True:
        rows = db.execute("SELECT * FROM m14_queue WHERE branch=? ORDER BY id LIMIT 5000", (branch,)).fetchall()
        if not rows:
            return
        for row in rows:
            writer.produce(prefix+row["topic"], key=row["k"], value=row["payload"], on_delivery=ack)
            writer.poll(0)
        if writer.flush(35) or errors:
            raise RuntimeError(f"Unacknowledged M14 output: {errors[:1]}")
        with db:
            db.execute("DELETE FROM m14_queue WHERE branch=? AND id<=?", (branch,rows[-1]["id"]))


def run(args, prefix=""):
    branch = args.group
    args.db.parent.mkdir(parents=True, exist_ok=True)
    store.initialize(args.db)
    catalog = None
    if args.sensor_ids:
        ids = json.loads(args.sensor_ids.read_bytes())
        if not isinstance(ids, list) or not ids or not all(type(i) is int and 0 <= i <= 2147483647 for i in ids):
            raise ValueError("Invalid sensor list")
        catalog = set(ids)
    through = (args.stream, int(args.through.timestamp())//60) if args.through else None
    with closing(store.connect(args.db)) as db:
        initialize(db)
        writer = producer()
        flush(db, branch, writer, prefix)
        client = consumer(branch, prefix=prefix, max_poll_ms=1800000)
        try:
            targets = None
            stopping = stop_requested() if __name__ == "__main__" else lambda: False
            while not stopping():
                records = client.consume(5000, timeout=1)
                assigned = client.assignment()
                if records and len(assigned) != PARTITIONS:
                    raise RuntimeError("M14 requires one worker owning all partitions")
                if len(assigned) != PARTITIONS:
                    targets = None
                    continue
                if targets is None:
                    targets = {tp.partition: client.get_watermark_offsets(tp, timeout=10) for tp in assigned}
                    state.guard(db,branch,client,assigned,targets)
                if records:
                    offsets = ingest(db, branch, records, catalog)
                    flush(db, branch, writer, prefix)
                    positions = [TopicPartition(prefix+GROUPS[branch].topic,p,n) for p,n in offsets.items()]
                    for tp in client.commit(offsets=positions, asynchronous=False):
                        if tp.error:
                            raise KafkaException(tp.error)
                positions = {tp.partition:tp.offset for tp in client.position(assigned)}
                if any(n < 0 for n in positions.values()):
                    for tp in client.committed(assigned, timeout=10):
                        positions[tp.partition] = max(positions[tp.partition], tp.offset)
                if any(max(positions[p], low) < high for p,(low,high) in targets.items()):
                    continue
                if branch != "G02":
                    windows.close(db, branch, lambda item: queue(db, branch, QUARTER, item),
                                  grace=args.grace, threshold=args.coverage, through=through, metadata=args.metadata_version,
                                  expected=len(catalog) if catalog else None,
                                  now=int(datetime.now(timezone.utc).timestamp())//60 if args.live_clock else None)
                    flush(db, branch, writer, prefix)
                if args.once:
                    break
                targets = None
        except Exception as exc:
            state.fault(db,branch,exc)
            raise
        finally:
            client.close()


def options(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("group", choices=["G02","G03","G04"])
    parser.add_argument("--db", required=True, type=Path)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--sensor-ids", type=Path)
    parser.add_argument("--metadata-version", default=windows.DEFAULT_METADATA, help="G04 M03 manifest SHA-256")
    parser.add_argument("--grace", type=int, default=0, help="Late arrival allowance in minutes")
    parser.add_argument("--coverage", type=float, default=0, help="Minimum per-metric coverage for W2")
    parser.add_argument("--live-clock", action="store_true", help="Advance live sensor streams using UTC now")
    parser.add_argument("--stream")
    parser.add_argument("--through", type=instant, help="Explicit replay progress, including grace")
    args = parser.parse_args(argv)
    if args.grace < 0 or not 0 <= args.coverage <= 1:
        parser.error("Expected nonnegative grace and coverage between 0 and 1")
    if bool(args.stream) != bool(args.through) or (args.through and (not args.once or args.group == "G02")):
        parser.error("Use --stream with --through only for a finished G03/G04 replay with --once")
    return args


if __name__ == "__main__":
    args = options()
    with open(f"/var/lib/gomo/.m14-{args.group}.lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        run(args)
