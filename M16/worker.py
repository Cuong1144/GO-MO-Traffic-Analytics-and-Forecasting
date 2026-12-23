"""One local M16 worker per group. State and offsets must move together."""
import argparse
from contextlib import closing
import fcntl
import json
from pathlib import Path

from confluent_kafka import KafkaException, TopicPartition
import torch

from M07.control import SNAPSHOT
from M10 import batch
from M10.inference import DEFAULT_CHECKPOINT, Predictor
from M11 import store
from M12.clients import stop_requested
from M12.clients import PARTITIONS, consumer
from M16 import forecast, raw
from M16.protocol import STREAM
from M17 import state


def process(db, branch, messages):
    offsets = {}
    saved = state.positions(db,branch)
    with db:
        db.execute("BEGIN IMMEDIATE")
        for msg in messages:
            if msg.error():
                raise KafkaException(msg.error())
            p, off = msg.partition(), msg.offset()
            offsets[msg.topic(), p] = off+1
            if off < saved.get(p,0):
                continue
            item = json.loads(msg.value())
            if branch == "G01":
                raw.stage(db, p, off, msg.value())
            else:
                forecast.stage(db, branch, item)
            state.record(db,branch,p,off,item)
    return [TopicPartition(t, p, n) for (t, p), n in offsets.items()]


def run(args, prefix=""):
    branch = args.group
    args.db.parent.mkdir(parents=True, exist_ok=True)
    store.initialize(args.db)
    with closing(store.connect(args.db)) as db:
        if branch == "G01":
            raw.initialize(db)
            if args.flume_stream:
                ids = json.loads(args.sensor_ids.read_bytes())
                if (not ids or not isinstance(ids, list) or not all(type(i) is int and 0 <= i <= 2147483647 for i in ids)
                        or len(ids) != len(set(ids))):
                    raise ValueError("Supply a nonempty JSON array of sensor IDs")
                expected = set(ids)
            def drain():
                raw.archive_pending(db, args.raw_root)
                if args.flume_stream:
                    raw.handoff(db, args.raw_root, args.flume_stream, expected, args.snapshot)
        else:
            forecast.initialize(db)
            torch.set_num_threads(1)
            predictor = Predictor.load(args.checkpoint, "cpu")
            def drain():
                forecast.drain(db, branch, predictor, args.forecast_root, args.database)
        client = consumer(branch, prefix=prefix, max_poll_ms=3600000)
        try:
            drain()
            stopping = stop_requested() if __name__ == "__main__" else lambda: False
            while not stopping():
                records = client.consume(10000 if branch == "G01" else 128, timeout=3)
                assigned = client.assignment()
                if not assigned and not records:
                    continue
                if {tp.partition for tp in assigned} != set(range(PARTITIONS)):
                    raise RuntimeError(f"{branch} requires a single owner for all partitions")
                state.guard(db,branch,client,assigned)
                if not records:
                    if args.once:
                        break
                    continue
                offsets = process(db, branch, records)
                drain()
                for part in client.commit(offsets=offsets, asynchronous=False):
                    if part.error:
                        raise KafkaException(part.error)
        except Exception as exc:
            state.fault(db,branch,exc)
            raise
        finally:
            client.close()


def options(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("group", choices=("G01", "G06", "G07"))
    parser.add_argument("--db", required=True, type=Path)
    parser.add_argument("--once", action="store_true", help="Stop after an idle poll with assignments")
    parser.add_argument("--raw-root", type=batch.hdfs_path, default="/gomo/stream/raw")
    parser.add_argument("--flume-stream")
    parser.add_argument("--sensor-ids", type=Path)
    parser.add_argument("--snapshot", default=SNAPSHOT)
    parser.add_argument("--checkpoint", type=Path, default=DEFAULT_CHECKPOINT)
    parser.add_argument("--forecast-root", type=batch.hdfs_path, default=batch.OUT)
    parser.add_argument("--database", default=batch.DATABASE)
    args = parser.parse_args(argv)
    batch.table_name(args.database)
    if bool(args.flume_stream) != bool(args.sensor_ids) or (args.flume_stream and
            (args.group != "G01" or not STREAM.fullmatch(args.flume_stream))):
        parser.error("G01 requires both --flume-stream and --sensor-ids for forwarding")
    return args


if __name__ == "__main__":
    args = options()
    with open(f"/var/lib/gomo/.m16-{args.group}.lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        run(args)
