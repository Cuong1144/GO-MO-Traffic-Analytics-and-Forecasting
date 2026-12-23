"""One G05 worker owns all partitions and one persistent M10 predictor."""
import argparse
from contextlib import closing
import fcntl
import json
from pathlib import Path
import time

from confluent_kafka import KafkaException, TopicPartition
import torch

from M09.common import encoded
from M10.inference import DEFAULT_CHECKPOINT, Predictor
from M11 import store
from M12.clients import stop_requested
from M12.clients import DLQ, FORECAST, PARTITIONS, QUARTER, consumer, producer
from M13.events import instant
from M15.window import Network
from M16.protocol import STREAM
from M17 import state


def ingest(net, records):
    db = net.db
    offsets = dict(db.execute("SELECT p,n FROM g05_offset"))
    updates = {}
    with db:
        db.execute("BEGIN IMMEDIATE")
        for msg in records:
            if msg.error():
                raise KafkaException(msg.error())
            p, off = msg.partition(), msg.offset()
            updates[p] = off+1
            if off < offsets.get(p,0):
                continue
            reason = None
            item = {}
            try:
                item = json.loads(msg.value())
                net.stage(item,msg.key(),p,msg.timestamp()[1])
            except (ValueError,TypeError,KeyError,AttributeError,OverflowError) as exc:
                reason = str(exc)
                error = dict(branch="G05",reason=str(exc),topic=msg.topic(),partition=p,offset=off,
                             raw=(msg.value() or b"").decode(errors="replace"))
                db.execute("INSERT INTO g05_out(topic,k,payload) VALUES(?,?,?)",
                           (DLQ,msg.key(),encoded(error)))
            state.record(db,"G05",p,off,item,reason,msg.value())
        for p,n in updates.items():
            db.execute("""INSERT INTO g05_offset VALUES(?,?) ON CONFLICT(p)
                          DO UPDATE SET n=max(n,excluded.n)""", (p,n))
    return updates


def flush(db, writer, prefix):
    rows = db.execute("SELECT id,topic,k,payload FROM g05_out ORDER BY id").fetchall()
    if not rows:
        return
    errors = []
    def ack(error,msg):
        if error:
            errors.append(str(error))
    for _,topic,key,payload in rows:
        writer.produce(prefix+topic,key=key,value=payload,on_delivery=ack)
        writer.poll(0)
    if writer.flush(35) or errors:
        raise RuntimeError(f"G05 delivery failed: {errors[:1]}")
    with db:
        for fid in {r[2] for r in rows if r[1]==FORECAST}:
            for table in ("w3_progress","g05_run"):
                db.execute(f"""UPDATE {table} SET summary=json_set(summary,'$.state','published')
                                WHERE json_extract(summary,'$.forecast_id')=?""",(fid,))
        db.execute("DELETE FROM g05_out WHERE id<=?",(rows[-1][0],))


def run(args, prefix=""):
    args.db.parent.mkdir(parents=True,exist_ok=True)
    store.initialize(args.db)
    torch.set_num_threads(1)
    predictor = Predictor.load(args.checkpoint,"cpu")
    with closing(store.connect(args.db)) as db:
        net = Network(db,predictor,args.coverage)
        writer = producer()
        flush(db,writer,prefix)
        client = consumer("G05",prefix=prefix,max_poll_ms=3600000)
        try:
            targets = None
            stopping = stop_requested() if __name__ == "__main__" else lambda: False
            while not stopping():
                records = client.consume(5000,timeout=1)
                assigned = client.assignment()
                if not assigned and not records:
                    targets = None
                    continue
                if {tp.partition for tp in assigned} != set(range(PARTITIONS)):
                    raise RuntimeError("G05 requires one owner for every partition")
                if targets is None:
                    targets = {tp.partition:client.get_watermark_offsets(tp,timeout=10) for tp in assigned}
                    state.guard(db,"G05",client,assigned,targets)
                if records:
                    updates = ingest(net,records)
                    flush(db,writer,prefix)
                    offsets = [TopicPartition(prefix+QUARTER,p,n) for p,n in updates.items()]
                    for tp in client.commit(offsets=offsets,asynchronous=False):
                        if tp.error:
                            raise KafkaException(tp.error)
                # Only decide after reaching the captured end on every partition.
                saved = dict(db.execute("SELECT p,n FROM g05_offset"))
                if any(saved.get(p,lo) < hi for p,(lo,hi) in targets.items()):
                    continue
                for (stream,) in db.execute("SELECT stream FROM g05_stream").fetchall():
                    end = args.through.timestamp() if stream == args.stream else None
                    now = time.time() if args.live_clock else None
                    for info in net.advance(stream,args.grace,end,now):
                        flush(db,writer,prefix)
                        print(json.dumps(dict(info,state="published" if info["state"]=="queued" else info["state"])),
                              flush=True)
                if args.once:
                    break
                targets = None
        except Exception as exc:
            state.fault(db,"G05",exc)
            raise
        finally:
            client.close()


def options(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db",required=True,type=Path)
    parser.add_argument("--checkpoint",type=Path,default=DEFAULT_CHECKPOINT)
    parser.add_argument("--coverage",type=float,default=0.8)
    parser.add_argument("--grace",type=int,default=60,help="Seconds after the end of the quarter")
    parser.add_argument("--once",action="store_true")
    parser.add_argument("--live-clock",action="store_true",help="Use wall clock for sensor_* only")
    parser.add_argument("--stream")
    parser.add_argument("--through",type=instant,help="Exclusive end of a completed replay")
    args = parser.parse_args(argv)
    if not 0 <= args.coverage <= 1 or args.grace < 0:
        parser.error("Invalid coverage or grace")
    if ((args.stream is None) != (args.through is None) or
            (args.through and (not args.once or not STREAM.fullmatch(args.stream) or args.through.minute%15))):
        parser.error("Use --once --stream NAME --through END on the quarter-hour grid")
    return args


if __name__ == "__main__":
    with open("/var/lib/gomo/.m15-G05.lock","a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX | fcntl.LOCK_NB)
        run(options())
