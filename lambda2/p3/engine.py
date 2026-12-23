"""W1 acceptance. Compare the ring with V1 observations and independent prefix sums."""
from contextlib import closing
import json
import os
import subprocess
import sys
import time
import numpy as np

from M11 import store
from M13.events import instant
from M14.windows import timestamp
from M17 import state
from . import ring, sink, transport as bus
from .archive import CLEAN
from .common import STATE, OUT, REF, base, owner, passed, previous, require, save, read

HIST = STATE/"history-w1.sqlite"
LIVE = STATE/"G03.sqlite"


def test_full():
    stream = base.OLD
    store.initialize(HIST)
    with closing(base.ro(CLEAN)) as source,closing(base.ro(REF)) as ref,closing(store.connect(HIST)) as db:
        ring.init(db)
        ids = [r[0] for r in ref.execute("SELECT DISTINCT sid FROM observation WHERE stream=? ORDER BY sid",(stream,))]
        events = ref.execute("SELECT event,summary FROM minute_batch WHERE stream=? ORDER BY event",(stream,)).fetchall()
        require(len(ids)==4439 and len(events)==180,"Reference cut")
        start = int(instant(events[0][0]).timestamp())//60
        history = [np.zeros((len(ids)+1,7))]
        engine = ring.Ring(db,stream,ids)
        for i,(stamp,summary) in enumerate(events):
            t = start+i
            require(stamp==timestamp(t).isoformat(),"Noncontiguous V1")
            # Truth comes from the V1 SQLite observation, not G02 V2.
            rows = ref.execute("SELECT sid,flow,occupancy,speed FROM observation WHERE stream=? AND event=? ORDER BY sid",
                               (stream,stamp)).fetchall()
            require([r[0] for r in rows]==ids,"Reference sensor gap")
            values = np.array([tuple(r)[1:] for r in rows],dtype=float)
            expected = np.ones_like(history[0])
            expected[:-1,1::2] = np.nan_to_num(values)
            expected[:-1,2::2] = np.isfinite(values)
            expected[-1] = expected[:-1].sum(axis=0)
            history.append(history[-1]+expected)
            require(store.means(expected[-1].tolist())==json.loads(summary)["metrics"],"Network metrics")
            if i==60:
                engine = ring.Ring(db,stream,ids)
                require(len(engine.slots)==60,"Warm start")
            if engine.t is None or engine.t<t:
                samples = (json.loads(r[0]) for r in source.execute("SELECT body FROM clean WHERE t=? ORDER BY sid",(t,)))
                with db:
                    db.execute("BEGIN IMMEDIATE")
                    actual = engine.advance(db,t,ring.frame(ids,samples),{})
            else:
                actual = ring.unpack(db.execute("SELECT body FROM outbox WHERE stream=? AND t=?",(stream,t)).fetchone()[0])[1]
            want = [expected]+[history[-1]-history[max(0,i+1-width)] for width in ring.SIZES]+[history[-1]]
            require(np.array_equal(actual,np.stack(want)),("W1 difference",stamp))
            if (i+1)%30==0:
                print("Matched minutes",i+1)
        daily = ref.execute("SELECT sid,"+store.TOTAL_COLUMNS+" FROM observed_total WHERE stream=? AND day=? ORDER BY sid",
                            (stream,ring.day(t))).fetchall()
        require([r[0] for r in daily]==[-1]+ids and np.array_equal([tuple(r)[1:] for r in daily],
                np.roll(history[-1],1,axis=0)),"Day totals")
        require(sink.drain(db,stream,probe=True)==180,"W1 publication")
        passed("02-history",sensors=len(ids),minutes=len(events),keys=len(ids)*len(events),windows=ring.SIZES,
               comparisons=4*len(ids)*len(events),network=180,day_rows=len(daily),warm_start=60,sql=180,
               largest_bytes=db.execute("SELECT max(length(body)) FROM outbox").fetchone()[0],different=0)


def finite(db,records,targets,stream,ids,first,through):
    # Finite replay only. Raw high watermarks are frozen before invoking this handler.
    # Keep the whole input cut and the last emitted slot in the same durable transaction.
    engine = ring.Ring(db,stream,ids)
    with db:
        db.execute("BEGIN IMMEDIATE")
        saved = dict(db.execute("SELECT p,n FROM position WHERE stream=?",(stream,)))
        for m in records:
            p,off = m.partition(),m.offset()
            if off<saved.get(p,0):
                continue
            item = json.loads(m.value())
            require(item["clean_version"]==1 and str(item["sensor_id"]).encode()==m.key(),"Bad Clean")
            if item["interval_min"]==1:
                require(item["stream_id"]==stream,"Unrouted stream")
                ring.stage(db,item)
            state.record(db,"G03",p,off,item)
        for t in range(first if engine.t is None else engine.t+1,through):
            events = (json.loads(r[0]) for r in db.execute("SELECT body FROM input WHERE stream=? AND t=?",(stream,t)))
            engine.advance(db,t,ring.frame(engine.ids,events),targets)
        require(dict(db.execute("SELECT p,n FROM position WHERE stream=?",(stream,)))==targets,"Local cut mismatch")


def consume(crash):
    with owner("G03"):
        store.initialize(LIVE)
        with closing(store.connect(LIVE)) as db:
            ring.init(db)
            def handle(records,targets):
                finite(db,records,targets,bus.STREAM,bus.IDS,bus.T,bus.T+90)
                if crash:
                    os._exit(92)
                require(sink.drain(db,bus.STREAM)==90,"Incomplete replay")
            return bus.consume("G03",handle)


def run():
    previous("01-archive")
    previous("01-transport")
    sink.setup()
    if not (OUT/"03-crash.json").exists():
        code = subprocess.run([sys.executable,"-B","-m","lambda2.p3.engine","crash"],timeout=120).returncode
        require(code==92,"G03 fault injection")
        broker = bus.admin.offsets(bus.admin.connect(),bus.route("G03"))
        with closing(base.ro(LIVE)) as db:
            pos = dict(db.execute("SELECT p,n FROM position"))
            queued = db.execute("SELECT count(*) FROM outbox WHERE delivered=0").fetchone()[0]
            require(sum(pos.values())==1084 and not any(broker.values()) and queued==90,"Premature commit")
            save("03-crash",dict(positions=pos,broker=broker,queued=queued))
    start = time.monotonic()
    positions = consume(False)
    seconds = time.monotonic()-start
    require(bus.admin.offsets(bus.admin.connect(),bus.route("G03"))==positions,"Commit failed")
    with closing(base.ro(LIVE)) as db:
        require(db.execute("SELECT count(*) FROM input").fetchone()[0]==1080,"G03 duplicates")
        require(len(ring.Ring(db,bus.STREAM,bus.IDS).slots)==60,"Ring restore")
        require(not db.execute("SELECT 1 FROM outbox WHERE delivered=0").fetchone(),"Outbox pending")
    passed("02-kafka",minutes=90,records=1080,positions=positions,seconds_to_commit=seconds)
    test_full()


if __name__=="__main__":
    if sys.argv[1:]==["crash"]:
        consume(True)
    else:
        with owner("engine"):
            run()
