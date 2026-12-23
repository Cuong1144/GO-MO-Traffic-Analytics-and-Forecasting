"""Disposable P8 worker and read-only HTTP process. Never call shared P6 writers."""
from contextlib import closing
import json
import resource
import time

from M11 import store
from lambda2.p6.common import STATE, OUT, STREAM, base, require
from lambda2.p6.review import read
from lambda2.p6 import readiness
from lambda2.p6.tune import candidate, query, PORT, QUERY

clock = time.monotonic


def profile(work,part,check):
    path = work/(part+".sqlite")
    started = clock()
    pilot = read(OUT.parent/"p6perf2/readiness.json")["modes"]["view"]["api"]["pilot"]
    ref = read(OUT.parent/"p6sb2/before.json")
    timings = []
    def sample():
        check()
        elapsed,data = query(PORT,QUERY)
        require(data["observed"]["latest"]["checksum"]==ref["minute"] and
                data["forecast"]["release"]["id"]==pilot["fid"],"HTTP publication")
        timings.append(elapsed)
    with candidate(pilot=True) as counters:
        sample()
        view = clock()-started
        start = clock()
        w1 = readiness.w1(path)
        w1["disk_bytes"] = sum(f.stat().st_size for f in work.glob(path.name+"*"))
        live = clock()-start
        sample()
        # Time acquisition of the SQLite writer lock on the disposable DB only.
        locks = []
        with closing(store.connect(path)) as db:
            for _ in range(8):
                t = clock()
                db.execute("BEGIN IMMEDIATE")
                locks.append(clock()-t)
                db.rollback()
        start = clock()
        batch = readiness.batch()
        duration = clock()-start
        sample()
        api = counters()
        require(api["pilot"]==pilot and batch["changed"]==0 and live<5,"Readiness or W1")
    r = resource.getrusage(resource.RUSAGE_SELF)
    return dict(view_s=view,live_s=live,batch_s=duration,w1=w1,batch=batch,api=api,http_ms=timings,
                sqlite_begin_s=locks,peak_kib=r.ru_maxrss,cpu_s=r.ru_utime+r.ru_stime,
                read_blocks=r.ru_inblock,write_blocks=r.ru_oublock)


def restore(work,check):
    from .drill import copy_db, rehearse, simulate
    from lambda2.p6.short_recovery import proof, restore as load_ring, SOURCE, OLD
    from lambda2.p3 import ring
    from M14.windows import timestamp
    doc = read(OUT.parent/"p6sc1/result.json")
    expected = doc["proofs"]["control"]
    path = work/"reopened.sqlite"
    start = clock()
    copy_db(STATE.parent/"p6sc1/recovered.sqlite",path)
    require(proof(path)==expected==doc["proofs"]["recovered"],"Snapshot mismatch")
    reopened = clock()-start
    check()
    with closing(store.connect(path)) as db,closing(base.ro(SOURCE)) as source:
        live,counts = load_ring(db,source)
        require(counts==(65,65,65) and OLD==doc["forecast_id"],"Restart counters")
        t = live.t
        event = timestamp(t).isoformat()
        meta = json.loads(source.execute("SELECT summary FROM minute_batch WHERE event=?",(event,)).fetchone()[0])
        rows = list(map(tuple,source.execute(
            "SELECT sid,flow,occupancy,speed FROM observation WHERE event=? ORDER BY sid",(event,))))
        require(len(rows)==4439,"Last frame")
        # Lose the local ACK only in the disposable restored copy.
        with db:
            require(db.execute("UPDATE outbox SET delivered=0 WHERE t=? AND delivered=1",(t,)).rowcount==1,"ACK")
        require(store.apply_minute(db,meta,rows) is None,"Lost ACK redelivery changed totals")
        with db:
            require(db.execute("UPDATE outbox SET delivered=1 WHERE t=? AND delivered=0",(t,)).rowcount==1,"Retry")
        try:
            store.apply_minute(db,dict(meta,checksum="0"*64),rows)
        except ValueError as exc:
            require("different checksum" in str(exc),"Conflict classification")
        else:
            raise RuntimeError("Conflicting minute accepted")
        try:
            ring.stage(db,dict(interval_min=1,stream_id=STREAM,event_time=event,sensor_id=rows[0][0],
                               event_id="late"))
        except ValueError as exc:
            require(str(exc)=="late_after_close","Late classification")
        else:
            raise RuntimeError("Late sample inserted")
    require(proof(path)==expected,"Replay altered saved state")
    check()
    ledger = rehearse(work,STREAM,read(OUT.parent/"p7x/ledger.json"),read(OUT.parent/"p7x/return.json"))
    policy = simulate(STREAM,counts[0],time.time())
    require(policy["counts"]["manual_review"]==1 and policy["delete"] is False,"Unsafe expiry")
    stack = base.stack.inspect()
    members = {g:v["members"] for g,v in stack["groups"].items()}
    require(stack["ready"] and all(len(members[g])==1 for g in ("G02","G03","G04","G05")),"Unexpected workers")
    return dict(restore_s=reopened,proof=expected,history_id=OLD,ledger=ledger,expiry=policy,
                lost_ack_idempotent=True,conflict_rejected=True,late_rejected=True,members=members,scale=False)
