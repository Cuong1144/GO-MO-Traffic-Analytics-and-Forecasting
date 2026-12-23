"""Optional P3 watermark policy and append-only corrections. All clocks are UTC minutes."""
from dataclasses import asdict, dataclass
import json

from M13.events import encode
from M14.windows import timestamp
from M17 import state
from . import ring, contract as w


@dataclass(frozen=True)
class Rules:
    partition_clock: bool = False
    idle_minutes: int | None = None
    live_delay: int | None = None
    grace: int = 0
    coverage: float = 0
    gaps: bool = False

    def __post_init__(self):
        if self.grace<0 or not 0<=self.coverage<=1 or (self.live_delay is not None and self.live_delay<0):
            raise ValueError("Invalid watermark")
        if self.idle_minutes is not None and (self.idle_minutes<1 or not self.partition_clock):
            raise ValueError("Idle timeout requires partition clocks")


def init(db):
    ring.init(db)
    db.executescript("""
      CREATE TABLE IF NOT EXISTS policy(stream PRIMARY KEY,first,frontier,started,ids,metadata,rules);
      CREATE TABLE IF NOT EXISTS clocks(stream,p,latest,seen,PRIMARY KEY(stream,p));
      CREATE TABLE IF NOT EXISTS closed(stream,t,version,body,PRIMARY KEY(stream,t));
      CREATE TABLE IF NOT EXISTS late_key(stream,t,sid,eid,PRIMARY KEY(stream,t,sid));
    """)


def configure(db,stream,first,now,ids,rules,metadata=w.VERSION):
    if first%15 or not ids or len(set(ids))!=len(ids):
        raise ValueError("Require aligned start and a sensor catalog")
    with db:
        db.execute("INSERT INTO policy VALUES(?,?,?,?,?,?,?)",
                   (stream,first,first,now,encode(sorted(ids)),metadata,encode(asdict(rules))))


def switch(db,stream,boundary,rules):
    with db:
        if boundary%15 or not db.execute("UPDATE policy SET rules=? WHERE stream=? AND frontier=?",
                (encode(asdict(rules)),stream,boundary)).rowcount:
            raise ValueError("Only switch at a closed W2 boundary")


def accept(db,item,p,off,now):
    stream,t = item["stream_id"],w.slot(item)
    if p not in (0,1,2) or item["interval_min"]!=1 or item["clean_version"]!=1:
        raise ValueError("Expected Clean minute")
    with db:
        db.execute("BEGIN IMMEDIATE")
        first,frontier,ids = db.execute("SELECT first,frontier,ids FROM policy WHERE stream=?",(stream,)).fetchone()
        if item["sensor_id"] not in json.loads(ids) or t<first:
            raise ValueError("Outside configured scope")
        identity = (stream,t,item["sensor_id"])
        old = db.execute("SELECT eid FROM input WHERE stream=? AND t=? AND sid=?",identity).fetchone()
        if not old and t<frontier:
            old = db.execute("SELECT eid FROM late_key WHERE stream=? AND t=? AND sid=?",identity).fetchone()
        if old:
            if old[0]!=item["event_id"]:
                raise ValueError("Conflicting Clean")
            return
        if t<frontier:
            db.execute("INSERT INTO late_key VALUES(?,?,?,?)",(*identity,item["event_id"]))
            state.record(db,"G03",p,off,item,"late_after_close",encode(item))
            if t-t%15+15<=frontier:
                state.record(db,"G04",p,off,item,"late_after_close",encode(item))
            else:
                # W1 is already closed, W2 still owns this observation.
                db.execute("INSERT INTO input VALUES(?,?,?,?,?)",
                           (stream,t,item["sensor_id"],item["event_id"],encode(item)))
                state.record(db,"G04",p,off,item)
            return
        ring.stage(db,item)
        db.execute("""INSERT INTO clocks VALUES(?,?,?,?) ON CONFLICT(stream,p)
            DO UPDATE SET latest=max(latest,excluded.latest),seen=max(seen,excluded.seen)""",(stream,p,t,now))
        for branch in ("G03","G04"):
            state.record(db,branch,p,off,item)


def watermark(db,stream,now,replay_end=None):
    frontier,started,config = db.execute("SELECT frontier,started,rules FROM policy WHERE stream=?",
                                          (stream,)).fetchone()
    rules = Rules(**json.loads(config))
    clocks = {p:(t,seen) for p,t,seen in db.execute("SELECT p,latest,seen FROM clocks WHERE stream=?",(stream,))}
    if replay_end is not None:
        if stream.startswith("sensor_") or replay_end<frontier or any(t>=replay_end for t,_ in clocks.values()):
            raise ValueError("Not an exclusive replay cut")
        return replay_end
    if rules.partition_clock:
        active = [t for p in range(3) for t,seen in [clocks.get(p,(frontier,started))]
                  if rules.idle_minutes is None or now-seen<rules.idle_minutes]
        progress = min(active,default=frontier)
    else:
        progress = max((t for t,_ in clocks.values()),default=frontier)
    progress-=rules.grace
    if rules.live_delay is not None and stream.startswith("sensor_"):
        progress = max(progress,now-rules.live_delay)
    return max(frontier,progress)


def inputs(db,stream,start,width):
    return [json.loads(r[0]) for r in db.execute("SELECT body FROM input WHERE stream=? AND t>=? AND t<? ORDER BY t,sid",
                                                 (stream,start,start+width))]


def quarter(stream,t,ids,metadata,rules,records):
    by_id = {}
    for item in records:
        by_id.setdefault(item["sensor_id"],[]).append(item)
    return [w.build(stream,sid,t,1,by_id.get(sid,[]),metadata,rules.coverage)
            for sid in ids if rules.gaps or sid in by_id]


def advance(db,stream,now,replay_end=None):
    with db:
        db.execute("BEGIN IMMEDIATE")
        boundary = watermark(db,stream,now,replay_end)
        start,ids,metadata,config = db.execute("SELECT frontier,ids,metadata,rules FROM policy WHERE stream=?",
                                             (stream,)).fetchone()
        ids,rules = json.loads(ids),Rules(**json.loads(config))
        engine = ring.Ring(db,stream,ids)
        positions = dict(db.execute("SELECT p,n FROM m17_partition WHERE branch='G03'"))
        for t in range(start,boundary):
            batch = inputs(db,stream,t,1)
            engine.advance(db,t,ring.frame(ids,batch),positions)
            version = db.execute("SELECT version FROM outbox WHERE stream=? AND t=?",(stream,t)).fetchone()[0]
            state.finish(db,"G03",stream,t*60,version,len(batch)/len(ids))
            if (t+1)%15==0:
                origin = t-14
                docs = quarter(stream,origin,ids,metadata,rules,inputs(db,stream,origin,15))
                payload = dict(stream_id=stream,event_time=timestamp(origin).isoformat(),
                               rules=asdict(rules),data=docs)
                version = w.digest(payload)
                db.execute("INSERT INTO closed VALUES(?,?,?,?)",(stream,origin,version,encode(payload)))
                state.finish(db,"G04",stream,origin*60,version,sum(d["received"] for d in docs)/(15*len(ids)))
        db.execute("UPDATE policy SET frontier=? WHERE stream=?",(boundary,stream))
        return boundary


def correct(db,late_id,parent,reason):
    # Recover the original policy and append only to M17. Do not republish old model inputs.
    stream,stamp,payload = db.execute("SELECT stream,stamp,payload FROM m17_late WHERE id=? AND branch='G04'",
                                     (late_id,)).fetchone()
    t = stamp//60
    original,body = db.execute("SELECT version,body FROM closed WHERE stream=? AND t=?",(stream,t)).fetchone()
    prior = json.loads(body)
    ids,metadata = db.execute("SELECT ids,metadata FROM policy WHERE stream=?",(stream,)).fetchone()
    events = inputs(db,stream,t,15)
    cursor = parent
    while cursor!=original:
        row = db.execute("""SELECT r.previous,l.payload FROM m17_revision r JOIN m17_late l ON l.id=r.late_id
            WHERE r.version=? AND l.branch='G04' AND l.stream=? AND l.stamp=?""",(cursor,stream,stamp)).fetchone()
        if not row:
            raise ValueError("Wrong correction parent")
        cursor,previous = row
        events.append(json.loads(previous))
    events.append(json.loads(payload))
    prior["data"] = quarter(stream,t,json.loads(ids),metadata,Rules(**prior["rules"]),events)
    return state.revise(db,late_id,parent,prior,reason)


def correct_minute(db,late_id,parent,reason):
    stream,stamp,payload = db.execute("SELECT stream,stamp,payload FROM m17_late WHERE id=? AND branch='G03'",
                                     (late_id,)).fetchone()
    original,body = db.execute("SELECT version,body FROM outbox WHERE stream=? AND t=?",(stream,stamp//60)).fetchone()
    meta,values = ring.unpack(body)
    rows = [json.loads(payload)]
    cursor = parent
    while cursor!=original:
        row = db.execute("""SELECT r.previous,l.payload FROM m17_revision r JOIN m17_late l ON l.id=r.late_id
            WHERE r.version=? AND l.branch='G03' AND l.stream=? AND l.stamp=?""",(cursor,stream,stamp)).fetchone()
        if not row:
            raise ValueError("Wrong W1 correction parent")
        cursor,previous = row
        rows.append(json.loads(previous))
    added = ring.frame(meta["ids"],rows)
    if (values[0,:-1,0]+added[:-1,0]>1).any():
        raise ValueError("Overlapping sample")
    result = dict(stream_id=stream,event_time=timestamp(meta["t"]).isoformat(),ids=meta["ids"],
                  labels=meta["labels"],totals=(values+added).tolist())
    return state.revise(db,late_id,parent,result,reason)
