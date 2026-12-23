"""Worker-local telemetry. All writes join the caller's SQLite transaction."""
from datetime import datetime
from hashlib import sha256
import json
import time

SCHEMA = """
CREATE TABLE IF NOT EXISTS m17_partition(
    branch TEXT,p INTEGER,n INTEGER,records INTEGER,errors INTEGER,late INTEGER,
    last_ms INTEGER,event_ms INTEGER,sent_ms INTEGER,PRIMARY KEY(branch,p));
CREATE TABLE IF NOT EXISTS m17_span(
    branch TEXT,stream TEXT,stamp INTEGER,started INTEGER,sent INTEGER,finished INTEGER,
    coverage REAL,work_ms REAL,version TEXT,PRIMARY KEY(branch,stream,stamp));
CREATE INDEX IF NOT EXISTS m17_recent_activity ON m17_span(branch,coalesce(finished,started));
CREATE TABLE IF NOT EXISTS m17_late(
    id TEXT PRIMARY KEY,branch TEXT,p INTEGER,off INTEGER,stream TEXT,stamp INTEGER,
    received INTEGER,reason TEXT,payload BLOB,UNIQUE(branch,p,off));
CREATE TABLE IF NOT EXISTS m17_revision(
    version TEXT PRIMARY KEY,previous TEXT UNIQUE,late_id TEXT,created INTEGER,
    reason TEXT,payload TEXT);
CREATE TABLE IF NOT EXISTS m17_archive(
    path TEXT PRIMARY KEY,stream TEXT,records INTEGER,sent INTEGER,finished INTEGER,work_ms REAL);
CREATE TABLE IF NOT EXISTS m17_sink(
    branch TEXT,id TEXT,stream TEXT,stamp INTEGER,started INTEGER,finished INTEGER,work_ms REAL,
    PRIMARY KEY(branch,id));
CREATE TABLE IF NOT EXISTS m17_fault(
    branch TEXT PRIMARY KEY,at_ms INTEGER,reason TEXT);
"""


def now():
    return time.time_ns() // 1_000_000


def millis(value):
    if not isinstance(value, str):
        return None
    try:
        at = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return int(at.timestamp()*1000) if at.tzinfo else None
    except (ValueError, OverflowError, OSError):
        return None


def record(db, branch, p, off, item, reason=None, payload=None):
    item = item if isinstance(item, dict) else {}
    event = millis(item.get("event_time"))
    sent = millis(item.get("ingested_at"))
    late = reason in ("late_after_close", "Late G04 slot")
    at = now()
    db.execute("""INSERT INTO m17_partition VALUES(?,?,?,?,?,?,?,?,?)
        ON CONFLICT(branch,p) DO UPDATE SET n=excluded.n,records=records+1,
        errors=errors+excluded.errors,late=late+excluded.late,
        last_ms=CASE WHEN excluded.sent_ms IS NULL AND sent_ms IS NOT NULL THEN last_ms ELSE excluded.last_ms END,
        event_ms=coalesce(excluded.event_ms,event_ms),sent_ms=coalesce(excluded.sent_ms,sent_ms)
        WHERE excluded.n>n""", (branch,p,off+1,1,int(reason is not None),int(late),at,event,sent))
    if late and event is not None:
        width = 60 if branch == "G03" else 900
        stamp = event//1000//width*width
        ident = sha256(f"{branch}:{p}:{off}:".encode()+payload).hexdigest()
        db.execute("INSERT OR IGNORE INTO m17_late VALUES(?,?,?,?,?,?,?,?,?)",
                   (ident,branch,p,off,item["stream_id"],stamp,at,reason,payload))
    if branch in ("G03","G04","G05") and event is not None and reason is None:
        if branch == "G03" and item["interval_min"] != 1:
            return
        width = 60 if branch == "G03" else 900
        start(db,branch,item["stream_id"],event//1000//width*width,sent)


def start(db, branch, stream, stamp, sent=None):
    db.execute("""INSERT INTO m17_span(branch,stream,stamp,started,sent) VALUES(?,?,?,?,?)
        ON CONFLICT(branch,stream,stamp) DO UPDATE SET sent=coalesce(min(sent,excluded.sent),sent,excluded.sent)
        WHERE finished IS NULL""", (branch,stream,stamp,now(),sent))


def finish(db, branch, stream, stamp, version, coverage=None, work_ms=None, finished=None):
    db.execute("""INSERT INTO m17_span(branch,stream,stamp,version,coverage,work_ms,finished)
        VALUES(?,?,?,?,?,?,?) ON CONFLICT(branch,stream,stamp) DO UPDATE SET
        version=excluded.version,coverage=excluded.coverage,work_ms=excluded.work_ms,finished=excluded.finished
        WHERE finished IS NULL""", (branch,stream,stamp,version,coverage,work_ms,finished or now()))


def fault(db, branch, exc):
    with db:
        db.execute("INSERT OR REPLACE INTO m17_fault VALUES(?,?,?)",(branch,now(),str(exc)[:500]))


def positions(db, branch):
    if branch in ("G02","G03","G04"):
        return dict(db.execute("SELECT p,next_offset FROM m14_offsets WHERE branch=?", (branch,)))
    if branch == "G05":
        return dict(db.execute("SELECT p,n FROM g05_offset"))
    return dict(db.execute("SELECT p,n FROM m17_partition WHERE branch=?", (branch,)))


def guard(db, branch, client, assigned, bounds=None):
    """Acknowledge only state we can prove locally. Replayed offsets are ignored on ingest."""
    saved = positions(db,branch)
    bounds = bounds or {tp.partition:client.get_watermark_offsets(tp,timeout=10) for tp in assigned}
    for tp in client.committed(assigned,timeout=10):
        p = tp.partition
        lo, hi = bounds[p]
        n = saved.get(p,0)
        if tp.error or tp.offset > n or not lo <= n <= hi:
            raise RuntimeError(f"{branch} state/retention gap p={p} local={n} committed={tp.offset} log=[{lo},{hi}]")
    if db.execute("SELECT 1 FROM m17_fault WHERE branch=?", (branch,)).fetchone():
        with db:
            db.execute("DELETE FROM m17_fault WHERE branch=?", (branch,))


def revise(db, late_id, previous, replacement, reason):
    """Append an audited correction without changing committed Kafka or serving data."""
    if not reason.strip() or not isinstance(replacement,dict) or not replacement:
        raise ValueError("Expected a nonempty reason and JSON object")
    with db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("""SELECT l.stream,l.stamp,s.version FROM m17_late l JOIN m17_span s
                            USING(branch,stream,stamp) WHERE l.id=?""",(late_id,)).fetchone()
        if not row or not row[2]:
            raise ValueError("Missing original closed window")
        if previous != row[2] and not db.execute("""SELECT 1 FROM m17_revision r
                JOIN m17_late l ON r.late_id=l.id JOIN m17_span s USING(branch,stream,stamp)
                WHERE r.version=? AND s.version=?""",(previous,row[2])).fetchone():
            raise ValueError("Parent belongs to a different window")
        if replacement["stream_id"] != row[0] or millis(replacement["event_time"]) != row[1]*1000:
            raise ValueError("Correction scope differs from the original")
        content = json.dumps(replacement,sort_keys=True,separators=(",",":"),allow_nan=False)
        version = sha256(json.dumps([previous,late_id,reason,content]).encode()).hexdigest()
        child = db.execute("SELECT version FROM m17_revision WHERE previous=?", (previous,)).fetchone()
        if child and child[0] != version:
            raise ValueError("Stale parent: another correction already exists")
        db.execute("INSERT OR IGNORE INTO m17_revision VALUES(?,?,?,?,?,?)",
                   (version,previous,late_id,now(),reason,content))
    return version
