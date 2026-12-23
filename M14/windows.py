"""W1 and W2 share UTC minute keys. No processing-time clock for replay."""
from collections import Counter
from datetime import datetime, timezone
from itertools import groupby
import json
import math

from M09.common import MADRID, VERSION, digest
from M11.store import accepts, apply_minute
from M13.events import FIELDS, UNITS, encode, instant
from M17 import state


def timestamp(minute):
    return datetime.fromtimestamp(minute * 60, timezone.utc)


def stage(db, branch, event):
    interval = event["interval_min"]
    if branch == "G03" and interval != 1:
        return
    stream = event["stream_id"]
    minute = int(instant(event["event_time"]).timestamp()) // 60
    width = 1 if branch == "G03" else 15
    start = minute - minute % width
    key = branch, stream, event["sensor_id"], minute, interval
    old = db.execute("SELECT eid FROM m14_sample WHERE branch=? AND stream=? AND sid=? AND minute=? AND step=?", key).fetchone()
    if old:
        if old[0] != event["event_id"]:
            raise ValueError("clean_conflict")
        return
    closed = db.execute("SELECT boundary FROM m14_clock WHERE branch=? AND stream=?", (branch, stream)).fetchone()
    if closed and start + width <= closed[0]:
        raise ValueError("late_after_close")
    db.execute("INSERT INTO m14_sample VALUES(?,?,?,?,?,?,?,?,?,?)",
               (*key, start, event["event_id"], *(event[k] for k in FIELDS)))
    if branch == "G03":
        reasons = [r for q in event["quality"].values() for r in q["reasons"]]
        db.execute("INSERT INTO m14_quality VALUES(?,?,?,?)", (stream, minute, event["sensor_id"], json.dumps(reasons)))
    db.execute("""INSERT INTO m14_clock VALUES(?,?,?,-1)
                  ON CONFLICT(branch,stream) DO UPDATE SET latest=max(latest,excluded.latest)""",
               (branch, stream, minute))


def minute_batch(db, stream, start, rows, expected):
    at = timestamp(start)
    local = at.astimezone(MADRID)
    samples = [(r["sid"], r["flow"], r["occ"], r["speed"]) for r in rows]
    reasons = Counter(reason for row in db.execute("SELECT reasons FROM m14_quality WHERE stream=? AND minute=?",
                                                    (stream, start)) for reason in json.loads(row[0]))
    quality = dict(input_rows=len(samples), received_sensors=len(samples), expected_sensors=expected,
                   missing_sensors=None if expected is None else max(0, expected-len(samples)), duplicate_rows=0,
                   unexpected_sensor_rows=0, conflicting_sensors=0, malformed_rows=0,
                   invalid_measure_cells=reasons["out_of_range"],
                   missing_measure_cells=reasons["missing"]+reasons["speed_unknown"],
                   unqualified_rows=sum(all(x is None for x in s[1:]) for s in samples), reasons=dict(reasons))
    meta = dict(stream=stream, event=at.isoformat(), day_madrid=str(local.date()), time_madrid=local.isoformat(),
                marker=f"kafka:{stream}:{start}", checksum=digest(encode(samples)), source="kafka",
                interval_min=1, quality=quality)
    apply_minute(db, meta, samples)


# GO-MO M03 snapshot sqoop_daa556f2647ede7977bd2b0c. Override when switching catalogs.
DEFAULT_METADATA = "65e92243df402c9a3f2aca1c77d9a50e0d08e9727a3521643fee81883bdcf7b3"


def quarter(stream, start, rows, threshold, metadata=DEFAULT_METADATA):
    if not VERSION.fullmatch(metadata):
        raise ValueError("Invalid M03 metadata version")
    first = rows[0]
    expected = 15 // first["step"]
    out = dict(schema_version=1, stream_id=stream, sensor_id=first["sid"], interval_min=15,
               sensor_metadata_version=metadata, source_interval_min=first["step"], event_time=timestamp(start).isoformat(),
               window_end=timestamp(start+15).isoformat(), units=UNITS, expected=expected, received=len(rows),
               valid={}, coverage={}, input_sha256=digest(encode([r["eid"] for r in rows])))
    for name, column in zip(FIELDS, ("flow", "occ", "speed")):
        values = [r[column] for r in rows if r[column] is not None]
        n = len(values)
        out["valid"][name] = n
        out["coverage"][name] = n / expected
        out[name] = None
        if n and n / expected >= threshold:
            out[name] = values[0] if expected == 1 else math.floor(math.fsum(values)/n + 0.5)
    out["event_id"] = digest(encode(out))
    return out


def confirmed_end(db, stream, latest):
    """Only advance the final minute when G01 and M08 prove the complete hour."""
    if latest % 60 != 59:
        return latest
    start = latest - 59
    row = db.execute("SELECT summary FROM verified_hour WHERE stream=? AND start=?",
                     (stream,timestamp(start).isoformat())).fetchone()
    source = json.loads(row[0]).get("source") if row else None
    if not source or source["interval_min"]!=1 or source["stream_id"]!=stream:
        return latest
    counts = db.execute("""SELECT sid,count(*) FROM m14_sample WHERE branch='G03' AND stream=?
        AND step=1 AND minute BETWEEN ? AND ? GROUP BY sid ORDER BY sid""",(stream,start,latest)).fetchall()
    if len(counts)!=source["sensor_count"] or any(n!=60 for _,n in counts):
        return latest
    return latest+1 if digest(encode([sid for sid,_ in counts]))==source.get("sensor_hash") else latest


def complete_grid(db, branch, stream, boundary, grid):
    """For a finite minute replay, never advance past a lagging partition."""
    first, until, ids = grid
    sensors = set(json.loads(ids))
    start = max(first, boundary)
    rows = db.execute("""SELECT minute,sid FROM m14_sample WHERE branch=? AND stream=?
                         AND step=1 AND start>=? AND minute<? ORDER BY minute""",
                      (branch,stream,start,until))
    for minute, records in groupby(rows, lambda row: row[0]):
        if minute != start or {r[1] for r in records} != sensors:
            break
        start += 1
    return start, len(sensors)


def close(db, branch, emit, *, grace=0, threshold=0, through=None, expected=None, now=None,
          metadata=DEFAULT_METADATA, only_stream=None):
    width = 1 if branch == "G03" else 15
    clocks = db.execute("SELECT stream,latest,boundary FROM m14_clock WHERE branch=?", (branch,)).fetchall()
    for stream, latest, boundary in clocks:
        if only_stream is not None and stream != only_stream:
            continue
        if branch == "G03" and not accepts(db, stream, "kafka"):
            continue
        progress = latest
        if branch=="G03" and not grace and boundary<=latest:
            progress = confirmed_end(db,stream,latest)
        if now is not None and stream.startswith("sensor_"):
            progress = max(progress, now)
        if through and through[0] == stream:
            progress = max(progress, through[1])
        limit = progress - grace
        grid = db.execute("SELECT first,until,ids FROM m14_grid WHERE stream=?", (stream,)).fetchone()
        size = expected
        if grid:
            if boundary >= grid[1]:
                continue
            limit, size = complete_grid(db, branch, stream, boundary, grid)
        limit -= limit % width
        if limit <= boundary:
            continue
        # G03 shares its WAL with G05/G06/M11. Exhaust each read before apply_minute
        # begins a write, so a concurrent commit cannot invalidate a live cursor.
        starts = db.execute("""SELECT DISTINCT start FROM m14_sample
            WHERE branch=? AND stream=? AND start>=? AND start<? ORDER BY start""",
                            (branch, stream, boundary, limit)).fetchall()
        with db:
            for (start,) in starts:
                block = db.execute("""SELECT * FROM m14_sample WHERE branch=? AND stream=? AND start=?
                                      ORDER BY sid,step,minute""", (branch,stream,start)).fetchall()
                if branch == "G03":
                    minute_batch(db, stream, start, block, size)
                else:
                    hashes = []
                    coverage = 0
                    for _, sensor in groupby(block, lambda r: (r["sid"], r["step"])):
                        item = quarter(stream, start, list(sensor), threshold, metadata)
                        emit(item)
                        hashes.append(item["event_id"])
                        coverage += item["coverage"]["traffic_intensity"]
                    state.finish(db, branch, stream, start*60, digest(encode(hashes)), coverage/len(hashes))
            db.execute("UPDATE m14_clock SET boundary=? WHERE branch=? AND stream=?", (limit, branch, stream))
