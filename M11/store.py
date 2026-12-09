"""Durable, transactional GO-MO statistics for observations and forecast releases."""

from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import sqlite3


METRICS = ("flow", "occupancy", "speed")
TOTAL_COLUMNS = "samples,flow_sum,flow_n,occupancy_sum,occupancy_n,speed_sum,speed_n"
TOTALS_UPSERT = (
    f"INSERT INTO observed_total(stream,day,sid,{TOTAL_COLUMNS}) VALUES (?,?,?,?,?,?,?,?,?,?) "
    "ON CONFLICT(stream,day,sid) DO UPDATE SET "
    + ",".join(f"{key}=observed_total.{key}+excluded.{key}" for key in TOTAL_COLUMNS.split(","))
)
SCHEMA = """
CREATE TABLE IF NOT EXISTS minute_batch(
    revision INTEGER PRIMARY KEY, stream TEXT NOT NULL, event TEXT NOT NULL, day TEXT NOT NULL,
    checksum TEXT NOT NULL, marker TEXT NOT NULL UNIQUE, summary TEXT NOT NULL, UNIQUE(stream,event)
);
CREATE TABLE IF NOT EXISTS observation(
    stream TEXT NOT NULL, event TEXT NOT NULL, sid INTEGER NOT NULL,
    flow INTEGER, occupancy INTEGER, speed INTEGER, PRIMARY KEY(stream,sid,event)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS observed_total(
    stream TEXT NOT NULL, day TEXT NOT NULL, sid INTEGER NOT NULL, samples INTEGER NOT NULL,
    flow_sum INTEGER NOT NULL, flow_n INTEGER NOT NULL,
    occupancy_sum INTEGER NOT NULL, occupancy_n INTEGER NOT NULL,
    speed_sum INTEGER NOT NULL, speed_n INTEGER NOT NULL, PRIMARY KEY(stream,day,sid)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS forecast_release(
    id TEXT PRIMARY KEY, marker TEXT NOT NULL UNIQUE, origin TEXT NOT NULL, clean_as_of TEXT NOT NULL,
    ready_at TEXT NOT NULL, published_at TEXT NOT NULL, summary TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS forecast_origin ON forecast_release(origin,clean_as_of,ready_at,id);
CREATE TABLE IF NOT EXISTS forecast_point(
    id TEXT NOT NULL, sid INTEGER NOT NULL, horizon INTEGER NOT NULL, target TEXT NOT NULL,
    flow REAL NOT NULL, occupancy REAL NOT NULL, PRIMARY KEY(id,sid,horizon)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS forecast_horizon(
    id TEXT NOT NULL, horizon INTEGER NOT NULL, target TEXT NOT NULL,
    sensors INTEGER NOT NULL, flow_mean REAL NOT NULL, flow_min REAL NOT NULL, flow_max REAL NOT NULL,
    occupancy_mean REAL NOT NULL, occupancy_min REAL NOT NULL, occupancy_max REAL NOT NULL,
    PRIMARY KEY(id,horizon)
) WITHOUT ROWID;
"""


def connect(path):
    db = sqlite3.connect(path, timeout=10)
    db.row_factory = sqlite3.Row
    return db


def initialize(path):
    with closing(connect(path)) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.executescript(SCHEMA)


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def totals(samples):
    result = [len(samples), 0, 0, 0, 0, 0, 0]
    for _, *values in samples:
        for index, value in enumerate(values):
            if value is not None:
                result[1 + 2 * index] += value
                result[2 + 2 * index] += 1
    return result


def means(total):
    if total is None:
        total = [0] * 7
    result = {"samples": total[0]}
    for index, name in enumerate(METRICS):
        amount, count = total[1 + 2 * index:3 + 2 * index]
        result[name] = {"mean": amount / count if count else None, "valid": count, "sum": amount}
    return result


def apply_minute(db, metadata, samples):
    stream, event, day = (metadata[key] for key in ("stream", "event", "day_madrid"))
    with db:
        db.execute("BEGIN IMMEDIATE")
        existing = db.execute("SELECT checksum FROM minute_batch WHERE stream=? AND event=?", (stream, event)).fetchone()
        if existing is not None:
            if existing[0] != metadata["checksum"]:
                raise ValueError("A committed minute has a different checksum")
            return None
        overall = totals(samples)
        per_sensor = [(stream, day, row[0], *totals([row])) for row in samples]
        db.executemany(TOTALS_UPSERT, [(stream, day, -1, *overall), *per_sensor])
        db.executemany("INSERT INTO observation VALUES (?,?,?,?,?,?)",
                       ((stream, event, *row) for row in samples))
        summary = {**metadata, "metrics": means(overall), "published_utc": utc_now()}
        result = db.execute("INSERT INTO minute_batch(stream,event,day,checksum,marker,summary) VALUES (?,?,?,?,?,?)",
                            (stream, event, day, metadata["checksum"], metadata["marker"], json.dumps(summary)))
        return result.lastrowid


def apply_forecast(db, marker, manifest, table, ready_utc):
    ident = manifest["forecast_id"]
    identity = manifest["identity"]
    summary = {
        "id": ident, "origin_madrid": identity["forecast_origin"], "timezone": identity["timezone"],
        "model": identity["model"], "checkpoint_sha256": identity["checkpoint_sha256"],
        "sensors": identity["sensors"], "horizons": identity["horizon"], "rows": table.num_rows,
        "sensors_with_history": manifest["sensors_with_history"], "ready_utc": ready_utc,
    }
    columns = [table[name].to_pylist() for name in
               ("sensor_id", "horizon_min", "target_time", "pred_traffic_intensity", "pred_sensor_occupancy")]
    with db:
        db.execute("BEGIN IMMEDIATE")
        if db.execute("SELECT 1 FROM forecast_release WHERE id=?", (ident,)).fetchone():
            return False
        db.executemany("INSERT INTO forecast_point VALUES (?,?,?,?,?,?)",
                       ((ident, sid, step, target.isoformat(sep=" "), flow, occupancy)
                        for sid, step, target, flow, occupancy in zip(*columns, strict=True)))
        db.execute("""
            INSERT INTO forecast_horizon
            SELECT id,horizon,target,COUNT(*),AVG(flow),MIN(flow),MAX(flow),AVG(occupancy),MIN(occupancy),MAX(occupancy)
            FROM forecast_point WHERE id=? GROUP BY id,horizon,target
        """, (ident,))
        published = utc_now()
        summary["published_utc"] = published
        db.execute("INSERT INTO forecast_release VALUES (?,?,?,?,?,?,?)",
                   (ident, marker, identity["forecast_origin"], manifest["clean_as_of"], ready_utc, published,
                    json.dumps(summary)))
        return True


def observed(db, stream, sensor):
    streams = [row[0] for row in db.execute("SELECT stream FROM minute_batch GROUP BY stream ORDER BY MAX(revision) DESC")]
    if not streams:
        return {"streams": [], "latest": None, "sensor": None}
    stream = stream or streams[0]
    row = db.execute("SELECT event,day,summary FROM minute_batch WHERE stream=? ORDER BY event DESC LIMIT 1",
                     (stream,)).fetchone()
    if row is None:
        return {"streams": streams, "stream": stream, "latest": None, "sensor": None}
    event, day, latest = row
    daily = db.execute(f"SELECT {TOTAL_COLUMNS} FROM observed_total WHERE stream=? AND day=? AND sid=-1",
                       (stream, day)).fetchone()
    revision = db.execute("SELECT MAX(revision) FROM minute_batch WHERE stream=?", (stream,)).fetchone()[0]
    if sensor is None:
        default = db.execute("SELECT MIN(sid) FROM observed_total WHERE stream=? AND day=? AND sid>=0",
                             (stream, day)).fetchone()
        sensor = default[0]
    detail = None
    if sensor is not None:
        start = datetime.fromisoformat(event) - timedelta(minutes=14)
        recent = list(db.execute("""
            SELECT sid,flow,occupancy,speed,event FROM observation
            WHERE stream=? AND sid=? AND event BETWEEN ? AND ? ORDER BY event
        """, (stream, sensor, start.isoformat(), event)))
        latest_sample = db.execute("SELECT sid,flow,occupancy,speed,event FROM observation WHERE stream=? AND sid=? "
                                   "ORDER BY event DESC LIMIT 1", (stream, sensor)).fetchone()
        one_day = db.execute(f"SELECT {TOTAL_COLUMNS} FROM observed_total WHERE stream=? AND day=? AND sid=?",
                             (stream, day, sensor)).fetchone()
        delta = None
        if len(recent) >= 2:
            old, new = recent[-2:]
            if (new["event"] == event
                    and datetime.fromisoformat(new["event"]) - datetime.fromisoformat(old["event"]) == timedelta(minutes=1)
                    and old["flow"] is not None and new["flow"] is not None):
                delta = new["flow"] - old["flow"]
        detail = {
            "id": sensor,
            "latest": dict(latest_sample) if latest_sample is not None else None,
            "in_latest_batch": latest_sample is not None and latest_sample["event"] == event,
            "flow_delta_previous_minute": delta,
            "last_15_minutes": means(totals([tuple(row)[:4] for row in recent])),
            "day_metrics": means(one_day),
            "recent": [dict(row) for row in recent],
        }
    return {"streams": streams, "stream": stream, "revision": revision, "latest": json.loads(latest),
            "sensor": detail, "day_metrics": means(daily)}


def forecast(db, sensor, release_id=None):
    ordering = "ORDER BY origin DESC,clean_as_of DESC,ready_at DESC,id DESC"
    releases = [dict(row) for row in db.execute(f"SELECT id,origin FROM forecast_release {ordering}")]
    if not releases:
        return None
    ident = release_id or releases[0]["id"]
    result = db.execute("SELECT summary FROM forecast_release WHERE id=?", (ident,)).fetchone()
    if result is None:
        return {"releases": releases, "release": None}
    summary = result[0]
    if sensor is None:
        sensor = db.execute("SELECT MIN(sid) FROM forecast_point WHERE id=?", (ident,)).fetchone()[0]
    horizons = db.execute("SELECT horizon,target,sensors,flow_mean,flow_min,flow_max,occupancy_mean,"
                          "occupancy_min,occupancy_max FROM forecast_horizon WHERE id=? ORDER BY horizon", (ident,))
    points = db.execute("SELECT horizon,target,flow,occupancy FROM forecast_point WHERE id=? AND sid=? ORDER BY horizon",
                        (ident, sensor))
    return {"releases": releases, "release": json.loads(summary), "network": [dict(row) for row in horizons],
            "sensor": {"id": sensor, "points": [dict(row) for row in points]}}

