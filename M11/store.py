"""Durable, transactional GO-MO statistics for observations and forecast releases."""

from contextlib import closing
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
import sqlite3

from M17 import state


METRICS = ("flow", "occupancy", "speed")
TOTAL_COLUMNS = "samples,flow_sum,flow_n,occupancy_sum,occupancy_n,speed_sum,speed_n"
TOTALS_UPSERT = (
    f"INSERT INTO observed_total(stream,day,sid,{TOTAL_COLUMNS}) VALUES (?,?,?,?,?,?,?,?,?,?) "
    "ON CONFLICT(stream,day,sid) DO UPDATE SET "
    + ",".join(f"{key}=observed_total.{key}+excluded.{key}" for key in TOTAL_COLUMNS.split(","))
)
SCHEMA = """
CREATE TABLE IF NOT EXISTS stream_source(stream TEXT PRIMARY KEY, source TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS forecast_stream(id TEXT PRIMARY KEY, stream TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS w3_progress(stream TEXT PRIMARY KEY, summary TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS verified_hour(
    stream TEXT, start TEXT, version TEXT, summary TEXT NOT NULL, direct TEXT,
    PRIMARY KEY(stream,start)
);
CREATE TABLE IF NOT EXISTS minute_batch(
    revision INTEGER PRIMARY KEY, stream TEXT NOT NULL, event TEXT NOT NULL, day TEXT NOT NULL,
    checksum TEXT NOT NULL, marker TEXT NOT NULL UNIQUE, summary TEXT NOT NULL, UNIQUE(stream,event)
);
CREATE TABLE IF NOT EXISTS observation(
    stream TEXT NOT NULL, event TEXT NOT NULL, sid INTEGER NOT NULL,
    flow INTEGER, occupancy INTEGER, speed INTEGER, PRIMARY KEY(stream,sid,event)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS observation_time ON observation(stream,event);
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
CREATE TABLE IF NOT EXISTS m16_release(
    branch TEXT, id TEXT, total INTEGER, received INTEGER DEFAULT 0, manifest INTEGER DEFAULT 0,
    done INTEGER DEFAULT 0, PRIMARY KEY(branch,id));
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
        db.executescript(SCHEMA + state.SCHEMA)


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def configure(db, routes):
    with db:
        for stream, source in routes:
            if source not in ("auto", "hdfs", "kafka"):
                raise ValueError("Invalid M11 source")
            db.execute("INSERT OR REPLACE INTO stream_source VALUES (?,?)", (stream, source))


def selected(db, stream):
    row = db.execute("SELECT source FROM stream_source WHERE stream=?", (stream,)).fetchone()
    return row[0] if row else "auto"


def accepts(db, stream, source):
    return selected(db, stream) in ("auto", source)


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
    source = metadata.get("source", "hdfs")
    samples = sorted(samples)
    version = sha256(json.dumps([stream, event, 1, samples], separators=(",", ":")).encode()).hexdigest()
    with db:
        db.execute("BEGIN IMMEDIATE")
        if not accepts(db, stream, source):
            return None
        existing = db.execute("SELECT checksum,summary FROM minute_batch WHERE stream=? AND event=?", (stream, event)).fetchone()
        if existing is not None:
            old = json.loads(existing[1])
            if old.get("source", "hdfs") != source:
                saved = db.execute("SELECT sid,flow,occupancy,speed FROM observation "
                                   "WHERE stream=? AND event=? ORDER BY sid", (stream, event))
                if list(map(tuple, saved)) != list(map(tuple, samples)):
                    raise ValueError("Cross-source minute has a different checksum after normalization")
            elif existing[0] != metadata["checksum"] or old.get("data_version", version) != version:
                raise ValueError("A committed minute has a different checksum")
            return None
        overall = totals(samples)
        hour = datetime.fromisoformat(event).replace(minute=0).isoformat()
        db.execute("UPDATE verified_hour SET direct=NULL WHERE stream=? AND start=?", (stream, hour))
        per_sensor = [(stream, day, row[0], *totals([row])) for row in samples]
        db.executemany(TOTALS_UPSERT, [(stream, day, -1, *overall), *per_sensor])
        db.executemany("INSERT INTO observation VALUES (?,?,?,?,?,?)",
                       ((stream, event, *row) for row in samples))
        summary = dict(metadata, source=source, data_version=version, interval_min=1,
                       metrics=means(overall), published_utc=utc_now())
        if source == "kafka":
            expected = metadata["quality"].get("expected_sensors")
            state.finish(db, "G03", stream, state.millis(event)//1000, version,
                         len(samples)/expected if expected else None, finished=state.millis(summary["published_utc"]))
        result = db.execute("INSERT INTO minute_batch(stream,event,day,checksum,marker,summary) VALUES (?,?,?,?,?,?)",
                            (stream, event, day, metadata["checksum"], metadata["marker"], json.dumps(summary)))
        return result.lastrowid


def apply_forecast(db, marker, manifest, table, ready_utc):
    ident = manifest["forecast_id"]
    identity = manifest["identity"]
    stream = identity.get("stream_id", "M10")
    source = "kafka" if marker.startswith("kafka:") else "hdfs"
    summary = {
        "stream_id": stream, "source": source, "data_version": ident,
        "id": ident, "origin_madrid": identity["forecast_origin"], "timezone": identity["timezone"],
        "model": identity["model"], "checkpoint_sha256": identity["checkpoint_sha256"],
        "sensors": identity["sensors"], "horizons": identity["horizon"], "rows": table.num_rows,
        "sensors_with_history": manifest["sensors_with_history"], "ready_utc": ready_utc,
    }
    if manifest.get("schema_version") == 2:
        summary.update(stream_id=identity["stream_id"], window_version=identity["window_version"])
    columns = [table[name].to_pylist() for name in
               ("sensor_id", "horizon_min", "target_time", "pred_traffic_intensity", "pred_sensor_occupancy")]
    with db:
        db.execute("BEGIN IMMEDIATE")
        if not accepts(db, stream, source):
            return None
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
    streams.extend(r[0] for r in db.execute("SELECT stream FROM stream_source UNION SELECT stream FROM verified_hour")
                   if r[0] not in streams)
    if not streams:
        return {"streams": [], "latest": None, "sensor": None}
    stream = stream or streams[0]
    row = db.execute("SELECT event,day,summary FROM minute_batch WHERE stream=? ORDER BY event DESC LIMIT 1",
                     (stream,)).fetchone()
    if row is None:
        return {"streams": streams, "stream": stream, "latest": None, "sensor": None}
    event, day, latest = row
    latest = json.loads(latest)
    latest.setdefault("source", "hdfs")
    latest.setdefault("data_version", latest["checksum"])
    q = latest["quality"]
    latest["coverage"] = q["received_sensors"]/q["expected_sensors"] if q.get("expected_sensors") else None
    daily = db.execute(f"SELECT {TOTAL_COLUMNS} FROM observed_total WHERE stream=? AND day=? AND sid=-1",
                       (stream, day)).fetchone()
    revision = db.execute("SELECT MAX(revision) FROM minute_batch WHERE stream=?", (stream,)).fetchone()[0]
    if sensor is None:
        default = db.execute("SELECT MIN(sid) FROM observed_total WHERE stream=? AND day=? AND sid>=0",
                             (stream, day)).fetchone()
        sensor = default[0]
    detail = None
    if sensor is not None:
        end = datetime.fromisoformat(event)
        start = end - timedelta(minutes=59)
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
        windows = {}
        for minutes in (5, 15, 30, 60):
            lower = (end - timedelta(minutes=minutes-1)).isoformat()
            samples = [tuple(row)[:4] for row in recent if row["event"] >= lower]
            window = dict(means(totals(samples)), expected=minutes, received=len(samples),
                          coverage=len(samples)/minutes, start=lower, end=event)
            for metric in METRICS:
                window[metric]["coverage"] = window[metric]["valid"]/minutes
            windows[str(minutes)] = window
        detail = {
            "id": sensor,
            "latest": dict(latest_sample) if latest_sample is not None else None,
            "in_latest_batch": latest_sample is not None and latest_sample["event"] == event,
            "flow_delta_previous_minute": delta,
            "windows": windows,
            "last_15_minutes": windows["15"],
            "day_metrics": means(one_day),
            "recent": [dict(row) for row in recent if row["event"] >= (end-timedelta(minutes=14)).isoformat()],
        }
    return {"streams": streams, "stream": stream, "revision": revision, "latest": latest,
            "sensor": detail, "day_metrics": means(daily)}


def forecast(db, sensor, release_id=None, stream=None):
    ordering = "ORDER BY origin DESC,clean_as_of DESC,ready_at DESC,id DESC"
    releases = [dict(row) for row in db.execute(
        f"SELECT id,origin,COALESCE(json_extract(summary,'$.stream_id'),'M10') AS stream_id "
        f"FROM forecast_release {ordering}")]
    if not releases:
        return None
    choices = [r["id"] for r in releases if not stream or r["stream_id"] == stream]
    if not choices or (release_id and release_id not in choices):
        return {"releases": releases, "release": None}
    ident = release_id or choices[0]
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
    from M11.inputs import madrid_minute
    now = datetime.now(timezone.utc)
    def upcoming(rows):
        result = []
        for row in rows:
            target = madrid_minute(row["target"])
            if target.astimezone(timezone.utc) > now:
                result.append(dict(row, target_time=target.isoformat()))
        return result
    network, individual = list(map(dict, horizons)), list(map(dict, points))
    release = json.loads(summary)
    release.setdefault("source", "hdfs")
    release.setdefault("stream_id", "M10")
    release.setdefault("data_version", ident)
    release["age_seconds"] = max(0, int((now - datetime.fromisoformat(release["published_utc"])).total_seconds()))
    release["coverage"] = (release["sensors_with_history"]/release["sensors"]
                           if release.get("sensors") and release.get("sensors_with_history") is not None else None)
    release.update(forecast_origin=release["origin_madrid"], published_at=release["published_utc"])
    return {"releases": releases, "release": release, "network": network,
            "upcoming": {"network": upcoming(network), "points": upcoming(individual)},
            "sensor": {"id": sensor, "points": individual}}

