"""Persist G04 observations, then close complete network frames in UTC order."""
from datetime import datetime, timezone
import json
import math
from time import perf_counter

import numpy as np

from M09.common import MADRID, SLOT, VERSION, digest, encoded, irregular
from M10.batch import arrow_table
from M12.clients import FORECAST, PARTITIONS
from M13.events import UNITS, encode, instant
from M16.protocol import STEPS, STREAM, messages
from M17 import state


def stamp(tick):
    return datetime.fromtimestamp(tick * 900, timezone.utc)


def initialize(db, predictor):
    if predictor.history != STEPS or predictor.horizon != STEPS:
        raise ValueError("Expected 12 inputs and 12 outputs")
    db.executescript("""
    CREATE TABLE IF NOT EXISTS g05_stream(stream PRIMARY KEY, metadata, resolution, checkpoint, last, first);
    CREATE TABLE IF NOT EXISTS g05_clock(stream,p,tick,PRIMARY KEY(stream,p));
    CREATE TABLE IF NOT EXISTS g05_input(stream,tick,sid,eid,rate,occ,known,ms,
        PRIMARY KEY(stream,tick,sid)) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS g05_frame(stream,tick,version,matrix,ms,PRIMARY KEY(stream,tick));
    CREATE TABLE IF NOT EXISTS g05_run(stream,tick,summary,PRIMARY KEY(stream,tick));
    CREATE TABLE IF NOT EXISTS g05_offset(p PRIMARY KEY,n);
    CREATE TABLE IF NOT EXISTS g05_out(id INTEGER PRIMARY KEY,topic,k,payload);
    """)
    if db.execute("SELECT 1 FROM g05_stream WHERE checkpoint<>?", (predictor.version,)).fetchone():
        raise ValueError("W3 state belongs to a different checkpoint")


class Network:
    def __init__(self, db, predictor, threshold=0.8):
        self.threshold = threshold
        self.db = db
        self.model = predictor
        self.index = {int(s): i for i, s in enumerate(predictor.sensor_ids)}
        initialize(db, predictor)

    def stage(self, item, key, partition, ms):
        stream, sid = item["stream_id"], item["sensor_id"]
        eid, meta = item["event_id"], item["sensor_metadata_version"]
        at = instant(item["event_time"])
        resolution = item["source_interval_min"]
        if (item["schema_version"] != 1 or item["interval_min"] != 15 or resolution not in (1,15)
                or not STREAM.fullmatch(stream) or not VERSION.fullmatch(meta)
                or type(sid) is not int or not 0 <= sid <= 2147483647 or key != str(sid).encode()
                or item["units"] != UNITS or at.minute % 15 or item["event_time"] != at.isoformat()
                or item["window_end"] != (at + SLOT).isoformat()
                or digest(encode({k:v for k,v in item.items() if k != "event_id"})) != eid):
            raise ValueError("Invalid G04 record")
        pair = item["traffic_intensity"], item["sensor_occupancy"]
        for value, high in zip(pair, (2147483647, 100)):
            if value is not None and (type(value) not in (int,float) or not 0 <= value <= high):
                raise ValueError("Invalid G04 measurement")
        tick = int(at.timestamp()) // 900
        db = self.db
        current = db.execute("SELECT metadata,resolution,last FROM g05_stream WHERE stream=?", (stream,)).fetchone()
        if current is None:
            db.execute("INSERT INTO g05_stream VALUES(?,?,?,?,NULL,NULL)", (stream,meta,resolution,self.model.version))
        elif current[:2] != (meta,resolution):
            raise ValueError("Stream metadata or source interval changed")
        old = db.execute("SELECT eid FROM g05_input WHERE stream=? AND tick=? AND sid=?", (stream,tick,sid)).fetchone()
        if old:
            if old[0] != eid:
                raise ValueError("Conflicting G04 slot")
            return
        if current and current[2] is not None and tick <= current[2]:
            raise ValueError("Late G04 slot")
        db.execute("INSERT INTO g05_input VALUES(?,?,?,?,?,?,?,?)",
                   (stream,tick,sid,eid,*pair,sid in self.index,ms))
        db.execute("""INSERT INTO g05_clock VALUES(?,?,?)
                      ON CONFLICT(stream,p) DO UPDATE SET tick=max(tick,excluded.tick)""", (stream,partition,tick))

    def progress(self, info):
        self.db.execute("INSERT OR REPLACE INTO w3_progress VALUES(?,?)", (info["stream"], json.dumps(info)))

    def advance(self, stream, grace, through=None, now=None):
        """Yield after each durable decision so the worker can drain its outbox."""
        db = self.db
        meta, last, first = db.execute("SELECT metadata,last,first FROM g05_stream WHERE stream=?", (stream,)).fetchone()
        clocks = [r[0] for r in db.execute("SELECT tick FROM g05_clock WHERE stream=?", (stream,))]
        watermark = min(clocks)*900 if len(clocks) == PARTITIONS else -math.inf
        if now is not None and stream.startswith("sensor_"):
            watermark = max(watermark, now)
        pending = db.execute("""SELECT tick,SUM(known),COUNT(*)-SUM(known),MAX(ms) FROM g05_input
                                WHERE stream=? AND tick>? GROUP BY tick ORDER BY tick""",
                             (stream, last if last is not None else -2**60)).fetchall()
        for tick, received, outside, ms in pending:
            at = stamp(tick)
            history = db.execute("""SELECT tick,version,matrix,ms FROM g05_frame
                                    WHERE stream=? AND tick BETWEEN ? AND ? ORDER BY tick""",
                                 (stream,tick-STEPS+1,tick-1)).fetchall()
            # A missing quarter is a masked slot, not a shift in the time axis.
            if not history:
                first = tick
            slots = min(STEPS, tick-first+1)
            info = dict(stream=stream,event_time=at.isoformat(),slots=slots,received=received,
                        expected=len(self.index),outside=outside,coverage=None,metadata=meta)
            if (received < len(self.index) and watermark < (tick+1)*900 + grace
                    and (through is None or (tick+1)*900 > through)):
                with db:
                    self.progress(dict(info,state="waiting",slots=slots-1))
                break
            matrix = np.full((len(self.index),2), np.nan, dtype=np.float32)
            hashes = []
            for sid, eid, rate, occ in db.execute(
                    "SELECT sid,eid,rate,occ FROM g05_input WHERE stream=? AND tick=? ORDER BY sid", (stream,tick)):
                hashes.append(eid)
                if sid in self.index:
                    matrix[self.index[sid]] = rate, occ
            version = digest(encoded([stream,meta,tick,hashes]))
            frames = [*history, (tick,version,matrix.tobytes(),ms)]
            closed = state.now()
            parts = []
            if slots < STEPS:
                info["state"] = "warming"
            else:
                parts = self.infer(info, frames, tick)
            with db:
                state.finish(db,"G05",stream,tick*900,info.get("window_version",version),
                             info["coverage"],info.get("inference_ms"),closed)
                db.execute("INSERT INTO g05_frame VALUES(?,?,?,?,?)", (stream,*frames[-1]))
                db.execute("UPDATE g05_stream SET last=?,first=? WHERE stream=?", (tick,first,stream))
                for table in ("g05_input","g05_frame"):
                    db.execute(f"DELETE FROM {table} WHERE stream=? AND tick<?", (stream,tick-STEPS+2))
                for part in parts:
                    db.execute("INSERT INTO g05_out(topic,k,payload) VALUES(?,?,?)",
                               (FORECAST,part["forecast_id"],encoded(part)))
                self.progress(info)
                db.execute("INSERT INTO g05_run VALUES(?,?,?)", (stream,tick,json.dumps(info)))
            yield info

    def infer(self, info, frames, tick):
        origin = stamp(tick).astimezone(MADRID).replace(tzinfo=None)
        if any(irregular(origin+i*SLOT) for i in range(1-STEPS, STEPS+1)):
            info["state"] = "madrid"
            return []
        values = np.full((STEPS,len(self.index),2), np.nan, dtype=np.float32)
        versions = [None]*STEPS
        for label, version, matrix, ms in frames:
            offset = label-tick+STEPS-1
            values[offset] = np.frombuffer(matrix,dtype=np.float32).reshape(-1,2)
            versions[offset] = version
        valid = np.isfinite(values).all(axis=-1)
        info.update(coverage=float(valid.mean()), window_version=digest(encoded(versions)),
                    missing_slots=versions.count(None))
        if not valid.any() or info["coverage"] < self.threshold:
            info["state"] = "empty" if not valid.any() else "coverage"
            return []
        started = perf_counter()
        predictions = self.model.predict_at(values,origin)
        info["inference_ms"] = (perf_counter()-started)*1000
        table = arrow_table(origin,self.model.sensor_ids,predictions)
        parts = list(messages(table, stream_id=info["stream"], window_version=info["window_version"],
                              checkpoint_sha256=self.model.version, origin=origin,
                              as_of=datetime.fromtimestamp(max(r[3] for r in frames)/1000, timezone.utc),
                              sensors_with_history=int(valid.any(axis=0).sum()), observed_sensor_slots=int(valid.sum()),
                              metadata_version=info["metadata"]))
        info.update(state="queued", forecast_id=parts[0]["forecast_id"])
        return parts
