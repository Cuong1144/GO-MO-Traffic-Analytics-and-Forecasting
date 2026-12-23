"""Independent G06 and G07 durable assemblers and publication targets."""
import json
from contextlib import nullcontext
from time import perf_counter

import numpy as np
import pyarrow as pa
from pyarrow import orc

from M03.sensor_metadata import dfs
from M09.common import digest, encoded, slot
from M10 import batch
from M11.store import accepts, apply_forecast, utc_now
from M16.protocol import STEPS, inspect
from M17 import state
from M09.common import MADRID


def initialize(db):
    db.executescript("""
    CREATE TABLE IF NOT EXISTS m16_piece(
        branch TEXT, id TEXT, idx INTEGER, hash TEXT, payload BLOB, PRIMARY KEY(branch,id,idx));
    """)


def stage(db, branch, item):
    index = inspect(item)
    fid, total = item["forecast_id"], item["part_count"]
    payload = encoded(item)
    key = (branch, fid)
    with nullcontext() if db.in_transaction else db:
        db.execute("INSERT OR IGNORE INTO m16_release(branch,id,total) VALUES (?,?,?)", (*key, total))
        db.execute("INSERT OR IGNORE INTO m17_sink(branch,id,started) VALUES(?,?,?)", (*key,state.now()))
        if index == -1 and branch == "G06":
            db.execute("INSERT OR IGNORE INTO forecast_stream VALUES (?,?)", (fid, item["identity"]["stream_id"]))
        saved = db.execute("SELECT total FROM m16_release WHERE branch=? AND id=?", key).fetchone()
        if saved[0] != total:
            raise ValueError("Conflicting part count")
        previous = db.execute("SELECT hash FROM m16_piece WHERE branch=? AND id=? AND idx=?", (*key, index)).fetchone()
        if previous:
            if previous[0] != digest(payload):
                raise ValueError("Conflicting forecast part")
            return
        db.execute("INSERT INTO m16_piece VALUES (?,?,?,?,?)", (*key, index, digest(payload), payload))
        db.execute("UPDATE m16_release SET received=received+?, manifest=manifest+? WHERE branch=? AND id=?",
                   (int(index >= 0), int(index == -1), *key))


def assemble(db, branch, fid, predictor):
    parts = db.execute("SELECT idx,hash,payload FROM m16_piece WHERE branch=? AND id=? ORDER BY idx", (branch, fid))
    def checked(row):
        idx, checksum, payload = row
        item = json.loads(payload)
        if digest(payload) != checksum or item["forecast_id"] != fid or inspect(item) != idx:
            raise ValueError("Staged forecast changed")
        return item
    identity = checked(next(parts))["identity"]
    ids = predictor.sensor_ids
    if (identity["checkpoint_sha256"] != predictor.version or identity["sensors"] != len(ids)
            or predictor.horizon != STEPS or predictor.history != STEPS):
        raise ValueError("M15 checkpoint mismatch")
    values = np.empty((STEPS, len(ids), 2), dtype=np.float64)
    pos = 0
    for index, row in enumerate(parts):
        item = checked(row)
        if item["part_index"] != index or item["checksum"] != identity["checksums"][index]:
            raise ValueError("Part not in manifest")
        for sid, horizon, flow, occ in item["rows"]:
            step, sensor = divmod(pos, len(ids))
            if (type(sid) is not int or sid != ids[sensor] or type(horizon) is not int
                    or step >= STEPS or horizon != (step+1)*15
                    or type(flow) not in (int, float) or type(occ) not in (int, float)
                    or not (0 <= flow < float("inf") and 0 <= occ <= 100)):
                raise ValueError("Invalid forecast key, order or value")
            values[step, sensor] = flow, occ
            pos += 1
    if pos != identity["rows"]:
        raise ValueError("Incomplete forecast grid")
    table = batch.arrow_table(slot(identity["forecast_origin"]), ids, values)
    manifest = dict(schema_version=2, status="published", identity=identity, forecast_id=fid,
                    clean_as_of=identity["clean_as_of"], sensors_with_history=identity["sensors_with_history"])
    return manifest, table


def archive(manifest, table, ids, root, database):
    batch.hdfs_path(root)
    fid = manifest["forecast_id"]
    parent = f"{root}/forecast_id={fid}"
    location = f"{parent}/data"
    sink = pa.BufferOutputStream()
    orc.write_table(table, sink, compression="snappy")
    content = sink.getvalue().to_pybytes()
    info = batch.checked_orc(content, manifest["identity"], ids)
    meta = encoded(dict(manifest, file=info, orc_location=location, hive_table=batch.table_name(database)))
    dfs("-mkdir", "-p", location)
    for path, payload in ((f"{location}/{batch.FILE}", content), (f"{parent}/manifest.json", meta)):
        batch.write_once(path, payload)
        if dfs("-cat", path) != payload:
            raise ValueError(f"Archive conflict at {path}")
    batch.register(root, database, location, fid)
    marker = f"{parent}/{batch.READY}"
    checksum = (digest(meta) + "\n").encode()
    batch.write_once(marker, checksum)
    if dfs("-cat", marker) != checksum:
        raise ValueError("Invalid Forecast marker")
    return marker


def drain(db, branch, predictor, root=batch.OUT, database=batch.DATABASE):
    ready = db.execute("SELECT id FROM m16_release WHERE branch=? AND manifest=1 AND received=total AND done=0",
                       (branch,)).fetchall()
    for (fid,) in ready:
        if branch == "G06":
            payload = db.execute("SELECT payload FROM m16_piece WHERE branch=? AND id=? AND idx=-1",
                                 (branch, fid)).fetchone()[0]
            if not accepts(db, json.loads(payload)["identity"]["stream_id"], "kafka"):
                continue
        manifest, table = assemble(db, branch, fid, predictor)
        started = perf_counter()
        if branch == "G06":
            if apply_forecast(db, "kafka:" + fid, manifest, table, utc_now()) is None:
                continue
        elif branch == "G07":
            archive(manifest, table, predictor.sensor_ids, root, database)
        else:
            raise ValueError(branch)
        with db:
            identity = manifest["identity"]
            stamp = int(slot(identity["forecast_origin"]).replace(tzinfo=MADRID).timestamp())
            finished = state.now()
            if branch == "G06":
                published = db.execute("SELECT published_at FROM forecast_release WHERE id=?", (fid,)).fetchone()
                finished = state.millis(published[0])
            db.execute("""UPDATE m17_sink SET stream=?,stamp=?,finished=?,work_ms=? WHERE branch=? AND id=?""",
                       (identity["stream_id"],stamp,finished,(perf_counter()-started)*1000,branch,fid))
            db.execute("UPDATE m16_release SET done=1 WHERE branch=? AND id=?", (branch, fid))
            db.execute("UPDATE m16_piece SET payload=NULL WHERE branch=? AND id=?", (branch, fid))
        print(branch, "published", fid, table.num_rows, flush=True)
