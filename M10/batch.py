"""Run and publish one M10 forecast from an M07 _CLEAN_READY marker."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from importlib.resources import files
import json
import os
from pathlib import Path
from pickle import UnpicklingError
import re
import subprocess
import sys
from threading import Lock, local
from time import perf_counter
from urllib.parse import urlsplit
from uuid import uuid4

import numpy as np
import pyarrow as pa
from pyarrow import orc
import torch

from M03.sensor_metadata import dfs, exists
from M09.common import SLOT, VERSION, digest, encoded, slot, wall
from M10.inference import DEFAULT_CHECKPOINT, MODEL_FORMAT, Predictor
from M10.inputs import CATALOG, SHELL_READS, WebReads, hdfs_path, prepare


OUT = "/gomo/forecast"
DATABASE = "gomo_forecast"
TABLE = "traffic_predictions"
READY = "_FORECAST_READY"
FILE = "predictions.orc"
MINUTES = int(SLOT.total_seconds() // 60)
FIELDS = (
    ("forecast_origin", "timestamp", pa.timestamp("ns")),
    ("target_time", "timestamp", pa.timestamp("ns")),
    ("horizon_min", "int", pa.int32()),
    ("sensor_id", "int", pa.int32()),
    ("pred_traffic_intensity", "double", pa.float64()),
    ("pred_sensor_occupancy", "double", pa.float64()),
)
SCHEMA = pa.schema([(name, arrow) for name, _, arrow in FIELDS])
RUN_ERRORS = (OSError, ValueError, RuntimeError, KeyError, UnpicklingError, subprocess.CalledProcessError)


def hive(query):
    from M05.clean import hive as run_hive
    return run_hive(query)


def arrow_table(origin, ids, predictions):
    count = predictions.shape[0]
    size = len(ids)
    return pa.Table.from_arrays([
        pa.array([origin] * (size * count), type=pa.timestamp("ns")),
        pa.array(np.repeat(np.array([origin + step * SLOT for step in range(1, count + 1)],
                                    dtype="datetime64[ns]"), size)),
        pa.array(np.repeat(np.arange(1, count + 1, dtype=np.int32) * MINUTES, size)),
        pa.array(np.tile(ids, count)),
        pa.array(predictions[:, :, 0].ravel().astype(np.float64)),
        pa.array(predictions[:, :, 1].ravel().astype(np.float64)),
    ], schema=SCHEMA)


def forecast_table(content, identity, sensor_ids=None):
    reader = orc.ORCFile(pa.BufferReader(content))
    size, count = identity["sensors"], identity["horizon"]
    if reader.schema != SCHEMA or reader.compression != "SNAPPY" or reader.nrows != size * count:
        raise ValueError("Invalid Forecast ORC schema, compression or row count")
    table = reader.read()
    if any(column.null_count for column in table.itercolumns()):
        raise ValueError("Forecast ORC has null fields")
    origin, target, horizon, sensors, rate, occupancy = [column.to_numpy() for column in table.itercolumns()]
    anchor = np.datetime64(slot(identity["forecast_origin"]), "ns")
    expected_horizon = np.repeat(np.arange(1, count + 1) * MINUTES, size)
    ids = sensors[:size]
    if (len(np.unique(ids)) != size or np.any(ids < 0)
            or (sensor_ids is not None and not np.array_equal(ids, sensor_ids))
            or not np.array_equal(sensors, np.tile(ids, count))
            or not np.all(origin == anchor) or not np.array_equal(horizon, expected_horizon)
            or not np.array_equal(target, anchor + expected_horizon.astype("timedelta64[m]"))
            or not np.isfinite(rate).all() or np.any(rate < 0)
            or not np.isfinite(occupancy).all() or np.any((occupancy < 0) | (occupancy > 100))):
        raise ValueError("Forecast ORC fails sensor, horizon or prediction checks")
    return table


def checked_orc(content, identity, sensor_ids=None):
    table = forecast_table(content, identity, sensor_ids)
    return {"bytes": len(content), "sha256": digest(content), "rows": table.num_rows}


def write_once(path, content):
    if exists(path):
        return False
    parent = path.rsplit("/", 1)[0]
    temp = f"{parent}/.m10-{uuid4().hex}"
    try:
        dfs("-put", "-", temp, data=content)
        # The destination is a file, so a concurrent rename cannot nest its payload.
        dfs("-mv", temp, path)
        return True
    except subprocess.CalledProcessError:
        dfs("-rm", "-f", temp)
        if not exists(path):
            raise
        return False


def table_name(database):
    if not re.fullmatch(r"[a-z][a-z0-9_]{0,63}", database):
        raise ValueError(f"Invalid forecast database: {database}")
    return f"{database}.{TABLE}"


def register(root, database, location, forecast_id):
    table = table_name(database)
    schema = ", ".join(f"{name} {kind}" for name, kind, _ in FIELDS)
    hive(f"""
CREATE DATABASE IF NOT EXISTS {database};
CREATE EXTERNAL TABLE IF NOT EXISTS {table} ({schema})
PARTITIONED BY (forecast_id STRING) STORED AS ORC LOCATION '{root}'
TBLPROPERTIES ('orc.compress'='SNAPPY', 'external.table.purge'='false');
""")
    desc = (row.split("\t", 2) for row in hive(f"DESCRIBE {table};").splitlines())
    columns = [(fields[0].strip(), fields[1].strip()) for fields in desc
               if len(fields) >= 2 and fields[0].strip() and not fields[0].lstrip().startswith("#")]
    expected = [(name, kind) for name, kind, _ in FIELDS] + [("forecast_id", "string")]
    if columns not in (expected, [*expected, expected[-1]]):
        raise ValueError(f"Forecast Hive table has a different schema: {columns}")
    selector = f"PARTITION (forecast_id='{forecast_id}')"
    desc = hive(f"""
ALTER TABLE {table} ADD IF NOT EXISTS {selector} LOCATION '{location}';
DESCRIBE FORMATTED {table} {selector};
""")
    locations = [urlsplit(line.split("\t")[1].strip()).path
                 for line in desc.splitlines() if line.lstrip().startswith("Location:")]
    if locations != [location]:
        raise ValueError(f"Forecast Hive partition points to a different location: {locations}")


def read_forecast(marker):
    if not hdfs_path(marker).endswith(f"/{READY}"):
        raise ValueError(f"Expected a {READY} marker")
    parent = marker.rsplit("/", 1)[0]
    content = dfs("-cat", f"{parent}/manifest.json")
    manifest = json.loads(content)
    identity = manifest["identity"]
    forecast_id = digest(encoded(identity))
    location = f"{parent}/data"
    if manifest["schema_version"] == 2:
        from M16.protocol import validate
        validate(identity)
        if (manifest["clean_as_of"] != identity["clean_as_of"]
                or manifest["sensors_with_history"] != identity["sensors_with_history"]):
            raise ValueError("Inconsistent stream forecast manifest")
    if (manifest["schema_version"] not in (1, 2) or manifest["status"] != "published"
            or manifest["forecast_id"] != forecast_id or not parent.endswith(f"/forecast_id={forecast_id}")
            or manifest["orc_location"] != location or not VERSION.fullmatch(identity["checkpoint_sha256"])
            or dfs("-cat", marker).strip() != digest(content).encode()):
        raise ValueError("Invalid forecast manifest or publication marker")
    orc_bytes = dfs("-cat", f"{location}/{FILE}")
    recorded = manifest["file"]
    if (set(recorded) != {"bytes", "sha256", "rows"} or len(orc_bytes) != recorded["bytes"]
            or digest(orc_bytes) != recorded["sha256"]):
        raise ValueError("Published Forecast ORC differs from the manifest")
    table = forecast_table(orc_bytes, identity)
    if table.num_rows != recorded["rows"]:
        raise ValueError("Published Forecast ORC differs from the manifest")
    return manifest, table


def verify_ready(marker):
    manifest, _ = read_forecast(marker)
    return manifest


def run(marker, checkpoint, root, database, catalog, device, *, reader=SHELL_READS, timings=False,
        load_predictor=None, hive_lock=None):
    started = perf_counter()
    hdfs_path(root)
    table = table_name(database)
    predictor = Predictor.load(checkpoint, device) if load_predictor is None else load_predictor()
    loaded = perf_counter()
    window = prepare(marker, catalog, predictor.sensor_ids, predictor.history, predictor.horizon, reader)
    prepared = perf_counter()
    valid = np.isfinite(window.values).all(axis=-1)
    identity = {
        "model": MODEL_FORMAT, "checkpoint_sha256": predictor.version,
        "forecast_origin": wall(window.origin), "timezone": "Europe/Madrid",
        "history": predictor.history, "horizon": predictor.horizon, "sensors": int(predictor.sensor_ids.size),
        "sensor_snapshot_id": window.snapshot, "sensor_metadata_version": window.metadata_version,
        "sources": window.sources,
    }
    forecast_id = digest(encoded(identity))
    parent = f"{root}/forecast_id={forecast_id}"
    location = f"{parent}/data"
    ready = f"{parent}/{READY}"
    path = f"{location}/{FILE}"
    manifest_path = f"{parent}/manifest.json"
    reused = reader.exists(path)
    model_started = None
    publishing = perf_counter()
    if not reused:
        if (reader.exists(manifest_path) or reader.exists(ready)) and not reader.exists(path):
            raise ValueError("A committed forecast release is missing its ORC")
        model_started = perf_counter()
        predictions = predictor.predict_at(window.values, window.origin)
        publishing = perf_counter()
        sink = pa.BufferOutputStream()
        orc.write_table(arrow_table(window.origin, predictor.sensor_ids, predictions), sink, compression="snappy")
        content = sink.getvalue().to_pybytes()
        checked_orc(content, identity, predictor.sensor_ids)
        dfs("-mkdir", "-p", location)
        reused = not write_once(path, content)

    info = checked_orc(dfs("-cat", path), identity, predictor.sensor_ids)
    manifest = {
        "schema_version": 1, "status": "published", "forecast_id": forecast_id, "identity": identity,
        "clean_as_of": window.availability.isoformat(), "missing_hours": window.missing_hours,
        "observed_sensor_slots": int(valid.sum()), "possible_sensor_slots": int(valid.size),
        "sensors_with_history": int(valid.any(axis=0).sum()), "sensors_at_origin": int(valid[-1].sum()),
        "hive_table": table, "orc_location": location, "file": info,
    }
    content = encoded(manifest)
    write_once(manifest_path, content)
    if dfs("-cat", manifest_path) != content:
        raise ValueError("An existing forecast release has different input or ORC evidence")
    with hive_lock or nullcontext():
        register(root, database, location, forecast_id)
    marker_bytes = (digest(content) + "\n").encode()
    write_once(ready, marker_bytes)
    if dfs("-cat", ready) != marker_bytes:
        raise ValueError("An existing forecast marker has a different manifest checksum")
    finished = perf_counter()
    result = {"status": "published", "forecast_id": forecast_id, "ready": ready, "rows": info["rows"],
              "origin": identity["forecast_origin"], "hive_table": table,
              "sensors_with_history": manifest["sensors_with_history"], "reused": reused}
    if timings:
        result["timings_s"] = {
            "load_checkpoint": loaded - started,
            "prepare_clean": prepared - loaded,
            "before_model": None if model_started is None else model_started - started,
            "inference": None if model_started is None else publishing - model_started,
            "publish": finished - publishing,
            "total": finished - started,
        }
    return result


def run_many(markers, checkpoint, root, database, catalog, device, *, reader, timings, max_workers):
    markers = list(dict.fromkeys(markers))
    checkpoint_bytes = checkpoint.read_bytes()
    checkpoint_lock = Lock()
    hive_lock = Lock()
    state = local()
    workers_started = 0

    def load_predictor():
        nonlocal workers_started
        if not hasattr(state, "predictor"):
            # PyTorch's weights-only allowlist is shared across threads.
            with checkpoint_lock:
                state.predictor = Predictor.from_bytes(checkpoint_bytes, device)
                workers_started += 1
                state.worker = workers_started
        return state.predictor

    def work(marker, queued_at):
        started = perf_counter()
        try:
            result = run(marker, checkpoint, root, database, catalog, device, reader=reader, timings=timings,
                         load_predictor=load_predictor, hive_lock=hive_lock)
        except RUN_ERRORS as exc:
            result = {"status": "error", "error": str(exc)}
        return {"clean_ready": marker, "worker": getattr(state, "worker", None),
                "queue_wait_s": started - queued_at, **result}

    queued_at = perf_counter()
    with ThreadPoolExecutor(max_workers=min(max_workers, len(markers))) as pool:
        futures = [pool.submit(work, marker, queued_at) for marker in markers]
        results = [future.result() for future in futures]
    return {"status": "error" if any(item["status"] == "error" for item in results) else "published",
            "workers_started": workers_started, "results": results}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    produce = modes.add_parser("run", help="Prepare, infer, and publish forecasts")
    produce.add_argument("--ready", required=True, action="append",
                         help="HDFS path to M07 _CLEAN_READY. Repeat to queue multiple forecasts.")
    produce.add_argument("--checkpoint", type=Path, default=DEFAULT_CHECKPOINT,
                         help="Local checkpoint (default: model_du_bao/best_model.pt)")
    produce.add_argument("--catalog", default=CATALOG, help="M07 Clean catalog root")
    produce.add_argument("--root", default=OUT, help="Forecast HDFS root")
    produce.add_argument("--database", default=DATABASE, help="Forecast Hive database")
    produce.add_argument("--device", choices=("cpu", "cuda"), default="cpu")
    produce.add_argument("--threads", type=int, default=1, help="PyTorch intra-op CPU threads")
    produce.add_argument("--max-workers", type=int, choices=(1, 2, 3),
                         help="Maximum model copies for multiple windows. Default: 3 on CPU, 1 on CUDA.")
    produce.add_argument("--webhdfs", default=os.environ.get("GOMO_FORECAST_WEBHDFS"),
                         help="WebHDFS endpoint for input reads and output probes. Empty value uses hdfs dfs.")
    produce.add_argument("--timings", action="store_true", help="Include elapsed seconds for each M10 phase")
    verify = modes.add_parser("verify-ready", help="Verify a published manifest and its ORC")
    verify.add_argument("--marker", required=True, help="HDFS path to _FORECAST_READY")
    args = parser.parse_args(argv)
    try:
        if "TZDIR" not in os.environ and not Path("/usr/share/zoneinfo/GMT").is_file():
            os.environ["TZDIR"] = str(files("tzdata").joinpath("zoneinfo"))
        if args.mode == "verify-ready":
            result = verify_ready(args.marker)
        else:
            if args.threads < 1:
                parser.error("--threads must be positive")
            torch.set_num_threads(args.threads)
            reader = WebReads(args.webhdfs) if args.webhdfs else SHELL_READS
            arguments = (args.checkpoint, args.root, args.database, args.catalog, args.device)
            if len(args.ready) == 1:
                result = run(args.ready[0], *arguments, reader=reader, timings=args.timings)
            else:
                limit = args.max_workers or (1 if args.device == "cuda" else 3)
                result = run_many(args.ready, *arguments, reader=reader, timings=args.timings, max_workers=limit)
    except RUN_ERRORS as exc:
        print(f"M10: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, ensure_ascii=False, sort_keys=True), flush=True)
    return int(result.get("status") == "error")


if __name__ == "__main__":
    raise SystemExit(main())
