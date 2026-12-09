"""Recover an as-of GO-MO batch and publish a verified immutable Snappy ORC release."""

import argparse
from collections import Counter, defaultdict
from contextlib import redirect_stdout
from decimal import Decimal
import fcntl
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from uuid import uuid4

import numpy as np
import torch

from M03.sensor_metadata import dfs, exists
from M05.clean import TEZ, verify_files
from M09.common import FILL_REASONS, GAPS, GROUPS, METRICS, SLOT, UPPER, VERSION, WINDOW, digest, encoded, irregular, labels, slot, wall
from M09.model import FILES, load_weights, normalized, original_units, package
from M09.prepare import SQL_NAME, activity, capabilities, copy_clean, hive, load_request, path, prepare_grid, read_sources
from M09.release import RESULT_COLUMNS, read_ready, read_release, relative_files

KEY_COLS = ", ".join(name for name, _ in RESULT_COLUMNS)
ORC_SCHEMA = ", ".join(f"{name} {kind}" for name, kind in RESULT_COLUMNS)
MODELS = "/gomo/models/graph_wavenet"
RESULTS = "/gomo/recovered"


def manifest_from(path_or_file):
    if path_or_file.startswith("/gomo/"):
        return json.loads(dfs("-cat", path(path_or_file)))
    return json.loads(Path(path_or_file).read_bytes())


def download_model(version, work):
    if not VERSION.fullmatch(version):
        raise ValueError("Invalid model version")
    location = f"{MODELS}/version={version}"
    dfs("-get", *(f"{location}/{name}" for name in (*FILES, "manifest.json")), str(work))
    return work


def register_model(folder):
    manifest, _, _ = package(folder)
    version = manifest["model_version"]
    destination = f"{MODELS}/version={version}"
    with open(f"/var/lib/gomo/.m09-model-{version}.lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if not exists(destination):
            staging = f"{MODELS}/.staging-{uuid4().hex}"
            dfs("-mkdir", "-p", staging)
            dfs("-put", *(str(folder / name) for name in (*FILES, "manifest.json")), staging)
            for name in (*FILES, "manifest.json"):
                if (folder / name).read_bytes() != dfs("-cat", f"{staging}/{name}"):
                    raise RuntimeError(f"Model bytes differ after upload: {name}")
            dfs("-mv", staging, destination)
        else:
            with TemporaryDirectory(prefix="gomo-m09-model-") as temp:
                package(download_model(version, Path(temp)), version)
    return {"model_version": version, "path": destination}


def segments(dates, ready):
    lo = None
    for i, dt in enumerate(dates):
        usable = dt.replace(minute=0) in ready and not irregular(dt)
        if usable and lo is None:
            lo = i
        if not usable and lo is not None:
            yield lo, i
            lo = None
    if lo is not None:
        yield lo, len(dates)


def plan_windows(dates, hours, observed, reasons, start, end):
    planned = defaultdict(list)
    allowed = np.isin(reasons, list(FILL_REASONS))
    simultaneous = allowed.any(axis=0).sum(axis=0)
    for lo, hi in segments(dates, hours):
        if hi-lo < WINDOW:
            continue
        for metric in range(observed.shape[0]):
            for sensor in range(observed.shape[1]):
                anchors = np.flatnonzero(observed[metric, sensor, lo:hi]) + lo
                for left, right in zip(anchors[:-1], anchors[1:]):
                    first, last = left+1, right
                    if (last-first not in GAPS or not allowed[metric, sensor, first:last].all()
                            or (simultaneous[first:last] > max(GROUPS)).any()
                            or dates[last-1] < start or dates[first] >= end):
                        continue
                    offset = min(max(lo, (first+last-WINDOW)//2), hi-WINDOW)
                    if not (offset <= left < right < offset+WINDOW):
                        continue
                    for t in range(first, last):
                        if start <= dates[t] < end:
                            planned[offset].append((metric, sensor, t))
    return planned


def predict_rows(model, dates, sensors, hours, values, observed, reasons, windows, mean, std, identity):
    rows = {}
    with torch.inference_mode():
        for offset, keys in sorted(windows.items()):
            mask = observed[..., offset:offset+WINDOW]
            inputs = normalized(values[..., offset:offset+WINDOW], mask, mean, std)
            estimates = original_units(model(torch.from_numpy(inputs[None]), torch.from_numpy(mask[None]))
                                       .numpy()[0], mean, std)
            for metric, sensor, t in keys:
                point = (metric, sensor, t)
                if observed[point] or reasons[point] not in FILL_REASONS:
                    raise ValueError("A candidate would overwrite an observed or ineligible value")
                value = float(estimates[metric, sensor, t-offset])
                if not np.isfinite(value) or not 0 <= value <= UPPER[metric]:
                    raise ValueError("Graph WaveNet produced an invalid recovery value")
                stamp = dates[t]
                key = (sensors[sensor], wall(stamp), METRICS[metric])
                if key in rows:
                    raise ValueError("Recovery plan contains duplicate target cells")
                rows[key] = (*key, f"{max(0.0, value):.6f}", "recovered", str(reasons[point]),
                             hours[stamp.replace(minute=0)], identity["model_version"], identity["recovery_id"])
    return [rows[key] for key in sorted(rows)]


def read_orc(table):
    lines = hive(f"SELECT {KEY_COLS} FROM {table};").splitlines()
    rows = []
    for line in lines:
        sid, stamp, metric, value, *metadata = line.split("\t")
        rows.append((int(sid), wall(slot(stamp)), metric, f"{Decimal(value):.6f}", *metadata))
    return sorted(rows)


def checksum_rows(rows):
    return digest(encoded(rows))


def table_schema(database, root):
    path(root)
    if not SQL_NAME.fullmatch(database):
        raise ValueError("Invalid Recovered Hive database")
    table = f"{database}.recovered_data"
    return f"""
CREATE DATABASE IF NOT EXISTS {database};
CREATE EXTERNAL TABLE IF NOT EXISTS {table} ({ORC_SCHEMA})
PARTITIONED BY (release_id STRING) STORED AS ORC LOCATION '{root}'
TBLPROPERTIES ('orc.compress'='SNAPPY', 'external.table.purge'='false');
"""


def public_table(database, root, location, recovery_id):
    table = f"{database}.recovered_data"
    hive(table_schema(database, root) + f"""
ALTER TABLE {table} ADD IF NOT EXISTS PARTITION (release_id='{recovery_id}') LOCATION '{location}';
""")
    desc = hive(f"DESCRIBE FORMATTED {table} PARTITION (release_id='{recovery_id}');")
    locations = [row.split("\t")[1].strip() for row in desc.splitlines() if row.strip().startswith("Location:")]
    if len(locations) != 1 or locations[0].split("://")[-1].split("/", 1)[-1] != location.lstrip("/"):
        raise RuntimeError(f"Registered Recovered partition points to a different location: {locations}")


def commit_marker(destination, data):
    marker = f"{destination}/_RECOVERED_READY"
    checksum = digest(data)
    if exists(marker):
        if dfs("-cat", marker).decode().strip() != checksum:
            raise ValueError("Previously written marker does not match the verified release")
        return
    temporary = f"{destination}/.ready-{uuid4().hex}"
    dfs("-put", "-", temporary, data=(checksum+"\n").encode())
    dfs("-mv", temporary, marker)


def publish(root, database, work, prefix, rows, identity, counts):
    recovery_id = identity["recovery_id"]
    destination = f"{root}/recovery_id={recovery_id}"
    base = dict(schema_version=1, status="published", **identity, rows=len(rows),
                rows_sha256=checksum_rows(rows), preparation_counts=counts,
                row_schema=[list(field) for field in RESULT_COLUMNS],
                orc_location=f"{destination}/data", hive_table=f"{database}.recovered_data")
    with open(f"/var/lib/gomo/.m09-release-{digest(destination.encode())}.lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if exists(destination):
            manifest, data = read_release(destination)
            if any(manifest[key] != value for key, value in base.items()):
                raise RuntimeError("Previously published recovery does not match this replay")
            public_table(database, root, base["orc_location"], recovery_id)
            commit_marker(destination, data)
            return manifest, True

        staged = f"{work}/release"
        dfs("-mkdir", "-p", f"{work}/candidates", f"{staged}/data")
        content = "".join("\t".join(map(str, row)) + "\n" for row in rows)
        dfs("-put", "-", f"{work}/candidates/rows.tsv", data=content.encode())
        hive(TEZ + f"""
CREATE EXTERNAL TABLE {prefix}_candidates ({ORC_SCHEMA})
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t' STORED AS TEXTFILE LOCATION '{work}/candidates';
CREATE EXTERNAL TABLE {prefix}_out ({ORC_SCHEMA}) STORED AS ORC LOCATION '{staged}/data'
TBLPROPERTIES ('orc.compress'='SNAPPY', 'external.table.purge'='false');
INSERT OVERWRITE TABLE {prefix}_out SELECT {KEY_COLS} FROM {prefix}_candidates;
""")
        schema = [tuple(line.split("\t")[:2]) for line in hive(f"DESCRIBE {prefix}_out;").splitlines()
                  if line.strip() and not line.startswith("#")]
        if [(name.strip(), kind.strip()) for name, kind in schema] != list(RESULT_COLUMNS):
            raise ValueError(f"Recovered ORC schema differs: {schema}")
        readback = read_orc(prefix + "_out")
        if readback != rows or len({row[:3] for row in rows}) != len(rows):
            difference = next(((expected, actual) for expected, actual in zip(rows, readback)
                               if expected != actual), None)
            raise ValueError(f"ORC readback mismatch: expected {len(rows)} rows, got {len(readback)}, first difference {difference}")
        verify_files(f"{staged}/data", len(rows))
        dfs("-mv", f"{work}/prepared", f"{staged}/prepared")
        manifest = dict(base, files=relative_files(f"{staged}/data"),
                        prepared_files=relative_files(f"{staged}/prepared"))
        data = encoded(manifest)
        dfs("-put", "-", f"{staged}/manifest.json", data=data)
        # Hive may create a partition LOCATION. Move into the unused target first.
        dfs("-mv", staged, destination)
        public_table(database, root, base["orc_location"], recovery_id)
        commit_marker(destination, data)
    return manifest, False


def batch_plan(request):
    start, end, cutoff, as_of = load_request(request)
    hours, files, refs, snapshot, metadata, sensor_manifest = read_sources(request["sources"], start, end, cutoff, as_of)
    dataset = dict(target_start=wall(start), target_end=wall(end), cutoff=wall(cutoff), as_of=as_of.isoformat(),
                   sources=refs, sensor_snapshot_id=snapshot, sensor_metadata=metadata,
                   model_version=request["model_version"], rule_version=2)
    identity = dict(dataset, recovery_id=digest(encoded(dataset)))
    dates = list(labels(start-(WINDOW-1)*SLOT, min(cutoff, end+(WINDOW-1)*SLOT)))
    reason = None
    if any(not irregular(dt) and dt.replace(minute=0) not in hours for dt in labels(start, end)):
        reason = "missing_verified_target_partition"
    elif not any(not irregular(dt) for dt in labels(start, end)):
        reason = "madrid_clock_transition"
    elif not any(hi-lo >= WINDOW and dates[lo] < end and dates[hi-1] >= start
                 for lo, hi in segments(dates, hours)):
        reason = "insufficient_context"
    return identity, dates, hours, files, sensor_manifest, reason


def checked_model(folder, identity, sensor_manifest):
    manifest, mean, std = package(folder, identity["model_version"])
    if manifest["sensor_source_sha256"] != sensor_manifest["sensor_source_sha256"]:
        raise ValueError("The checkpoint sensor ordering is from another Sensors source")
    return manifest, mean, std


def infer_batch(folder, manifest, scale, identity, dates, hours, grid):
    values, obs, reasons, counts = grid
    start, end = (slot(identity[key]) for key in ("target_start", "target_end"))
    windows = plan_windows(dates, hours, obs, reasons, start, end)
    if not windows:
        return [], counts
    model = load_weights(folder, manifest)
    return predict_rows(model, dates, manifest["sensor_ids"], hours, values, obs, reasons,
                        windows, *scale, identity), counts


def batch(request, model_dir, root, database):
    path(root)
    if not SQL_NAME.fullmatch(database):
        raise ValueError("Invalid Recovered Hive database")
    identity, dates, hours, files, sensor_manifest, reason = batch_plan(request)
    if reason:
        return dict(identity, status="skipped", reason=reason)

    with TemporaryDirectory(prefix="gomo-m09-batch-") as temporary:
        folder = model_dir or download_model(request["model_version"], Path(temporary))
        manifest, mean, std = checked_model(folder, identity, sensor_manifest)
        identity["scaler_sha256"] = manifest["files"]["scaler.json"]
        snapshot = identity["sensor_snapshot_id"]
        metadata = identity["sensor_metadata"]
        sensors = manifest["sensor_ids"]
        known = capabilities(metadata, sensor_manifest, dates, set(sensors))
        schedules = activity(sensor_manifest, sensors)
        tag = uuid4().hex
        work = f"{root}/.staging/{tag}"
        prefix = f"{database}.m09_{tag}"
        dfs("-mkdir", "-p", f"{work}/grid", f"{work}/clean")
        hive(f"CREATE DATABASE IF NOT EXISTS {database};")
        try:
            copy_clean(files, f"{work}/clean")
            grid = prepare_grid(work, prefix, dates, sensors, hours, snapshot, known, schedules)
            rows, counts = infer_batch(folder, manifest, (mean, std), identity, dates, hours, grid)
            if not rows:
                return dict(identity, status="no_candidates", rows=0, preparation_counts=counts)
            receipt, reused = publish(root, database, work, prefix, rows, identity, counts)
            return dict(receipt, reused=reused,
                        ready=f"{root}/recovery_id={identity['recovery_id']}/_RECOVERED_READY")
        finally:
            hive("".join(f"DROP TABLE IF EXISTS {prefix}_{table};\n"
                         for table in ("grid", "clean", "candidates", "out")))
            dfs("-rm", "-r", "-skipTrash", work)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="mode", required=True)
    run = commands.add_parser("run")
    run.add_argument("--request", required=True)
    run.add_argument("--model-dir", type=Path)
    run.add_argument("--root", default=RESULTS)
    run.add_argument("--database", default="gomo_recovered")
    commands.add_parser("publish-model").add_argument("--model-dir", required=True, type=Path)
    commands.add_parser("verify-ready").add_argument("--marker", required=True)
    commands.add_parser("init")
    args = parser.parse_args()
    with redirect_stdout(sys.stderr):
        if args.mode == "publish-model":
            result = register_model(args.model_dir)
        elif args.mode == "verify-ready":
            result = read_ready(args.marker)
        elif args.mode == "init":
            dfs("-mkdir", "-p", RESULTS)
            hive(table_schema("gomo_recovered", RESULTS))
            result = {"status": "initialized", "hive_table": "gomo_recovered.recovered_data", "root": RESULTS}
        else:
            result = batch(manifest_from(args.request), args.model_dir, args.root, args.database)
    print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
