"""Materialize the input selected by Plan Analytics as an immutable ORC release."""
from datetime import date, datetime, time, timedelta
from decimal import Decimal
import fcntl
import json
from pathlib import Path
import re
from uuid import uuid4

from M03.sensor_metadata import dfs, exists, read_metadata
from M05.clean import TEZ, clean_files, clean_version, hive, partition, verify_files
from M09.common import FILL_REASONS, METRICS, VERSION, digest, encoded, irregular, slot, wall
from M09.release import RESULT_COLUMNS, path, read_ready, relative_files

HERE = Path(__file__).resolve().parent
CLEAN_COLUMNS = """sensor_id INT, entry_date TIMESTAMP, traffic_intensity INT, sensor_occupancy INT, avg_speed INT,
read_error STRING, is_interpolated STRING, sensor_matched BOOLEAN, sensor_snapshot_id STRING,
element_type STRING, district INT, internal_code STRING, name STRING, utm_x DOUBLE, utm_y DOUBLE,
longitude DOUBLE, latitude DOUBLE, lanes INT, max_speed INT, osm_name STRING"""
SHARED_COLUMNS = CLEAN_COLUMNS + """,
selected_rate DECIMAL(18,6), selected_occupancy DECIMAL(18,6), selected_speed INT,
rate_source STRING, occupancy_source STRING, speed_source STRING, row_source STRING,
rate_recovery_reason STRING, occupancy_recovery_reason STRING, clock_hour STRING"""
TEZ_SMALL = TEZ + """SET tez.am.resource.memory.mb=512;
SET tez.am.launch.cmd-opts=-Xmx320m;
SET hive.tez.container.size=512;
SET hive.tez.java.opts=-Xmx320m;
"""


def read_clean(refs, day):
    selected, references = {}, []
    expected_files = {}
    snapshot = metadata = None
    for ref in sorted(refs, key=lambda item: item["marker"]):
        marker = path(ref["marker"])
        if set(ref) not in ({"marker", "clean_version"}, {"marker", "clean_version", "hours"}) or not marker.endswith("/_CLEAN_READY"):
            raise ValueError("Plan Analytics requires pinned _CLEAN_READY references")
        value = json.loads(dfs("-cat", marker))
        if (value["schema_version"] != 1 or value["date_madrid"] != str(day)
                or value["clean_version"] != ref["clean_version"] or clean_version(value) != ref["clean_version"]):
            raise ValueError(f"Invalid Clean version for {day}: {marker}")
        if snapshot is None:
            snapshot, metadata = value["sensor_snapshot_id"], value["sensor_metadata"]
        if (snapshot, metadata) != (value["sensor_snapshot_id"], value["sensor_metadata"]):
            raise ValueError("Analytics requires one pinned Sensors snapshot and metadata version")
        hours = ref.get("hours", sorted(value["partitions"]))
        if not hours or len(hours) != len(set(hours)) or not set(hours) <= set(value["partitions"]):
            raise ValueError(f"Unknown or duplicate hour in Clean selection: {marker}")
        for hour in hours:
            entry = value["partitions"][hour]
            spec = partition(day, hour, "/")
            if hour in selected or not re.fullmatch(r"(?:[01]\d|2[0-3])", hour) or entry["partition"] != spec:
                raise ValueError(f"Invalid or duplicate Clean hour: {spec}")
            for table in ("traffic_enriched", "traffic_quality"):
                item = entry["tables"][table]
                location = path(item["location"])
                if not location.endswith(f"/{table}/{spec}") or location in expected_files:
                    raise ValueError(f"Invalid Clean location: {location}")
                expected_files[location] = item["files"]
            source = entry["tables"]["traffic_enriched"]
            if source["rows"] != entry["quality_counts"]["clean_rows"]:
                raise ValueError(f"Clean row counts differ: {spec}")
            selected[hour] = dict(source, clean_version=ref["clean_version"])
        references.append(dict(ref, hours=sorted(hours)))
    if not selected or not metadata or read_metadata(snapshot, metadata["version"])[0] != metadata:
        raise ValueError("No verified Clean hours with pinned Sensors metadata")
    actual_files = clean_files(list(expected_files))
    for location, files in expected_files.items():
        if actual_files[location] != files:
            raise ValueError(f"Clean files changed: {location}")
    return selected, references, snapshot, metadata


def recovery_proof(marker, day, selected, snapshot, metadata):
    manifest = read_ready(marker)
    if (manifest["sensor_snapshot_id"] != snapshot or manifest["sensor_metadata"] != metadata
            or manifest["row_schema"] != [list(column) for column in RESULT_COLUMNS]
            or not VERSION.fullmatch(manifest["model_version"])):
        raise ValueError("Recovered data has a different snapshot, metadata or schema")
    start, end = (slot(manifest[field]) for field in ("target_start", "target_end"))
    if start.date() != day or not start < end <= datetime.combine(day + timedelta(days=1), time()):
        raise ValueError("Recovered window is outside the selected Madrid day")
    recovery_hours = {}
    for source in manifest["sources"]:
        for spec in source["partitions"]:
            hour = spec.rsplit("=", 1)[-1]
            if hour in selected and spec == partition(day, hour, "/"):
                if hour in recovery_hours or source["clean_version"] != selected[hour]["clean_version"]:
                    raise ValueError(f"Recovered and selected Clean versions differ at {spec}")
                recovery_hours[hour] = source["clean_version"]
    parent = marker.rsplit("/", 1)[0]
    proof = {}
    for filename in sorted(manifest.get("prepared_files", {})):
        for row in dfs("-cat", path(f"{parent}/prepared/{filename}")).decode().splitlines():
            _, sensor, metric, stamp, expected, _, _, _, mask, reason = row.split("\t")
            at = slot(stamp)
            if expected == "expected" and mask == "0" and reason in FILL_REASONS and start <= at < end:
                if at.date() != day or at.strftime("%H") not in recovery_hours or irregular(at):
                    continue
                key = int(sensor), wall(at), METRICS[int(metric)]
                if key in proof:
                    raise ValueError(f"Duplicate recovery eligibility: {key}")
                proof[key] = reason
    return manifest, proof, start, end, recovery_hours


def recovery_values(recovery, proof, start, end, recovery_hours, table):
    columns = ", ".join(column for column, _ in RESULT_COLUMNS)
    rows = []
    seen = set()
    for line in hive(f"SELECT {columns} FROM {table};").splitlines():
        sensor, stamp, metric, value, status, reason, version, model, release = line.split("\t")
        at = slot(stamp)
        key = int(sensor), wall(at), metric
        maximum = {"traffic_intensity": 2147483647, "sensor_occupancy": 100}.get(metric)
        if (key in seen or maximum is None or not 0 <= Decimal(value) <= maximum or status != "recovered"
                or reason not in FILL_REASONS or not start <= at < end or irregular(at)
                or recovery_hours.get(at.strftime("%H")) != version
                or (model, release) != (recovery["model_version"], recovery["recovery_id"])
                or (reason == "absent_row" or "prepared_files" in recovery) and proof.get(key) != reason):
            raise ValueError(f"Unapproved recovered cell: {key}")
        seen.add(key)
        rows.append((*key, f"{Decimal(value):.6f}", status, reason, version, model, release))
    if len(rows) != recovery["rows"] or digest(encoded(sorted(rows))) != recovery["rows_sha256"]:
        raise ValueError("Recovered rows differ from the published release")
    return len(rows)


def external(table, columns, location):
    return (f"CREATE EXTERNAL TABLE IF NOT EXISTS {table} ({columns}) STORED AS ORC LOCATION '{location}' "
            "TBLPROPERTIES ('orc.compress'='SNAPPY', 'external.table.purge'='false');\n")


def read_input(destination, expected_version=None):
    data = dfs("-cat", f"{path(destination)}/meta/manifest.json")
    manifest = json.loads(data)
    version = digest(data)
    if ((expected_version is not None and version != expected_version) or manifest["schema_version"] != 1
            or manifest["orc_location"] != destination + "/data" or manifest["files"] != relative_files(manifest["orc_location"])):
        raise ValueError("Analytics manifest or ORC files changed")
    return manifest, version


def build(work, run_id, day, refs, marker=None, recovery_outcome=None):
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", run_id) or type(day) is not date:
        raise ValueError("Invalid analytics run or Madrid date")
    path(work)
    destination = f"{work}/analytics_input"
    request = dict(run_id=run_id, date_madrid=str(day), clean=sorted(refs, key=lambda ref: ref["marker"]), recovered=marker)
    if recovery_outcome is not None:
        request["recovery_outcome"] = recovery_outcome
    with open(f"/var/lib/gomo/.m06-input-{digest(destination.encode())}.lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if exists(destination):
            manifest, version = read_input(destination)
            if manifest["request"] != request:
                raise ValueError("Previously published analytics input used a different selection")
            return manifest, version
        return materialize(work, day, request, destination)


def materialize(work, day, request, destination):
    selected, refs, snapshot, metadata = read_clean(request["clean"], day)
    marker = request["recovered"]
    tag = uuid4().hex
    prefix = f"gomo_m06_inputs.stage_{tag}"
    stage = f"{work}/.m06-{tag}"
    dfs("-mkdir", "-p", f"{stage}/clean", f"{stage}/release/data", f"{stage}/release/meta")
    recovery = None
    try:
        copied = {}
        for i, (name, info) in enumerate(sorted((name, info) for item in selected.values() for name, info in item["files"].items())):
            target = f"{stage}/clean/{i:04d}.orc"
            dfs("-cp", name, target)
            copied[target] = info
        if clean_files([f"{stage}/clean"])[f"{stage}/clean"] != copied:
            raise ValueError("Copied Clean bytes differ from the pinned selection")
        recovered_columns = ", ".join(f"{name} {kind}" for name, kind in RESULT_COLUMNS)
        location = f"{stage}/empty"
        if marker:
            recovery, proof, start, end, recovery_hours = recovery_proof(marker, day, selected, snapshot, metadata)
            location = recovery["orc_location"]
        else:
            dfs("-mkdir", "-p", location)
        hive("CREATE DATABASE IF NOT EXISTS gomo_m06_inputs;\n" + external(prefix + "_c", CLEAN_COLUMNS, f"{stage}/clean")
             + external(prefix + "_r", recovered_columns, location)
             + external(prefix + "_out", SHARED_COLUMNS, f"{stage}/release/data"))
        recovered_count = recovery_values(recovery, proof, start, end, recovery_hours, prefix + "_r") if marker else 0
        hours = sorted(selected)
        params = dict(prefix=prefix, day=str(day), snapshot=snapshot,
                      hours=", ".join(f"'{hour}'" for hour in hours))
        hive(TEZ_SMALL + (HERE / "shared.hql").read_text(encoding="utf-8").format_map(params))
        if marker and read_ready(marker) != recovery:
            raise ValueError("Recovery release changed while materializing the analytics input")
        audit = {hour: [0, 0] for hour in hours}
        rows = hive(TEZ_SMALL + f"""
SELECT clock_hour, COUNT(*), COUNT(DISTINCT sensor_id, entry_date), SUM(IF(row_source='clean', 1, 0)),
       SUM(IF(rate_source='model_recovered', 1, 0) + IF(occupancy_source='model_recovered', 1, 0))
FROM {prefix}_out GROUP BY clock_hour;
""")
        model_by_hour = dict.fromkeys(hours, 0)
        for line in rows.splitlines():
            hour, count, keys, original, recovered = line.split("\t")
            if count != keys or hour not in audit:
                raise ValueError(f"Invalid or duplicate analytics key: {line}")
            audit[hour] = [int(count), int(original)]
            model_by_hour[hour] = int(recovered)
        applied = sum(model_by_hour.values())
        if applied != recovered_count or any(audit[hour][1] != entry["rows"] for hour, entry in selected.items()):
            raise ValueError("Analytics did not preserve all Clean keys or apply exactly the approved recovered cells")
        verify_files(f"{stage}/release/data", sum(value[0] for value in audit.values()))
        outcome = request.get("recovery_outcome", {"status": "published" if recovery else "clean",
                                                   "reason": None if recovery else "recovery_not_selected"})
        hour_selection = {}
        for hour, entry in sorted(selected.items()):
            modeled = model_by_hour[hour]
            hour_selection[hour] = dict(clean_version=entry["clean_version"],
                                        recovery_id=recovery["recovery_id"] if modeled else None,
                                        model_cells=modeled,
                                        clean_only_reason=None if modeled else (
                                            "no_recovered_cells_in_hour" if recovery else outcome["reason"]))
        manifest = dict(schema_version=1, request=request, run_id=request["run_id"], date_madrid=str(day),
                        included_hours=",".join(hours), clean=refs, sensor_snapshot_id=snapshot, sensor_metadata=metadata,
                        recovery_id=recovery["recovery_id"] if recovery else None, model_version=recovery["model_version"] if recovery else None,
                        rows_by_hour={hour: counts[0] for hour, counts in audit.items()},
                        clean_rows_by_hour={hour: counts[1] for hour, counts in audit.items()}, model_cells=applied,
                        recovery_outcome=outcome, hour_selection=hour_selection,
                        orc_location=f"{destination}/data", files=relative_files(f"{stage}/release/data"))
        data = encoded(manifest)
        dfs("-put", "-", f"{stage}/release/meta/manifest.json", data=data)
        dfs("-mv", f"{stage}/release", destination)
        print(f"PASS M06 common input {digest(data)}: {manifest['rows_by_hour']}, {applied} model cells", flush=True)
        return manifest, digest(data)
    finally:
        hive("".join(f"DROP TABLE IF EXISTS {prefix}_{name};\n" for name in ("out", "r", "c")))
        dfs("-rm", "-r", "-skipTrash", stage)
