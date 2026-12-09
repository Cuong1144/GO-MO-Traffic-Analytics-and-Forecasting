"""Run GOMO-M10-01 against an existing M07 Clean marker in an isolated namespace."""

import argparse
import json
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

from M03.sensor_metadata import dfs
from M09.common import SLOT, VERSION, digest, encoded, slot, wall
from M09.prepare import hive
from M10.inference import DEFAULT_CHECKPOINT
from M10.inputs import CATALOG, hdfs_path, hour_partition, publication_time, read_ready


SENSORS = 4439
STEPS = 12
ROWS = SENSORS * STEPS
ROOT = Path(__file__).resolve().parents[1]


def m10(*args):
    output = subprocess.check_output(
        [sys.executable, "-B", "-m", "M10.batch", *map(str, args)],
        cwd=ROOT,
    )
    return json.loads(output)


def check_hive(table, forecast_id, origin, evidence):
    location = f"{table} WHERE forecast_id='{forecast_id}'"
    rollup = hive(f"""
SELECT horizon_min, COUNT(*), COUNT(DISTINCT sensor_id),
       CAST(MIN(forecast_origin) AS STRING), CAST(MAX(forecast_origin) AS STRING),
       CAST(MIN(target_time) AS STRING), CAST(MAX(target_time) AS STRING),
       SUM(CASE WHEN sensor_id IS NULL OR forecast_origin IS NULL OR target_time IS NULL
                 OR pred_traffic_intensity IS NULL OR pred_traffic_intensity < 0
                 OR pred_sensor_occupancy IS NULL OR pred_sensor_occupancy < 0
                 OR pred_sensor_occupancy > 100 THEN 1 ELSE 0 END)
FROM {location}
GROUP BY horizon_min ORDER BY horizon_min;
""")
    (evidence / "hive-by-horizon.tsv").write_text(rollup + "\n", encoding="utf-8")
    groups = [row.split("\t") for row in rollup.splitlines() if row.strip()]
    if len(groups) != STEPS:
        raise ValueError(f"Hive returned {len(groups)} horizons, expected {STEPS}")
    for step, row in enumerate(groups, 1):
        minute, rows, sensors, first_origin, last_origin, first_target, last_target, invalid = row
        target = origin + step * SLOT
        if (int(minute) != step * 15 or int(rows) != SENSORS or int(sensors) != SENSORS
                or slot(first_origin) != origin or slot(last_origin) != origin
                or slot(first_target) != target or slot(last_target) != target or int(invalid) != 0):
            raise ValueError(f"Hive mismatch at +{step * 15} minutes: {row}")
    sample = hive(f"""
SELECT sensor_id, CAST(forecast_origin AS STRING), CAST(target_time AS STRING),
       horizon_min, pred_traffic_intensity, pred_sensor_occupancy
FROM {location} AND sensor_id=1001 ORDER BY horizon_min;
""")
    if len(sample.splitlines()) != STEPS:
        raise ValueError("Checkpoint sensor 1001 did not produce all twelve Hive rows")
    (evidence / "hive-sensor-1001.tsv").write_text(sample + "\n", encoding="utf-8")


def seed_catalog(catalog, markers):
    """Index existing verified Clean markers without writing to the shared catalog."""
    for marker in markers:
        manifest = read_ready(marker)
        snapshot = manifest["sensor_snapshot_id"]
        version = manifest["sensor_metadata"]["version"]
        if not VERSION.fullmatch(version):
            raise ValueError(f"Invalid metadata version in test marker: {marker}")
        published = publication_time(marker).isoformat()
        clean_version = manifest["clean_version"]
        for hour, entry in manifest["partitions"].items():
            partition = hour_partition(slot(f"{manifest['date_madrid']} {hour}:00:00"))
            if entry["partition"] != partition:
                raise ValueError(f"Invalid partition in test marker: {marker}")
            day = partition.rsplit("/", 1)[0]
            directory = hdfs_path(f"{catalog}/{snapshot}/{version}/{day}")
            dfs("-mkdir", "-p", directory)
            dfs("-put", "-", f"{directory}/{hour}-{clean_version}.json", data=encoded({
                "marker": marker, "clean_version": clean_version, "hour": hour, "published_at": published,
            }))


def run(marker, origin, checkpoint, evidence, catalog, history):
    checkpoint_path = (checkpoint or DEFAULT_CHECKPOINT).resolve(strict=True)
    checkpoint_sha256 = digest(checkpoint_path.read_bytes())
    tag = "m10_" + uuid4().hex[:12]
    test_root = f"/gomo/m10_checks/{tag}"
    root = f"{test_root}/forecast"
    database = f"{tag}_forecast"
    table = f"{database}.traffic_predictions"
    evidence.mkdir(parents=True, exist_ok=False)
    if history:
        catalog = f"{test_root}/clean_catalog"
    (evidence / "case.json").write_bytes(encoded({
        "case": "GOMO-M10-01", "clean_ready": marker, "expected_origin": wall(origin),
        "history_ready": history, "checkpoint": str(checkpoint_path), "checkpoint_sha256": checkpoint_sha256,
        "catalog": catalog, "output_root": root, "hive_table": table,
    }))
    print(f"GOMO-M10-01 {root} {table}", flush=True)
    if history:
        seed_catalog(catalog, history)

    arguments = ("run", "--ready", marker, "--root", root,
                 "--database", database, "--catalog", catalog, "--threads", "1")
    if checkpoint is not None:
        arguments += ("--checkpoint", checkpoint_path)
    first = m10(*arguments)
    (evidence / "first.json").write_bytes(encoded(first))
    forecast_id = first["forecast_id"]
    expected_marker = f"{root}/forecast_id={forecast_id}/_FORECAST_READY"
    if (first["status"] != "published" or first["reused"] or first["rows"] != ROWS
            or slot(first["origin"]) != origin or not VERSION.fullmatch(forecast_id)
            or first["hive_table"] != table or first["ready"] != expected_marker):
        raise ValueError(f"Unexpected first M10 result: {first}")
    manifest = m10("verify-ready", "--marker", expected_marker)
    (evidence / "manifest.json").write_bytes(encoded(manifest))
    identity = manifest["identity"]
    if identity["checkpoint_sha256"] != checkpoint_sha256:
        raise ValueError("The forecast did not use the selected checkpoint")
    if (manifest["forecast_id"] != forecast_id or manifest["hive_table"] != table
            or identity["history"] != STEPS or identity["horizon"] != STEPS or identity["sensors"] != SENSORS
            or len(identity["sources"]) < 3 or manifest["missing_hours"]
            or manifest["observed_sensor_slots"] < STEPS or manifest["sensors_at_origin"] < 1):
        raise ValueError("The forecast did not use three hours of verified Clean context")
    check_hive(table, forecast_id, origin, evidence)
    print(f"PASS Hive readback: {ROWS} rows, {SENSORS} sensors, {STEPS} horizons", flush=True)

    replay = m10(*arguments)
    (evidence / "replay.json").write_bytes(encoded(replay))
    if replay != {**first, "reused": True} or m10("verify-ready", "--marker", expected_marker) != manifest:
        raise ValueError("Replaying the same Clean marker changed the forecast release")
    result = {
        "case": "GOMO-M10-01", "status": "PASS", "forecast_id": forecast_id, "checkpoint_sha256": checkpoint_sha256,
        "origin": wall(origin), "first_target": wall(origin + SLOT), "last_target": wall(origin + STEPS * SLOT),
        "hive_table": table, "ready": expected_marker, "rows": ROWS, "sensors": SENSORS,
        "source_hours": len(identity["sources"]), "observed_sensor_slots": manifest["observed_sensor_slots"],
        "sensors_at_origin": manifest["sensors_at_origin"], "orc_sha256": manifest["file"]["sha256"],
        "replayed": replay["reused"],
    }
    (evidence / "acceptance.json").write_bytes(encoded(result))
    print(json.dumps(result, ensure_ascii=False, sort_keys=True), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ready", required=True, help="Existing M07 _CLEAN_READY with three hours in its catalog")
    parser.add_argument("--expected-origin", required=True, type=slot, help="Expected Madrid observation time")
    parser.add_argument("--evidence", required=True, type=Path, help="New directory for the test evidence")
    parser.add_argument("--checkpoint", type=Path, help="Override M10's default checkpoint")
    context = parser.add_mutually_exclusive_group()
    context.add_argument("--catalog", default=CATALOG)
    context.add_argument("--history-ready", action="append", default=[],
                         help="Index this verified history marker in the isolated test catalog; repeat per marker")
    args = parser.parse_args()
    run(args.ready, args.expected_origin, args.checkpoint,
        args.evidence, args.catalog, args.history_ready)


if __name__ == "__main__":
    main()
