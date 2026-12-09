"""Exercise the M09 contract against isolated verified Clean partitions on GO-MO."""

import argparse
import csv
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from M03.sensor_metadata import dfs, read_metadata
from M05.clean import partition, prepare_sql, verify_clean
from M09.batch import batch, read_orc, register_model
from M09.common import encoded, slot, wall
from M09.prepare import hive, stat_time

ROOT = Path(__file__).resolve().parents[1]
DAY = date(2024, 7, 8)
HOURS = ["20", "21", "22", "23"]
SNAPSHOT = "sqoop_daa556f2647ede7977bd2b0c"


def fixture_rows(source):
    inputs = {hour: [] for hour in HOURS}
    expected = {}
    zeros = set()
    with source.open(newline="", encoding="utf-8") as stream:
        for row in csv.DictReader(stream):
            stamp = row["entry_date"]
            key = (int(row["sensor_id"]), stamp)
            if stamp[:10] != str(DAY) or stamp[11:13] not in HOURS:
                continue
            if key == (1001, f"{DAY} 21:30:00"):
                expected.update({(*key, metric): "absent_row" for metric in ("traffic_intensity", "sensor_occupancy")})
                continue
            if key[0] == 1002 and stamp[11:16] in ("21:30", "21:45"):
                expected[(*key, "traffic_intensity")] = "missing_value"
                row["traffic_intensity"] = ""
            if key[0] == 1003 and stamp[11:13] == "22":
                expected[(*key, "sensor_occupancy")] = "gomo_interpolated"
                row["is_interpolated"] = "010"
            if stamp[11:13] in ("21", "22"):
                for metric in ("traffic_intensity", "sensor_occupancy"):
                    if row[metric] == "0" and row["read_error"] == "N" and row["is_interpolated"] == "0":
                        zeros.add((*key, metric))
            inputs[stamp[11:13]].append(",".join(row.values()) + "\n")
    if len(expected) != 8 or not zeros:
        raise RuntimeError("Fixture must exercise row absence, null, interpolation and source zeros")
    return inputs, expected, zeros


def fixture(inputs, tag):
    parent = f"/gomo/m09_checks/{tag}"
    raw_root, clean_root = parent + "/raw", parent + "/clean"
    raw_db, clean_db = tag + "_raw", tag + "_clean"
    sensor_source = f"/gomo/raw/sensors/snapshot_id={SNAPSHOT}"
    sensor_dir = f"{raw_root}/sensors/snapshot_id={SNAPSHOT}"
    dfs("-mkdir", "-p", sensor_dir)
    dfs("-cp", f"{sensor_source}/part-m-*", sensor_dir)
    sql = (ROOT / "M04/schema.hql").read_text().replace("gomo_raw", raw_db).replace("/gomo/raw", raw_root)
    sql += f"ALTER TABLE {raw_db}.sensors ADD PARTITION (snapshot_id='{SNAPSHOT}') LOCATION '{sensor_dir}';\n"
    for hour, rows in inputs.items():
        location = f"{raw_root}/traffic/{partition(DAY, hour, '/')}"
        dfs("-mkdir", "-p", location)
        dfs("-put", "-", f"{location}/go-mo.csv", data="".join(rows).encode())
        sql += f"ALTER TABLE {raw_db}.traffic ADD PARTITION ({partition(DAY, hour, ',')}) LOCATION '{location}';\n"
    hive(sql)
    metadata, _ = read_metadata(SNAPSHOT)
    with patch("M05.clean.hive", hive):
        strategy, sql = prepare_sql(DAY, HOURS, SNAPSHOT, raw_db=raw_db, raw_root=raw_root,
                                    clean_db=clean_db, clean_root=clean_root, run_id=tag)
        hive(sql)
        verified = verify_clean(DAY, HOURS, SNAPSHOT, strategy, run_id=tag, sensor_metadata=metadata,
                                clean_db=clean_db, clean_root=clean_root)
    marker = f"{parent}/_CLEAN_READY"
    dfs("-put", "-", marker, data=encoded(verified))
    return parent, marker, verified["clean_version"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sample", type=Path, required=True)
    parser.add_argument("--model-dir", type=Path, required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--resume", action="store_true", help="reuse the verified fixture recorded in evidence/request.json")
    args = parser.parse_args()
    version = register_model(args.model_dir)["model_version"]
    evidence = args.evidence
    evidence.mkdir(parents=True, exist_ok=True)
    inputs, expected, zeros = fixture_rows(args.sample)
    if args.resume:
        request = json.loads((evidence / "request.json").read_bytes())
        marker = request["sources"][0]["marker"]
        parent = marker.rsplit("/", 1)[0]
        if not parent.startswith("/gomo/m09_checks/m09_") or request["model_version"] != version:
            raise ValueError("Resume requires this isolated M09 fixture and the same model version")
        tag = parent.rsplit("/", 1)[-1]
    else:
        tag = "m09_" + uuid4().hex[:8]
        parent, marker, clean_version = fixture(inputs, tag)
        request = dict(target_start=f"{DAY} 21:00:00", target_end=f"{DAY} 23:00:00",
                       cutoff="2024-07-09 00:00:00", as_of=datetime.now(timezone.utc).isoformat(),
                       sources=[dict(marker=marker, clean_version=clean_version)], model_version=version)
        (evidence / "request.json").write_bytes(encoded(request))
    clean_version = request["sources"][0]["clean_version"]
    database = tag + "_recovered"
    root = parent + "/recovered"
    print("CHECK_CLUSTER", root, database, flush=True)

    first = batch(request, None, root, database)
    replay = batch(request, None, root, database)
    if first["status"] != "published" or (first["reused"] and not args.resume) or not replay["reused"]:
        raise RuntimeError("Failed to publish an immutable first result and replay it")
    if first["recovery_id"] != replay["recovery_id"] or first["rows_sha256"] != replay["rows_sha256"]:
        raise RuntimeError("Replay changed the published candidate set")
    rows = read_orc(f"{first['hive_table']} WHERE release_id='{first['recovery_id']}'")
    keys = {row[:3]: row[5] for row in rows}
    if keys != expected or keys.keys() & zeros or len(keys) != len(rows):
        raise RuntimeError(f"Published keys differ from the test gaps: {keys}")
    prepared_path = first["orc_location"].rsplit("/", 1)[0] + "/prepared/[0-9]*"
    prepared = [line.split("\t") for line in dfs("-cat", prepared_path).decode().splitlines()]
    observed_zeros = {(int(row[1]), wall(slot(row[3])), ("traffic_intensity", "sensor_occupancy")[int(row[2])])
                      for row in prepared if row[5] == "0" and row[8:10] == ["1", "observed"]}
    if not zeros <= observed_zeros:
        raise RuntimeError("Valid source zeros were lost in Tez preparation")
    empty = batch(dict(request, target_start=f"{DAY} 20:00:00", target_end=f"{DAY} 21:00:00"), None, root, database)
    if empty["status"] != "no_candidates" or empty["rows"] != 0:
        raise RuntimeError("An observed-only target window produced candidates")
    short = batch(dict(request, target_start=f"{DAY} 20:00:00", target_end=f"{DAY} 20:30:00",
                       cutoff=f"{DAY} 21:00:00"), None, root, database)
    if (short["status"], short["reason"]) != ("skipped", "insufficient_context"):
        raise RuntimeError("Recovery should skip a target without enough as-of context")
    failures = {}
    for name, altered, expected_error in (
        ("wrong_clean", dict(request, sources=[dict(marker=marker, clean_version="0"*64)]), "Invalid or changed Clean"),
        ("late_clean", dict(request, as_of=(stat_time(marker)-timedelta(seconds=1)).isoformat()), "published after as_of"),
    ):
        try:
            batch(altered, None, root, database)
        except ValueError as error:
            if expected_error not in str(error):
                raise
            failures[name] = str(error)
        else:
            raise RuntimeError(f"Invalid request was accepted: {name}")
    result = dict(first=first, replay=replay, empty=empty, short=short, failures=failures, rows=rows,
                  valid_zeros_preserved=len(zeros))
    (evidence / "acceptance.json").write_bytes(encoded(result))
    print("PASS M09 verified Clean -> Tez -> Graph WaveNet -> ORC Snappy", flush=True)
    print("PASS no overwrite of valid zeros, exact replay, unavailable context and invalid versions", flush=True)
    print(json.dumps(dict(recovery_id=first["recovery_id"], rows=len(rows), ready=first["ready"],
                          zeros_preserved=len(zeros))), flush=True)


if __name__ == "__main__":
    main()
