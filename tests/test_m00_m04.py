"""Run Flume, Sqoop and Hive end-to-end in an isolated GO-MO test database."""
import argparse
import csv
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
for module in ("M02", "M03", "M04"):
    sys.path.insert(0, str(ROOT / module))

import ingest_traffic as traffic
import import_sensors as sensors
from raw_storage import hdfs, hive

START, END = "2022-01-01T00", "2022-01-01T02"


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def raw_csv(path):
    payload = hdfs("-cat", path, capture=True).stdout.decode("utf-8")
    return list(csv.reader(io.StringIO(payload, newline="")))


def verify_source(extract):
    schema = json.loads((ROOT / "M01/schema.json").read_text(encoding="utf-8"))
    profile = json.loads((ROOT / "M01/profile.json").read_text(encoding="utf-8"))
    for dataset, source in (("traffic", "traffic_data_2022.csv"), ("sensors", "traffic_sensors.csv")):
        with (ROOT / "data" / source).open(encoding="utf-8-sig", newline="") as f:
            require(next(csv.reader(f)) == [col["name"] for col in schema[dataset]["columns"]],
                    f"M01 {dataset} header changed")
    with extract.open(encoding="utf-8", newline="") as f:
        expected = list(csv.reader(f, strict=True))
    require(expected and all(len(r) == 7 and r[1][:13] in {"2022-01-01 00", "2022-01-01 01"}
                             for r in expected), "Incorrect Traffic extract")
    require(len({(r[0], r[1]) for r in expected}) == len(expected), "Traffic key duplicates")
    return schema, profile, expected


def verify_existing_sensors():
    command = ["bash", str(ROOT / "M03/run.sh")]
    checked = subprocess.check_output(command, text=True, encoding="utf-8",
                                      stdin=subprocess.DEVNULL, start_new_session=True)
    require("reused=True" in checked, "Expected reuse of the production Sensors snapshot")
    print(checked.strip(), flush=True)


def test(extract):
    schema, profile, expected = verify_source(extract)
    test_id = uuid4().hex[:12]
    namespace = f"gomo_it_{test_id}"
    location = f"/gomo/m00_m04_checks/{test_id}"
    print(f"Test database {namespace}, HDFS {location}", flush=True)
    verify_existing_sensors()
    source = ROOT / "data/traffic_sensors.csv"
    payload = source.read_bytes()
    expected_sensors = sensors.rows_from_csv(payload.decode("utf-8-sig"), header=True)
    require(len(expected_sensors) == profile["sensors"]["rows"], "Sensors differ from M01")
    require(all(r[0] in expected_sensors for r in expected), "Source sensor ID not found")
    snapshot = "sqoop_" + hashlib.sha256(payload).hexdigest()[:24]

    ddl = (ROOT / "M04/schema.hql").read_text(encoding="utf-8").replace("gomo_raw", namespace)
    ddl = ddl.replace("/gomo/raw/traffic", location + "/traffic").replace("/gomo/raw/sensors", location + "/sensors")
    traffic.mkdir(location + "/traffic")
    traffic.mkdir(location + "/sensors")
    traffic.mkdir(location + "/flume")
    stage = location + "/sensors/snapshot_id=" + snapshot

    with TemporaryDirectory(prefix="gomo-it-", dir="/var/lib/gomo") as work, \
            TemporaryDirectory(prefix="gomo-retry-", dir="/var/lib/gomo") as retry:
        prepared = traffic.split_hours(extract, START, END, Path(work), extract=True)
        traffic.ROOT = location + "/traffic"
        pending, reused = traffic.plan(prepared)
        require(len(pending) == 2 and not reused, "Expected two new Flume batches")
        traffic.replay_flume(pending, Path(work), location + "/flume", .15, 240)
        for key, _, count in prepared:
            part = traffic.partition(key)
            time_prefix = key.replace("T", " ")
            actual = raw_csv(f"{location}/traffic/{part}/traffic-flume.csv")
            require(len(actual) == count and actual == [r for r in expected if r[1].startswith(time_prefix)],
                    f"Flume output differs from source for {key}")

        repeated = traffic.split_hours(extract, START, END, Path(retry), extract=True)
        pending, reused = traffic.plan(repeated)
        require(not pending and reused == len(repeated), "M02 did not skip identical rerun batches")
        _, conflict, _ = repeated[0]
        conflict.write_bytes(conflict.read_bytes() + conflict.read_bytes().splitlines(keepends=True)[0])
        try:
            traffic.plan(repeated)
        except RuntimeError as error:
            require("different data" in str(error), str(error))
        else:
            raise RuntimeError("M02 accepted duplicated data for an existing partition")
        print("PASS M02 fresh Flume replay, exact CSV match, idempotence and conflict rejection", flush=True)

    sensors.run_sqoop(", ".join(sensors.FIELDS), f"snapshot_id='{snapshot}'", stage)
    sqoop_data = hdfs("-cat", stage + "/part-m-*", capture=True).stdout.decode("utf-8")
    sensors.assert_same(expected_sensors, sensors.rows_from_csv(sqoop_data, sqoop=True), "fresh Sqoop export")
    print(f"PASS M01/M03 fresh MySQL to Sqoop export of {len(expected_sensors)} sensors", flush=True)

    hive(ddl + f"MSCK REPAIR TABLE {namespace}.traffic; MSCK REPAIR TABLE {namespace}.sensors;")
    for dataset in ("traffic", "sensors"):
        names = [line.split("\t")[0].strip() for line in hive(f"DESCRIBE {namespace}.{dataset};").splitlines()]
        fields = [col["name"] for col in schema[dataset]["columns"]]
        require(names[:len(fields)] == fields, f"Hive column order differs for {dataset}")
    partition_filter = "year='2022' AND month='01' AND day='01' AND hour='00'"
    plan = json.loads(hive(f"EXPLAIN DEPENDENCY SELECT sensor_id FROM {namespace}.traffic WHERE {partition_filter};"))
    partitions = plan["input_partitions"]
    require(len(partitions) == 1 and partitions[0]["partitionName"].endswith("/hour=00"),
            "M04 did not prune to the requested hour")
    jq = (ROOT / "M03/verify_join.hql").read_text(encoding="utf-8")
    jq = jq.replace("gomo_raw", namespace).replace("\x24{hivevar:snapshot}", snapshot)
    jq = jq.replace("'00','01','02','03'", "'00','01'")
    count = len(expected)
    require(hive(jq) == f"{count}\t{count}\t{count}", "Hive joined counts or unique keys differ")
    result = hive(f"SELECT COUNT(*), COUNT(DISTINCT id), SUM(IF(INSTR(name, ',')>0,1,0)) "
                  f"FROM {namespace}.sensors WHERE snapshot_id='{snapshot}';")
    comma_names = sum("," in r[4] for r in expected_sensors.values())
    require(result == f"{len(expected_sensors)}\t{len(expected_sensors)}\t{comma_names}",
            "Hive Sensors counts differ from source")
    flags = len([r for r in expected if r[6] == "010"])
    require(hive(f"SELECT COUNT(*) FROM {namespace}.traffic WHERE year='2022' AND month='01' AND day='01' "
                 "AND hour IN ('00','01') AND is_interpolated='010';") == str(flags),
            "Hive did not preserve the interpolation flag")
    print(f"PASS M04 join={count} unique_keys={count} sensors={len(expected_sensors)} "
          f"comma_names={comma_names} interpolation_010={flags} pruned_partitions=1", flush=True)
    print("PASS M00–M04 integrated test", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--traffic-extract", type=Path, required=True)
    args = parser.parse_args()
    os.environ["HADOOP_USER_NAME"] = "gomo"
    test(args.traffic_extract)
