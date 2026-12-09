"""Load and verify a versioned sensor snapshot through MySQL and Sqoop."""
import argparse
import csv
from decimal import Decimal
import fcntl
import hashlib
import io
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from uuid import uuid4

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "M04"))
from raw_storage import BASE, hdfs, hive, register, scan_files
if __package__:
    from . import sensor_metadata
else:
    import sensor_metadata

FIELDS = "id element_type district internal_code name utm_x utm_y longitude latitude lanes max_speed osm_name".split()
INTS = {0, 2, 9, 10}
DECIMALS = {5, 6, 7, 8}
REQUIRED = {0, 1, 3, 5, 6}


def rows_from_csv(text, header=False, sqoop=False):
    reader = csv.reader(io.StringIO(text, newline=""), strict=True,
                        escapechar="\\" if sqoop else None)
    if header and next(reader) != FIELDS:
        raise ValueError("Unexpected Sensors header")
    rows = {}
    for row in reader:
        if len(row) != len(FIELDS):
            raise ValueError(f"Wrong field count at line {reader.line_num}")
        for i, val in enumerate(row):
            if any(c in val for c in ("\0", "\r", "\n")):
                raise ValueError("Sensors CSV fields must fit on a single line")
            if not val:
                if i in REQUIRED:
                    raise ValueError(f"Missing {FIELDS[i]} at line {reader.line_num}")
            elif i in INTS | DECIMALS:
                number = Decimal(val)
                if not number.is_finite() or (i in INTS and number != number.to_integral_value()):
                    raise ValueError(f"Invalid {FIELDS[i]}: {val}")
                row[i] = str(int(number)) if i in INTS else format(number.normalize(), "f")
        if row[0] in rows:
            raise ValueError(f"Duplicate id {row[0]}")
        rows[row[0]] = tuple(row)
    if not rows:
        raise ValueError("No Sensors records")
    return rows


def mysql(sql):
    return subprocess.check_output(
        ["mysql", "--default-character-set=utf8mb4", "--batch", "--skip-column-names", "gomo_sensors"],
        input=sql, text=True, encoding="utf-8")


def literal(value):
    return "NULL" if not value else "CONVERT(0x" + value.encode("utf-8").hex() + " USING utf8mb4)"


def fs_exists(path):
    return subprocess.run(["hdfs", "dfs", "-test", "-e", path]).returncode == 0


def assert_same(expected, observed, name):
    if expected != observed:
        missing = len(expected.keys() - observed.keys())
        extra = len(observed.keys() - expected.keys())
        changed = [key for key in expected.keys() & observed.keys() if expected[key] != observed[key]]
        raise RuntimeError(f"{name}: missing={missing}, extra={extra}, changed={len(changed)}"
                           f" (example IDs: {sorted(changed)[:4]})")


def import_snapshot(source, *, capability_manifest=None, capability_source=None, operating_source=None):
    payload = source.read_bytes()
    expected = rows_from_csv(payload.decode("utf-8-sig"), header=True)
    checksum = hashlib.sha256(payload).hexdigest()
    snapshot = "sqoop_" + checksum[:24]
    profile = sensor_metadata.capability_files(
        capability_manifest or HERE.parent / "M01/coverage/manifest.json", checksum,
        explicit=capability_manifest is not None, capability_source=capability_source,
    )
    activity = sensor_metadata.operating_metadata(operating_source, checksum, expected)
    where = f"snapshot_id='{snapshot}'"
    fields = ", ".join(FIELDS)
    mysql((HERE / "schema.sql").read_text(encoding="utf-8"))
    count = int(mysql(f"SELECT COUNT(*) FROM traffic_sensors WHERE {where};"))
    if count == 0:
        sql = ["START TRANSACTION;"]
        values = list(expected.values())
        for start in range(0, len(values), 500):
            records = ["('" + snapshot + "'," + ",".join(map(literal, row)) + ")"
                       for row in values[start:start + 500]]
            sql.append(f"INSERT INTO traffic_sensors (snapshot_id, {fields}) VALUES " + ",".join(records) + ";")
        sql.append("COMMIT;")
        mysql("\n".join(sql))

    # HEX makes the MySQL CLI round-trip independent of its escape rules.
    columns = ", ".join(f"IFNULL(HEX(CAST({field} AS CHAR)), '')" for field in FIELDS)
    mysql_output = mysql(f"SELECT {columns} FROM traffic_sensors WHERE {where};")
    csv_buffer = io.StringIO()
    writer = csv.writer(csv_buffer)
    for line in mysql_output.splitlines():
        writer.writerow([bytes.fromhex(col).decode("utf-8") for col in line.split("\t")])
    assert_same(expected, rows_from_csv(csv_buffer.getvalue()), "MySQL")

    completed = hdfs("-ls", f"{BASE}/.staging", capture=True).stdout.decode().splitlines()
    stages = [line.split()[-1] for line in completed if line.startswith("d")
              and line.split()[-1].startswith(f"{BASE}/.staging/{snapshot}-")]
    final = f"{BASE}/sensors/snapshot_id={snapshot}"
    reused = fs_exists(final)
    if not reused:
        stage = next((path for path in stages if fs_exists(path + "/_SUCCESS")), None)
        if stage is None:
            stage = f"{BASE}/.staging/{snapshot}-{uuid4().hex}"
            run_sqoop(fields, where, stage)
        assert_same(expected, rows_from_csv(hdfs("-cat", stage + "/part-m-*", capture=True).stdout.decode("utf-8"),
                                          sqoop=True), "Sqoop HDFS staging")
        hdfs("-mv", stage, final)
    assert_same(expected, rows_from_csv(hdfs("-cat", final + "/part-m-*", capture=True).stdout.decode("utf-8"),
                                      sqoop=True), "Raw HDFS")
    groups = scan_files()
    register({key: sizes for key, sizes in groups.items() if key == ("sensors", f"snapshot_id={snapshot}")})
    commas = sum("," in row[4] for row in expected.values())
    result = hive(f"SELECT COUNT(*), COUNT(DISTINCT id), SUM(IF(INSTR(name, ',')>0,1,0)) "
                  f"FROM gomo_raw.sensors WHERE {where};")
    if result != f"{len(expected)}\t{len(expected)}\t{commas}":
        raise RuntimeError(f"Unexpected Hive counts: {result}")
    metadata = sensor_metadata.publish(snapshot, checksum, expected, profile, activity)
    print(f"PASS M03 snapshot={snapshot} rows={len(expected)} unique_ids={len(expected)} "
          f"comma_names={commas} reused={reused} metadata_version={metadata['version']} "
          f"capability={'available' if profile else 'unknown'} operation={activity['status']}", flush=True)


def run_sqoop(fields, where, stage):
    with TemporaryDirectory(prefix="gomo-sqoop-") as work:
        subprocess.run(
            ["chown", "gomo:gomo", work], check=True)
        query = f"SELECT {fields} FROM traffic_sensors WHERE {where} AND $CONDITIONS"
        command = ["sqoop", "import", "--connect",
                   "jdbc:mysql://127.0.0.1:13306/gomo_sensors?sslMode=DISABLED&allowPublicKeyRetrieval=true",
                   "--username", "gomo_sqoop", "--password-file", "file:///var/lib/gomo/mysql-sqoop.password",
                   "--driver", "com.mysql.cj.jdbc.Driver", "--query", query, "--target-dir", stage,
                   "--num-mappers", "1", "--outdir", work, "--bindir", work, "--as-textfile",
                   "--fields-terminated-by", ",", "--optionally-enclosed-by", '"', "--escaped-by", "\\",
                   "--null-string", "", "--null-non-string", ""]
        subprocess.run(["runuser", "-u", "gomo", "--preserve-environment", "--", *command],
                       cwd=work, check=True, start_new_session=True, stdin=subprocess.DEVNULL)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", type=Path, default=HERE.parent / "data/traffic_sensors.csv")
    parser.add_argument("--capability-manifest", type=Path, help="M01 coverage/manifest.json for this Sensors CSV")
    parser.add_argument("--capability-source", type=Path, help="original capability declarations referenced by M01")
    parser.add_argument("--operating-metadata", type=Path, help="source-supplied effective times and operating schedule")
    args = parser.parse_args()
    # M00 runs simple Hadoop authentication on the local lab cluster.
    os.environ["HADOOP_USER_NAME"] = "gomo"
    with open("/var/lib/gomo/m03.lock", "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        import_snapshot(args.csv, capability_manifest=args.capability_manifest,
                        capability_source=args.capability_source, operating_source=args.operating_metadata)
