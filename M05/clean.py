"""Build and verify hourly GO-MO Clean partitions in Hive on Tez."""
import argparse
from datetime import date
import fcntl
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
from uuid import uuid4

HERE = Path(__file__).resolve().parent
MAPJOIN_MAX_BYTES = 4 * 1024**2
MAPJOIN_MAX_ROWS = 50_000
QUALITY_WRITE_TABLE = "traffic_quality_versioned"
AUDIT_FIELDS = ("raw_rows", "invalid_key_rows", "duplicate_rows", "clean_rows", "matched_rows",
                "unmatched_rows", "unmatched_sensor_ids", "missing_measure_cells", "invalid_measure_cells",
                "invalid_flag_rows")
TEZ = """SET hive.execution.engine=tez;
SET hive.tez.exec.print.summary=false;
SET hive.ignore.mapjoin.hint=false;
SET hive.stats.autogather=false;
"""


def command(*args):
    return subprocess.check_output(args, text=True, encoding="utf-8", stdin=subprocess.DEVNULL)


def hive(sql):
    with TemporaryDirectory(prefix="gomo-m05-") as temp:
        script = Path(temp) / "batch.hql"
        script.write_text(sql, encoding="utf-8")
        return command(
            "beeline", "-u", "jdbc:hive2://127.0.0.1:10000/default", "-n", "gomo",
            "--silent=true", "--showHeader=false", "--outputformat=tsv2",
            "--hiveconf", "hive.server2.in.place.progress=false", "-f", str(script),
        ).strip()


def partition(day, hour, separator):
    values = (*day.isoformat().split("-"), hour)
    if separator == "/":
        return "/".join(f"{key}={value}" for key, value in zip(("year", "month", "day", "hour"), values))
    return ", ".join(f"`{key}`='{value}'" for key, value in zip(("year", "month", "day", "hour"), values))


def render(template, **values):
    return re.sub(r"@(\w+)@", lambda match: values[match[1]], (HERE / template).read_text(encoding="utf-8"))


def insert_statements(clean_db, day, hour, snapshot, strategy, run_id):
    spec = partition(day, hour, ",")
    keep = "valid_key AND traffic_rank=1"
    return f"""
INSERT OVERWRITE TABLE {clean_db}.traffic_enriched PARTITION ({spec})
SELECT sensor_id, entry_date, traffic_intensity, sensor_occupancy, avg_speed,
  read_error, is_interpolated, sensor_matched, '{snapshot}',
  element_type, district, internal_code, name, utm_x, utm_y, longitude, latitude,
  lanes, max_speed, osm_name
WHERE partition_hour='{hour}' AND {keep}

INSERT OVERWRITE TABLE {clean_db}.{QUALITY_WRITE_TABLE} PARTITION ({spec})
SELECT '{snapshot}', '{strategy}', COUNT(*),
  COUNT(CASE WHEN NOT valid_key THEN 1 END),
  COUNT(CASE WHEN valid_key AND traffic_rank>1 THEN 1 END),
  COUNT(CASE WHEN {keep} THEN 1 END),
  COUNT(CASE WHEN {keep} AND sensor_matched THEN 1 END),
  COUNT(CASE WHEN {keep} AND NOT sensor_matched THEN 1 END),
  COUNT(DISTINCT CASE WHEN {keep} AND NOT sensor_matched THEN sensor_id END),
  COUNT(CASE WHEN raw_intensity IS NULL THEN 1 END)
    + COUNT(CASE WHEN raw_occupancy IS NULL THEN 1 END)
    + COUNT(CASE WHEN raw_speed IS NULL THEN 1 END),
  COUNT(CASE WHEN raw_intensity IS NOT NULL AND traffic_intensity IS NULL THEN 1 END)
    + COUNT(CASE WHEN raw_occupancy IS NOT NULL AND sensor_occupancy IS NULL THEN 1 END)
    + COUNT(CASE WHEN raw_speed IS NOT NULL AND avg_speed IS NULL THEN 1 END),
  COUNT(CASE WHEN (raw_error IS NOT NULL AND read_error IS NULL)
               OR (raw_interpolated IS NOT NULL AND is_interpolated IS NULL) THEN 1 END),
  '{run_id}'
WHERE partition_hour='{hour}'
"""


def verify_files(location, expected_rows, data_files=None):
    if data_files is None:
        listing = command("hdfs", "dfs", "-ls", location)
        paths = [line.split(maxsplit=7)[-1] for line in listing.splitlines() if line.startswith("-")]
        data_files = [path for path in paths if not Path(path).name.startswith((".", "_"))]
    rows = 0
    if data_files:
        dump = command("hive", "--orcfiledump", *data_files)
        codecs = re.findall(r"(?m)^Compression:\s*(\w+)", dump)
        file_rows = re.findall(r"(?m)^Rows:\s*(\d+)", dump)
        if codecs != ["SNAPPY"] * len(data_files) or len(file_rows) != len(data_files):
            raise RuntimeError(f"Unexpected ORC metadata at {location}:\n{dump}")
        rows = sum(map(int, file_rows))
    if rows != expected_rows:
        raise RuntimeError(f"Expected {expected_rows} ORC rows at {location}, found {rows}")
    print(f"ORC\tSNAPPY\t{len(data_files)}\t{rows}\t{location}", flush=True)


def run(day, hours, snapshot, *, mapjoin_limit=MAPJOIN_MAX_BYTES,
        raw_db="gomo_raw", raw_root="/gomo/raw",
        clean_db="gomo_clean", clean_root="/gomo/clean"):
    if not re.fullmatch(r"[A-Za-z0-9_-]+", snapshot):
        raise ValueError("Invalid sensor snapshot ID")
    with open(f"/var/lib/gomo/.m05-{clean_db}-{day}.lock", "a", encoding="utf-8") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return build(day, hours, snapshot, mapjoin_limit, raw_db, raw_root, clean_db, clean_root)


def build(day, hours, snapshot, mapjoin_limit, raw_db, raw_root, clean_db, clean_root):
    run_id = uuid4().hex
    strategy, sql = prepare_sql(day, hours, snapshot, mapjoin_limit, raw_db, raw_root,
                                clean_db, clean_root, run_id=run_id)
    hive(sql)
    verified = verify_clean(day, hours, snapshot, strategy, run_id=run_id, clean_db=clean_db, clean_root=clean_root)
    return {hour: tuple(value["quality_counts"][field] for field in AUDIT_FIELDS)
            for hour, value in verified["partitions"].items()}


def prepare_sql(day, hours, snapshot, mapjoin_limit=MAPJOIN_MAX_BYTES,
                raw_db="gomo_raw", raw_root="/gomo/raw", clean_db="gomo_clean", clean_root="/gomo/clean",
                *, run_id, tez=TEZ):
    if not re.fullmatch(r"[A-Za-z0-9_-]+", snapshot):
        raise ValueError("Invalid sensor snapshot ID")
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", run_id):
        raise ValueError("Invalid Clean run ID")
    year, month, dom = day.isoformat().split("-")
    hours_sql = ", ".join(f"'{hour}'" for hour in hours)
    location = f"{raw_root}/sensors/snapshot_id={snapshot}"
    size = int(command("hdfs", "dfs", "-du", "-s", location).split()[0])
    preflight = hive(tez + f"""
SHOW PARTITIONS {raw_db}.traffic PARTITION (`year`='{year}', `month`='{month}', `day`='{dom}');
SELECT COUNT(*), COUNT(DISTINCT sensor_id), COUNT(sensor_id)
FROM (
  SELECT CASE WHEN TRIM(id) RLIKE '^[0-9]+([.]0+)?$'
    THEN CAST(REGEXP_REPLACE(TRIM(id),'[.]0+$','') AS INT) END AS sensor_id
  FROM {raw_db}.sensors WHERE snapshot_id='{snapshot}'
) t;
""").splitlines()
    missing = {partition(day, hour, "/") for hour in hours} - set(preflight[:-1])
    if missing:
        raise ValueError(f"Traffic partitions not registered: {', '.join(sorted(missing))}")
    sensor_rows, sensor_ids, valid_sensor_rows = map(int, preflight[-1].split("\t"))
    if not sensor_ids:
        raise ValueError(f"Snapshot {snapshot} contains no usable sensor IDs")
    use_mapjoin = size <= mapjoin_limit and sensor_rows <= MAPJOIN_MAX_ROWS
    strategy = "MAPJOIN" if use_mapjoin else "SHUFFLE"
    print(f"Sensors\t{snapshot}\t{size} bytes\t{sensor_rows} rows\t{sensor_ids} unique IDs\t"
          f"{sensor_rows - valid_sensor_rows} invalid keys\t{valid_sensor_rows - sensor_ids} duplicates",
          flush=True)

    write_table = f"{clean_db}.{QUALITY_WRITE_TABLE}"
    schema = render("schema.hql", clean_db=clean_db, clean_root=clean_root)
    hive(schema + f"\nCREATE EXTERNAL TABLE IF NOT EXISTS {write_table} LIKE {clean_db}.traffic_quality "
                  f"LOCATION '{clean_root}/traffic_quality' "
                  "TBLPROPERTIES ('orc.compress'='SNAPPY', 'external.table.purge'='false');")
    columns = hive(f"DESCRIBE {write_table};").splitlines()
    if not any(line.split("\t", 1)[0].strip() == "clean_run_id" for line in columns):
        try:
            hive(f"ALTER TABLE {write_table} ADD COLUMNS (clean_run_id STRING) CASCADE;")
        except subprocess.CalledProcessError:
            columns = hive(f"DESCRIBE {write_table};").splitlines()
            if not any(line.split("\t", 1)[0].strip() == "clean_run_id" for line in columns):
                raise
    inserts = "".join(insert_statements(clean_db, day, hour, snapshot, strategy, run_id) for hour in hours)
    query = render("clean.hql", raw_db=raw_db, snapshot=snapshot, date=day.isoformat(),
                   year=year, month=month, day=dom, hours=hours_sql, inserts=inserts,
                   hint="/*+ MAPJOIN(s) */" if use_mapjoin else "").strip() + ";\n"
    settings = tez + f"SET hive.auto.convert.join={str(use_mapjoin).lower()};\n"
    settings += "SET hive.auto.convert.join.noconditionaltask.size=33554432;\n"
    plan = hive(settings + "SET hive.execution.engine;\nEXPLAIN " + query)
    operators = [line.strip() for line in plan.splitlines() if "Join Operator" in line]
    if ("Map Join Operator" in plan) != use_mapjoin or "hive.execution.engine=tez" not in plan:
        raise RuntimeError(f"Unexpected Hive plan for {strategy}: {operators}")
    print(f"Plan\tTez\t{strategy}", flush=True)
    register = "".join(
        f"ALTER TABLE {clean_db}.traffic_quality ADD IF NOT EXISTS PARTITION ({partition(day, hour, ',')}) "
        f"LOCATION '{clean_root}/traffic_quality/{partition(day, hour, '/')}';\n" for hour in hours
    )
    return strategy, settings + query + register


def clean_files(locations):
    """Read every visible ORC file through HDFS and hash its bytes."""
    files = {location: {} for location in locations}
    for line in command("hdfs", "dfs", "-ls", *locations).splitlines():
        if not line.startswith(("-", "d")):
            continue
        fields = line.split(maxsplit=7)
        path = fields[7]
        parent, name = path.rsplit("/", 1)
        if name.startswith((".", "_")):
            continue
        if not fields[0].startswith("-") or parent not in files:
            raise RuntimeError(f"Unexpected entry in Clean: {path}")
        files[parent][path] = {"bytes": int(fields[4])}
    entries = sorted((path, info) for group in files.values() for path, info in group.items())
    if not entries:
        return files
    with subprocess.Popen(["hdfs", "dfs", "-cat", *(path for path, _ in entries)],
                          stdin=subprocess.DEVNULL, stdout=subprocess.PIPE) as process:
        for path, info in entries:
            digest = sha256()
            remaining = info["bytes"]
            while remaining:
                block = process.stdout.read(min(remaining, 1024 * 1024))
                if not block:
                    raise RuntimeError(f"Unreadable or truncated Clean file: {path}")
                remaining -= len(block)
                digest.update(block)
            info["sha256"] = digest.hexdigest()
        if process.stdout.read(1) or process.wait():
            raise RuntimeError(f"Clean files could not be read at their listed sizes: {locations}")
    return files


def clean_version(manifest):
    payload = {key: value for key, value in manifest.items() if key != "clean_version"}
    return sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()


def verify_clean(day, hours, snapshot, strategy, *, run_id, sensor_metadata=None,
                 clean_db="gomo_clean", clean_root="/gomo/clean", tez=TEZ):
    tables = ("traffic_enriched", "traffic_quality")
    paths = {hour: partition(day, hour, "/") for hour in sorted(hours)}
    if not paths or len(paths) != len(hours):
        raise ValueError("Verify Clean requires distinct partition hours")
    locations = [f"{clean_root}/{table}/{path}" for path in paths.values() for table in tables]
    before = clean_files(locations)
    year, month, dom = day.isoformat().split("-")
    day_filter = f"`year`='{year}' AND `month`='{month}' AND `day`='{dom}'"
    hours_sql = ", ".join(f"'{hour}'" for hour in hours)
    predicate = f"{day_filter} AND `hour` IN ({hours_sql})"
    catalog_tables = (*tables, QUALITY_WRITE_TABLE)
    partition_sql = "".join(
        f"DESCRIBE FORMATTED {clean_db}.{table} PARTITION ({partition(day, hour, ',')});\n"
        for hour in paths for table in catalog_tables
    )
    audit = hive(tez + partition_sql + f"""
SELECT 'QUALITY', `hour`, sensor_snapshot_id, join_strategy, clean_run_id,
       raw_rows, invalid_key_rows, duplicate_rows,
       clean_rows, matched_rows, unmatched_rows, unmatched_sensor_ids,
       missing_measure_cells, invalid_measure_cells, invalid_flag_rows
FROM {clean_db}.{QUALITY_WRITE_TABLE} WHERE {predicate} ORDER BY `hour`;
SELECT 'READBACK', `hour`, COUNT(*), COUNT(DISTINCT sensor_id, entry_date),
       COUNT(CASE WHEN sensor_matched THEN 1 END), COUNT(CASE WHEN NOT sensor_matched THEN 1 END),
       COUNT(DISTINCT CASE WHEN NOT sensor_matched THEN sensor_id END),
       COUNT(CASE WHEN sensor_snapshot_id='{snapshot}' AND
                       SUBSTR(CAST(entry_date AS STRING),1,13)=CONCAT('{day} ', `hour`) THEN 1 END)
FROM {clean_db}.traffic_enriched WHERE {predicate} GROUP BY `hour`;
""")
    lines = [line.split("\t") for line in audit.splitlines()]
    registered = [fields[1].strip() for fields in lines if fields[0].strip() == "Location:"]
    default_fs = command("hdfs", "getconf", "-confKey", "fs.defaultFS").strip().rstrip("/")
    expected_locations = [f"{default_fs}{clean_root}/{table}/{path}"
                          for path in paths.values() for table in (*tables, "traffic_quality")]
    if registered != expected_locations:
        raise RuntimeError(f"Unexpected Hive partition locations for {day}: {registered}")
    readback = {}
    stats = {}
    for line in audit.splitlines():
        if line.startswith("READBACK\t"):
            _, hour, *counts = line.split("\t")
            readback[hour] = tuple(map(int, counts))
        if not line.startswith("QUALITY\t"):
            continue
        _, hour, source, join, written_run, *values = line.split("\t")
        counts = list(map(int, values))
        raw, invalid, duplicates, clean, matched, unmatched, unmatched_ids, *_ = counts
        if (source, join, written_run) != (snapshot, strategy, run_id):
            raise RuntimeError(f"Clean snapshot, join or run version differs for {day} {hour}: {source}/{join}/{written_run}")
        if (hour in stats or min(counts) < 0 or raw != invalid + duplicates + clean
                or clean != matched + unmatched or unmatched_ids > unmatched):
            raise RuntimeError(f"Invalid audit totals: {line}")
        stats[hour] = counts
    if stats.keys() != paths.keys() or readback.keys() - paths.keys():
        raise RuntimeError(f"Unexpected Clean output hours for {day}: quality={list(stats)}, data={list(readback)}")
    print("hour\tsnapshot\tjoin\traw\tinvalid_key\tduplicate\tclean\tmatched\tunmatched\t"
          "unmatched_ids\tmissing_measure_cells\tinvalid_measure_cells\tinvalid_flag_rows", flush=True)
    partitions = {}
    for hour, path in paths.items():
        counts = stats[hour]
        clean, matched, unmatched, unmatched_ids = counts[3:7]
        if readback.get(hour, (0,) * 6) != (clean, clean, matched, unmatched, unmatched_ids, clean):
            raise RuntimeError(f"Hive readback differs from audit for {day} {hour}: {readback.get(hour)}")
        print(hour, snapshot, strategy, *counts, sep="\t", flush=True)
        entry = partitions[hour] = {"partition": path, "quality_counts": dict(zip(AUDIT_FIELDS, counts)), "tables": {}}
        for table, rows in zip(tables, (clean, 1)):
            location = f"{clean_root}/{table}/{path}"
            verify_files(location, rows, sorted(before[location]))
            entry["tables"][table] = {"location": location, "rows": rows, "files": before[location]}
    if clean_files(locations) != before:
        raise RuntimeError(f"Clean files changed during verification for {day}")
    manifest = {"schema_version": 1, "run_id": run_id, "date_madrid": day.isoformat(), "database": clean_db,
                "sensor_snapshot_id": snapshot, "sensor_metadata": sensor_metadata, "join_strategy": strategy,
                "partitions": partitions}
    manifest["clean_version"] = clean_version(manifest)
    print(f"PASS M05 Hive readback, ORC and Snappy: {manifest['clean_version']}", flush=True)
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    parser.add_argument("--hours", required=True, nargs="+", choices=tuple(f"{hour:02d}" for hour in range(24)))
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--no-mapjoin", action="store_true", help="force a shuffle join")
    args = parser.parse_args()
    run(args.date, sorted(set(args.hours)), args.snapshot, mapjoin_limit=0 if args.no_mapjoin else MAPJOIN_MAX_BYTES)


if __name__ == "__main__":
    main()
