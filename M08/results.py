"""Verify, archive and export one paired GO-MO analytics run."""
import argparse
from base64 import b64decode
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
import csv
from datetime import date, datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
from uuid import uuid4
import fcntl
from contextlib import ExitStack

from M05.clean import hive
from M06.hive import analytics as hive_branch
from M06.pig import analytics as pig_branch
from M08.reconcile import check, nullable

HERE = Path(__file__).resolve().parent
ROOT = "/gomo/results"
CLEAN = "/gomo/clean"
hdfs = pig_branch.hdfs
exists = pig_branch.exists
require = hive_branch.require


def run_id(value):
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", value):
        raise argparse.ArgumentTypeError("use 1–80 letters, digits, hyphens or underscores")
    return value


def date_parts(day):
    pairs = list(zip(("year", "month", "day"), day.isoformat().split("-")))
    predicate = " AND ".join(f"`{k}`='{v}'" for k, v in pairs)
    partition = "/".join(f"{k}={v}" for k, v in pairs)
    return predicate, partition


def inventory(paths):
    """Record sizes and HDFS checksums for visible data files."""
    files = {}
    for line in hdfs("-ls", "-R", *paths).splitlines():
        columns = line.split(maxsplit=7)
        if columns and columns[0].startswith("-"):
            path = columns[7]
            if not Path(path).name.startswith(("_", ".")):
                files[path] = {"bytes": int(columns[4])}
    if files:
        for line in hdfs("-checksum", *sorted(files)).splitlines():
            path, algorithm, value, *_ = line.split()
            files[path].update(algorithm=algorithm, checksum=value)
    require(all("checksum" in file for file in files.values()), "Missing HDFS checksum")
    return files


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def write_csv(path, headers, rows):
    with path.open("w", encoding="utf-8-sig", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(headers)
        writer.writerows(rows)


def safe_cell(value):
    # A location name comes from the data source and can be opened in a spreadsheet.
    return "'" + value if value.lstrip().startswith(("=", "+", "-", "@")) else value


def make_report(folder, day, archive_id, pig_id, audit, hive_rows, pig_rows, top):
    folder.mkdir()
    ranks = {hour: rank for hour, rank, _, _ in hive_rows["PEAK"]}
    write_csv(folder / "hourly_traffic.csv",
              ("hour_madrid", "sensors", "panel_sensors", "clean_rows", "usable_slots", "interpolated_slots",
               "low_quality_slots", "unknown_quality_slots", "estimated_passages", "panel_passages", "peak_rank"),
              ([*map(nullable, row), ranks.get(row[0], "")] for row in hive_rows["HOURLY"]))
    write_csv(folder / "top_locations.csv",
              ("rank", "sensor_id", "location", "district", "estimated_passages", "mean_rate_veh_per_hour"),
              ([rank, sensor, safe_cell(b64decode(name).decode("utf-8") if name != "NULL" else ""),
                nullable(district), passages, rate] for rank, sensor, name, district, passages, rate in top))

    levels = Counter(row[3] for row in pig_rows["traffic_levels"])
    states = Counter(row[-1] for row in pig_rows["traffic_levels"])
    write_csv(folder / "pig_levels.csv", ("level", "samples"),
              ((level, levels[level]) for level in ("LOW", "MODERATE", "HIGH", "UNKNOWN")))
    write_csv(folder / "pig_anomalies.csv",
              ("sensor_id", "madrid_time", "rate_veh_per_hour", "occupancy_pct", "delta_veh_per_hour",
               "source_error", "interpolation", "anomaly_codes"),
              sorted(pig_rows["anomalies"], key=lambda row: (row[1], int(row[0]))))
    write_csv(folder / "pig_congestion.csv",
              ("sensor_id", "start_madrid", "end_exclusive_madrid", "samples", "duration_min",
               "mean_occupancy_pct", "mean_speed_kmh"),
              sorted(pig_rows["congestion"], key=lambda row: (row[1], int(row[0]))))

    [daily] = hive_rows["DAILY"]
    summary = {
        "date_madrid": day.isoformat(), "included_hours": list(audit), "archive_run_id": archive_id,
        "pig_run_id": pig_id, "clean_rows": sum(audit.values()), "sensors": int(daily[2]),
        "complete_sensor_panel": int(daily[3]), "estimated_passages": nullable(daily[9]) or None,
        "peak_hours": [hour for hour, rank, *_ in hive_rows["PEAK"] if rank == "1"],
        "pig_levels": dict(levels), "pig_congestion_states": dict(states),
        "pig_anomalies": len(pig_rows["anomalies"]), "pig_congestion_episodes": len(pig_rows["congestion"]),
    }
    write_json(folder / "summary.json", summary)
    return {file.name: sha256(file.read_bytes()).hexdigest() for file in sorted(folder.iterdir())}


def clean_paths(partition, hours):
    return [f"{CLEAN}/{table}/{partition}/hour={hour}"
            for table in ("traffic_enriched", "traffic_quality") for hour in hours]


def archive(day, pig_id, archive_id, *, expected_sources=None):
    predicate, partition = date_parts(day)
    parent = f"{ROOT}/archive/{partition}"
    target = f"{parent}/run_id={archive_id}"
    pig_root = f"{ROOT}/pig/{partition}/run_id={pig_id}"
    live_hive = {name: f"{ROOT}/hive/{name}/{partition}" for name in hive_branch.TABLES}
    live_pig = {name: f"{pig_root}/{name}" for name in pig_branch.TABLES}
    with ExitStack() as stack:
        for name, mode in ((f".m08-{day}-{archive_id}.lock", fcntl.LOCK_EX),
                           (f".m05-gomo_clean-{day}.lock", fcntl.LOCK_SH),
                           (f".m06-gomo_hive-{day}.lock", fcntl.LOCK_SH)):
            lock = stack.enter_context(open(f"/var/lib/gomo/{name}", "a", encoding="utf-8"))
            fcntl.flock(lock, mode | fcntl.LOCK_NB)
        require(not exists(target), f"Archive run already exists: {target}")
        require(exists(pig_root), f"Pig run does not exist: {pig_root}")
        spec = predicate.replace(" AND ", ", ")
        catalog = hive(f"SHOW PARTITIONS gomo_clean.traffic_enriched PARTITION ({spec});")
        hours = sorted(row.removeprefix(f"{partition}/hour=") for row in catalog.splitlines())
        require(hours and all(re.fullmatch(r"(0[0-9]|1[0-9]|2[0-3])", hour) for hour in hours),
                f"No valid Clean partitions for {day}: {catalog}")
        source_paths = [*clean_paths(partition, hours), *live_hive.values(), *live_pig.values()]
        before = inventory(source_paths)
        if expected_sources is not None:
            require(before == expected_sources, "Clean or analytics changed since the publication checkpoint")
        print(f"VERIFY	{day}	{pig_id}	{archive_id}	hours={','.join(hours)}", flush=True)

        sql = (HERE / "reconcile.hql").read_text(encoding="utf-8").replace("${hivevar:day_filter}", predicate)
        with ThreadPoolExecutor(max_workers=2) as pool:
            reconciliation = pool.submit(hive, sql)
            hive_sql = hive_branch.query("verify.hql", clean_db="gomo_clean", result_db="gomo_hive",
                                         day_filter=predicate, hour_count=len(hours))
            hive_report = hive(hive_sql)
            source = defaultdict(list)
            for line in reconciliation.result().splitlines():
                key, *values = line.split("\t")
                source[key].append(values)
        audit = {hour: int(rows) for hour, _, rows in source["AUDIT"]}
        require(sorted(audit) == hours and len(audit) == len(source["AUDIT"]),
                "M05 audit does not have exactly one record for every included hour")
        audit = dict(sorted(audit.items()))
        hive_rows = hive_branch.verify(hive_report, hours, f"{ROOT}/hive", partition)
        pig_rows = pig_branch.verify(day, audit, pig_root)
        check(source["CLEAN"], pig_rows, hive_rows, source["HIVE_SENSOR"], audit)

        staging = f"{parent}/.staging-{uuid4().hex}"
        hdfs("-mkdir", "-p", f"{staging}/hive", f"{staging}/report")
        copies = {**{loc: f"{staging}/hive/{name}" for name, loc in live_hive.items()},
                  pig_root: f"{staging}/pig"}
        with ThreadPoolExecutor(max_workers=4) as pool:
            for result in pool.map(lambda args: hdfs("-cp", "-p", *args), copies.items()):
                if result.strip():
                    print(result.strip(), flush=True)
        copied = inventory([f"{staging}/hive", f"{staging}/pig"])
        expected = {dst + file.removeprefix(src): properties
                    for src, dst in copies.items() for file, properties in before.items()
                    if file.startswith(src + "/")}
        require(copied == expected, "Archived files differ from the verified branch results")
        require(before == inventory(source_paths), "A source file changed during verification or archive copy")

        with TemporaryDirectory(prefix="gomo-m08-") as tmp:
            work = Path(tmp)
            report = work / "report"
            reports = make_report(report, day, archive_id, pig_id, audit, hive_rows, pig_rows, source["NAMED_TOP"])
            manifest = {
                "schema_version": 1, "status": "verified", "created_utc": datetime.now(timezone.utc).isoformat(),
                "date_madrid": day.isoformat(), "archive_run_id": archive_id, "pig_run_id": pig_id,
                "source_clean_hours": audit,
                "sensor_snapshot_by_hour": {hour: snapshot for hour, snapshot, _ in source["AUDIT"]},
                "live_hive_paths": live_hive, "published_pig_paths": live_pig,
                "source_hdfs_files": before,
                "archived_hdfs_files": {path.removeprefix(staging + "/"): info for path, info in copied.items()},
                "hive_rows": dict(zip(hive_branch.TABLES,
                                      (len(hive_rows["HOURLY"]), 1, len(hive_rows["PEAK"]),
                                       len(source["HIVE_SENSOR"]), len(hive_rows["TOP"])))),
                "pig_rows": {name: len(rows) for name, rows in pig_rows.items()},
                "report_sha256": reports,
            }
            for file in sorted(report.iterdir()):
                hdfs("-put", str(file), f"{staging}/report/")
            write_json(work / "manifest.json", manifest)
            hdfs("-put", str(work / "manifest.json"), f"{staging}/manifest.json")
        hdfs("-mv", staging, target)
        print(f"PASS M08	{target}	{sum(audit.values())} Clean rows	10 verified outputs", flush=True)


def export(day, archive_id, destination):
    _, partition = date_parts(day)
    archive_root = f"{ROOT}/archive/{partition}/run_id={archive_id}"
    require(not destination.exists(), f"Export already exists: {destination}")
    manifest = json.loads(hdfs("-cat", f"{archive_root}/manifest.json"))
    require(manifest["status"] == "verified" and manifest["archive_run_id"] == archive_id
            and manifest["date_madrid"] == day.isoformat(), "Archive manifest does not match requested run")
    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".m08-export-", dir=destination.parent) as tmp:
        report = Path(tmp) / "report"
        report.mkdir()
        for name, expected in manifest["report_sha256"].items():
            require(re.fullmatch(r"[a-z_]+\.(csv|json)", name), f"Unexpected report filename: {name}")
            data = subprocess.check_output(["hdfs", "dfs", "-cat", f"{archive_root}/report/{name}"])
            require(sha256(data).hexdigest() == expected, f"Export checksum differs for {name}")
            (report / name).write_bytes(data)
        write_json(report / "manifest.json", manifest)
        report.rename(destination)
    print(f"PASS export	{destination}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for subcommand in ("archive", "export"):
        sub = commands.add_parser(subcommand)
        sub.add_argument("--date", required=True, type=date.fromisoformat)
        sub.add_argument("--run-id", required=True, type=run_id)
        if subcommand == "archive":
            sub.add_argument("--pig-run-id", required=True, type=run_id)
        else:
            sub.add_argument("--destination", required=True, type=Path)
    args = parser.parse_args()
    if args.command == "archive":
        archive(args.date, args.pig_run_id, args.run_id)
    else:
        export(args.date, args.run_id, args.destination)


if __name__ == "__main__":
    main()
