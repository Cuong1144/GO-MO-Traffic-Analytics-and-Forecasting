"""Send minute batches to HDFS and publish 15-minute averages through Flume."""
import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import csv
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from math import isfinite
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from time import monotonic, sleep

from M03.sensor_metadata import json_bytes
from M05.clean import command

ROOT = Path(__file__).resolve().parents[1]
FIRST_SENSOR_ID = 800001
DEFAULT_SENSOR_COUNT = 100
MINUTE = timedelta(minutes=1)


def observation(sensor, minute):
    index = sensor - FIRST_SENSOR_ID
    return (400 + (index * 37 + minute * 53) % 1800,
            5 + (index + minute * 3) % 35,
            15 + (index * 3 + minute) % 46)


def sensors_csv(destination, sensor_ids):
    with destination.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow("id element_type district internal_code name utm_x utm_y longitude latitude lanes max_speed osm_name".split())
        for sensor in sensor_ids:
            writer.writerow((sensor, "URB", 1, f"SIM-{sensor}", f"Simulated sensor {sensor}",
                             440000, 4470000, -3.7, 40.4, 2, 50, "Synthetic test route"))


def dump_minute(local_csv, remote, at, minute, mode, sensor_ids):
    timestamp = at.isoformat(sep=" ")
    rows = [f"{sensor},{timestamp},{rate},{occ},{speed},N,0\n"
            for sensor in sensor_ids for rate, occ, speed in [observation(sensor, minute)]]
    data = "".join(rows).encode()
    local_csv.write_bytes(data)
    sent = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
    command("hdfs", "dfs", "-put", str(local_csv), remote)
    received = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
    ready = local_csv.with_suffix(".json")
    ready.write_bytes(json_bytes({
        "schema_version": 1, "sample_time": timestamp, "received_utc": received,
        "rows": len(rows), "sha256": sha256(data).hexdigest(),
        "expected_sensor_ids": list(sensor_ids),
    }))
    directory = remote.rsplit("/", 2)[0]
    command("hdfs", "dfs", "-put", str(ready), f"{directory}/minute-ready/{ready.name}")
    print(f"MINUTE\t{mode}\t{received}\t{at.isoformat()}\t{len(rows)}\t{remote}\t{sent}", flush=True)


def publish_hour(hour, rows, target, log):
    start = hour.strftime("%Y-%m-%dT%H")
    end = (hour + timedelta(hours=1)).strftime("%Y-%m-%dT%H")
    target.write_text("".join(rows), encoding="utf-8")
    with log.open("wb") as stream:
        subprocess.run(["bash", str(ROOT / "M02/run.sh"), "--extract", "--csv", str(target),
                        "--start", start, "--end", end], stdout=stream, stderr=subprocess.STDOUT, check=True)
    print(f"FLUME\t{start}\t{len(rows)}\t{log}", flush=True)


def run(start, minutes, warmup, work, sensor_count, minute_only, interval_seconds=60):
    run_id = work.name
    if not run_id.startswith("sim_") or not run_id.replace("_", "").isalnum():
        raise ValueError("Use an output directory name starting with sim_, with letters and digits")
    work.mkdir(parents=True, exist_ok=False)
    remote = f"/gomo/simulation/{run_id}/minute"
    if subprocess.run(["hdfs", "dfs", "-test", "-e", remote], check=False).returncode == 0:
        raise ValueError(f"Minute landing already exists: {remote}")
    command("hdfs", "dfs", "-mkdir", "-p", remote, f"/gomo/simulation/{run_id}/minute-ready")
    sensor_ids = range(FIRST_SENSOR_ID, FIRST_SENSOR_ID + sensor_count)
    sensors_csv(work / "sensors.csv", sensor_ids)
    print(f"SENSORS\t{sensor_count}\t{work / 'sensors.csv'}", flush=True)

    totals = defaultdict(lambda: [0, 0, 0])
    hour_rows = []
    futures = []
    with TemporaryDirectory(prefix="gomo-sim-") as tmp, ThreadPoolExecutor(max_workers=1) as pool:
        for minute in range(minutes):
            if minute == warmup:
                origin = monotonic()
            if minute >= warmup:
                deadline = origin + interval_seconds * (minute - warmup)
                while (remaining := deadline - monotonic()) > 0:
                    sleep(min(remaining, 1))
            stamp = start + minute * MINUTE
            name = f"{stamp:%Y%m%dT%H%M}.csv"
            dump_minute(Path(tmp) / name, f"{remote}/{name}", stamp, minute,
                        "warmup" if minute < warmup else "live", sensor_ids)
            if minute_only:
                continue
            for sensor in sensor_ids:
                for index, value in enumerate(observation(sensor, minute)):
                    totals[sensor][index] += value
            if stamp.minute % 15 == 14:
                slot = (stamp - 14 * MINUTE).isoformat(sep=" ")
                for sensor, values in totals.items():
                    rate, occ, speed = ((value + 7) // 15 for value in values)
                    hour_rows.append(f"{sensor},{slot},{rate},{occ},{speed},N,0\n")
                totals.clear()
            if stamp.minute == 59 or minute == minutes - 1:
                hour = stamp.replace(minute=0)
                stem = f"{hour:%Y%m%dT%H}"
                futures.append(pool.submit(publish_hour, hour, hour_rows, work / f"{stem}.csv", work / f"{stem}-flume.log"))
                hour_rows = []
        for future in futures:
            future.result()
    print(f"PASS minute landing\t{minutes * sensor_count} samples\t{minutes - warmup} live batches", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=datetime.fromisoformat, required=True,
                        help="timezone-free synthetic event time on a quarter-hour boundary")
    parser.add_argument("--minutes", type=int, default=60)
    parser.add_argument("--sensors", type=int, default=DEFAULT_SENSOR_COUNT)
    parser.add_argument("--minute-only", action="store_true", help="land minute batches without aggregating through Flume")
    parser.add_argument("--interval-seconds", type=float, default=60,
                        help="wall-clock seconds between batches for minute-only demonstrations")
    parser.add_argument("--warmup", type=int, default=0, help="backfill this many minutes before live emission")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if (args.start.tzinfo or args.start.minute % 15 or args.start.second or args.start.microsecond
            or args.start.year != 2025 or args.minutes <= 0 or args.sensors <= 0
            or not 0 <= args.warmup < args.minutes):
        parser.error("use a synthetic 2025 quarter-hour start, positive sensor and minute counts, and warmup < minutes")
    if not args.minute_only and args.minutes % 15:
        parser.error("aggregation through Flume requires complete 15-minute intervals; use --minute-only for shorter tests")
    if not isfinite(args.interval_seconds) or args.interval_seconds <= 0:
        parser.error("--interval-seconds must be finite and positive")
    if args.interval_seconds != 60 and not args.minute_only:
        parser.error("--interval-seconds requires --minute-only")
    run(args.start, args.minutes, args.warmup, args.output, args.sensors, args.minute_only, args.interval_seconds)
