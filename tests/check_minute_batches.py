"""Check the landed files and send cadence of an M02 minute-only run."""
import argparse
import csv
from datetime import datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path

from M03.sensor_metadata import dfs
from M02.simulate_sensors import FIRST_SENSOR_ID


def verify(start, minutes, sensors, output, log):
    root = f"/gomo/simulation/{output.name}/minute"
    stamps = [start + timedelta(minutes=minute) for minute in range(minutes)]
    paths = [f"{root}/{stamp:%Y%m%dT%H%M}.csv" for stamp in stamps]
    listing = dfs("-ls", "-C", root).decode().splitlines()
    if sorted(listing) != sorted(paths):
        raise ValueError(f"Expected exactly {minutes} completed files under {root}")

    lines = log.read_text(encoding="utf-8").splitlines()
    if not lines or lines[-1] != f"PASS minute landing\t{minutes*sensors} samples\t{minutes} live batches":
        raise ValueError("Missing successful stop after the requested number of live batches")
    events = [line.split("\t") for line in lines if line.startswith("MINUTE\t")]
    if len(events) != minutes:
        raise ValueError(f"Expected {minutes} recorded sends, found {len(events)}")
    with (output / "sensors.csv").open(encoding="utf-8", newline="") as handle:
        catalog = [int(row["id"]) for row in csv.DictReader(handle)]
    expected_ids = set(range(FIRST_SENSOR_ID, FIRST_SENSOR_ID + sensors))
    if len(catalog) != sensors or set(catalog) != expected_ids:
        raise ValueError("The simulated catalog does not match the sensor ID range")

    previous = None
    verified = []
    for index, (event, stamp, path) in enumerate(zip(events, stamps, paths, strict=True), 1):
        _, mode, received, sample, count, location, sent = event
        if (mode, sample, int(count), location) != ("live", stamp.isoformat(), sensors, path):
            raise ValueError(f"Unexpected send record for batch {index}")
        data = dfs("-cat", path)
        sample_ids = set()
        for sid, measured, rate, occupancy, speed, flag, interpolated in csv.reader(data.decode().splitlines()):
            sensor = int(sid)
            if (measured != stamp.isoformat(sep=" ") or sensor in sample_ids
                    or int(rate) < 0 or not 0 <= int(occupancy) <= 100 or int(speed) < 0
                    or (flag, interpolated) != ("N", "0")):
                raise ValueError(f"Invalid or duplicate observation in {path}")
            sample_ids.add(sensor)
        if sample_ids != expected_ids:
            raise ValueError(f"Wrong sensor set in {path}")
        begin = datetime.fromisoformat(sent)
        landed = datetime.fromisoformat(received)
        interval = (begin - previous).total_seconds() if previous is not None else None
        previous = begin
        verified.append(dict(batch=index, sample_time=sample, sent_utc=sent, landed_utc=received,
                             interval_seconds=interval, transfer_seconds=(landed-begin).total_seconds(),
                             rows=len(sample_ids), sha256=sha256(data).hexdigest(), hdfs_file=path))

    with (output / "batches.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=verified[0].keys())
        writer.writeheader()
        writer.writerows(verified)
    intervals = [row["interval_seconds"] for row in verified if row["interval_seconds"] is not None]
    transfers = [row["transfer_seconds"] for row in verified]
    result = dict(hdfs_directory=root, total_batches=minutes, sensors_per_batch=sensors,
                  total_observations=minutes*sensors, first_sensor_id=min(expected_ids),
                  last_sensor_id=max(expected_ids), min_interval_seconds=min(intervals, default=None),
                  max_interval_seconds=max(intervals, default=None), min_transfer_seconds=min(transfers),
                  max_transfer_seconds=max(transfers), first_sent_utc=verified[0]["sent_utc"],
                  last_landed_utc=verified[-1]["landed_utc"], ended_after_batch=minutes)
    (output / "verification.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(f"PASS HDFS {minutes} batches, {sensors} unique sensors per batch, {minutes*sensors} observations",
          flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=datetime.fromisoformat, required=True)
    parser.add_argument("--minutes", type=int, required=True)
    parser.add_argument("--sensors", type=int, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--log", type=Path, required=True)
    args = parser.parse_args()
    verify(args.start, args.minutes, args.sensors, args.output, args.log)
