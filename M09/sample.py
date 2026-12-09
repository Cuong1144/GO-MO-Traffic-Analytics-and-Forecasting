"""Extract a reproducible, train-selected cohort from the local GO-MO CSVs."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
import csv
from hashlib import sha256
import json
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[1]
METRICS = ("traffic_intensity", "sensor_occupancy")
RANGES = {
    "train": [("2022-01-01", "2022-01-08"), ("2022-07-01", "2022-07-08"),
              ("2023-01-01", "2023-01-08"), ("2023-07-01", "2023-07-08")],
    "validation": [("2024-01-08", "2024-01-15"), ("2024-04-08", "2024-04-15")],
    "test": [("2024-07-08", "2024-07-15"), ("2024-10-08", "2024-10-15")],
}
HEADER = b"sensor_id,entry_date,traffic_intensity,sensor_occupancy,avg_speed,read_error,is_interpolated"


def date_days(start, end):
    day = date.fromisoformat(start)
    while day < date.fromisoformat(end):
        yield day.isoformat()
        day += timedelta(days=1)


def select_cohort(folder, profile, size):
    months = {start[:7] for start, _ in RANGES["train"]}
    evidence = {}
    for source in profile["years"]:
        filename = source["file"]
        if int(filename[:4]) >= 2024:
            continue
        path = folder / filename
        data = path.read_bytes()
        if sha256(data).hexdigest() != source["sha256"]:
            raise ValueError(f"M01 catalog checksum differs for {path}")
        with path.open(newline="", encoding="utf-8") as stream:
            for row in csv.DictReader(stream):
                if (row["month"] in months and row["metric"] in METRICS and row["split"] == "train"
                        and row["capability"] == "supported" and row["in_sensors"] == "1"
                        and int(row["observed_slots"]) >= 0.8 * int(row["calendar_slots"])):
                    evidence.setdefault(int(row["sensor_id"]), set()).add((row["metric"], row["month"]))
    selected = sorted(key for key, points in evidence.items() if len(points) == len(months) * len(METRICS))
    if not 4 <= size <= len(selected):
        raise ValueError(f"Cohort size {size} is outside the supported range [4, {len(selected)}]")
    return selected[:size]


def extract(source, days, sensors, output):
    with source.open("rb") as stream:
        if stream.readline().strip() != HEADER:
            raise ValueError(f"Unexpected GO-MO header: {source}")
    ids = "|".join(map(str, sensors))
    dates = "|".join(days)
    with output.open("wb") as stream:
        stream.write(HEADER + b"\n")
        stream.flush()
        subprocess.run(["rg", "--no-config", "--no-filename", "--no-line-number", "--color=never",
                        "-e", f"^({ids}),({dates}) ", str(source)], stdout=stream, check=True)
    data = output.read_bytes()
    return dict(file=output.name, sha256=sha256(data).hexdigest(), rows=len(data.splitlines())-1,
                source=source.name, source_bytes=source.stat().st_size)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=ROOT / "data")
    parser.add_argument("--coverage", type=Path, default=ROOT / "M01/coverage")
    parser.add_argument("--sensors", type=int, default=24)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    manifest = (args.coverage / "manifest.json").read_bytes()
    profile = json.loads(manifest)
    sensors = select_cohort(args.coverage, profile, args.sensors)
    print("Selected train-only cohort:", sensors, flush=True)
    output = args.output
    output.mkdir(parents=True, exist_ok=False)
    dates = {}
    for spans in RANGES.values():
        for start, end in spans:
            for day in date_days(start, end):
                dates.setdefault(day[:4], []).append(day)
    with ThreadPoolExecutor(max_workers=3) as pool:
        handles = [pool.submit(extract, args.data / f"traffic_data_{year}.csv", days, sensors,
                               output / f"{year}.csv") for year, days in sorted(dates.items())]
        sources = [handle.result() for handle in handles]
    document = dict(schema_version=1, sensor_ids=sensors, ranges=RANGES, sources=sources,
                    catalog_sha256=sha256(manifest).hexdigest(), sensor_source_sha256=profile["sensors"]["sha256"])
    (output / "dataset.json").write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    print("Extracted", sum(source["rows"] for source in sources), "original CSV rows", flush=True)


if __name__ == "__main__":
    main()
