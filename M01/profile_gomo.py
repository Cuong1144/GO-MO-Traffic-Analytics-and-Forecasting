"""Run from any directory with Python 3.10+ and g++ supporting C++20."""
import argparse
import csv
import json
import math
import subprocess
import tempfile
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from coverage_gomo import YEARS, load_capabilities, write_coverage

HERE = Path(__file__).resolve().parent
DATA = HERE.parent / "data"
TRAFFIC = "sensor_id entry_date traffic_intensity sensor_occupancy avg_speed read_error is_interpolated".split()
SENSORS = "id element_type district internal_code name utm_x utm_y longitude latitude lanes max_speed osm_name".split()


def metadata(path):
    return dict(file=path.name, bytes=path.stat().st_size)


def sensors(path):
    with path.open(encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f, strict=True)
        if next(reader) != SENSORS:
            raise ValueError("Unexpected Sensors header")
        rows = [tuple(r) for r in reader]
    if not rows or any(len(r) != len(SENSORS) for r in rows):
        raise ValueError("Empty Sensors or wrong field count")
    cols = dict(zip(SENSORS, zip(*rows)))
    if any(not k.isascii() or not k.isdecimal() or str(int(k)) != k for k in cols["id"]):
        raise ValueError("Expected canonical decimal sensor IDs")
    ranges = {}
    for k in ("district", "utm_x", "utm_y", "longitude", "latitude", "lanes", "max_speed"):
        v = [float(x) for x in cols[k] if x]
        if any(not math.isfinite(x) or (k in ("district", "lanes", "max_speed")
                                      and not x.is_integer()) for x in v):
            raise ValueError(k)
        ranges[k] = [min(v), max(v)] if v else None
    ids = set(map(int, cols["id"]))
    return dict(**metadata(path), rows=len(rows), incomplete=sum("" in r for r in rows),
                missing={k: v.count("") for k, v in cols.items()},
                distinct_nonempty={k: len(set(v)-{""}) for k, v in cols.items()},
                max_chars={k: max(map(len, v)) for k, v in cols.items()},
                ranges=ranges, element_type=Counter(cols["element_type"]),
                names_with_comma=sum("," in s for s in cols["name"]),
                key_duplicates=len(rows)-len(ids), exact_duplicates=len(rows)-len(set(rows))), ids


def traffic(path, exe, ids, coverage=None):
    year = path.stem[-4:]
    command = [exe, path, year]
    if coverage is not None:
        command.append(coverage)
    result = subprocess.check_output(command, encoding="ascii")
    p = dict(**metadata(path), missing={}, read_error={}, is_interpolated={})
    counts = {}
    values = {k: {} for k in TRAFFIC[2:5]}
    for line in result.splitlines():
        k, *args = line.split("\t")
        if k == "sensor":
            counts[int(args[0])] = int(args[1])
        elif k == "missing":
            p[k][TRAFFIC[int(args[0])]] = int(args[1])
        elif k == "value":
            values[TRAFFIC[2+int(args[0])]][int(args[1])] = int(args[2])
        elif k == "flag":
            p[TRAFFIC[5+int(args[0])]][args[1]] = int(args[2])
        elif k == "clock":
            reason, start, rows = args
            p.setdefault("excluded_clock", {})[reason] = dict(start=start, source_rows=int(rows))
        else:
            p[k] = args[0] if k in ("first", "last") else int(args[0])
    p["measures"] = {}
    for k, v in values.items():
        if sum(v.values()) + p["missing"][k] != p["rows"]:
            raise ValueError(k)
        p["measures"][k] = dict(min=min(v, default=None), max=max(v, default=None), zeros=v.get(0, 0))
    for counts_by_value in (counts, p["read_error"], p["is_interpolated"]):
        if sum(counts_by_value.values()) != p["rows"]:
            raise ValueError("Counts do not reconcile")
    unmatched = sorted(counts.keys()-ids)
    p.update(distinct_ids=len(counts), unmatched_ids=unmatched,
             matched_rows=p["rows"]-sum(counts[k] for k in unmatched))
    return p, set(counts)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=DATA)
    parser.add_argument("--output-dir", type=Path, default=HERE)
    parser.add_argument("--capabilities", type=Path, help="Optional effective capability CSV")
    args = parser.parse_args()
    source = args.data_dir / "traffic_sensors.csv"
    s, ids = sensors(source)
    if s["key_duplicates"]:
        raise ValueError("Sensors.id must be unique for the capability catalog")
    capabilities = load_capabilities(args.capabilities, ids)
    files = [args.data_dir / f"traffic_data_{year}.csv" for year in YEARS]
    args.output_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=args.output_dir) as temporary, ThreadPoolExecutor(3) as pool:
        stage = Path(temporary)
        exe = stage / "scan.exe"
        subprocess.run(["g++", "-std=c++20", "-O3", HERE / "scan.cpp", "-o", exe], check=True)
        coverage = {f: stage / f"{f.stem}.tsv" for f in files}
        results = list(pool.map(lambda f: traffic(f, exe, ids, coverage[f]), files))
        years = [p for p, _ in results]
        used = set.union(*(keys for _, keys in results))
        totals = {k: sum(p[k] for p in years) for k in
                  ("bytes", "rows", "incomplete", "key_duplicates", "exact_duplicates", "matched_rows")}
        totals.update(distinct_ids=len(used), missing={k: sum(p["missing"][k] for p in years)
                                                      for k in TRAFFIC})
        report = dict(sensors=s, traffic=years, traffic_total=totals,
                      match_percent=100*totals["matched_rows"]/totals["rows"],
                      unused_sensor_ids=sorted(ids-used), unmatched_ids=sorted(used-ids))
        profile_path = stage / "profile.json"
        profile_path.write_text(json.dumps(report, indent=2)+"\n", encoding="utf8")
        catalog = stage / "coverage"
        write_coverage(dict(zip(YEARS, coverage.values())), years, ids, capabilities,
                       args.capabilities, source, catalog, profile_path)
        published = args.output_dir / "coverage"
        published.mkdir(exist_ok=True)
        for year in YEARS:
            (catalog / f"{year}.csv").replace(published / f"{year}.csv")
        profile_path.replace(args.output_dir / "profile.json")
        (catalog / "manifest.json").replace(published / "manifest.json")
    print(totals)


if __name__ == "__main__":
    main()
