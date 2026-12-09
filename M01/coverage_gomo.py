"""Publish and reconcile the monthly GO-MO capability and coverage catalog."""

import csv
import json
from calendar import monthrange
from collections import Counter
from datetime import date, datetime, timedelta
from hashlib import sha256
from pathlib import Path

YEARS = range(2022, 2025)
METRICS = ("traffic_intensity", "sensor_occupancy", "avg_speed")
METADATA_FIELDS = ("sensor_id", "metric", "valid_from", "valid_until", "capability", "source")
COLUMNS = """
sensor_id metric month split in_sensors capability evidence evidence_source
calendar_slots source_rows source_values raw_zeros raw_zero_ratio
first_observed last_observed expected_slots observed_slots coverage_ratio
valid_zeros valid_zero_ratio unknown_capability_zeros unsupported_zeros
unresolved_speed_zeros other_excluded_zeros absent_row_slots unobserved_present_slots
gap_count longest_gap_slots longest_gap_start
""".split()


def load_capabilities(path, ids):
    """Index metadata only where its effective interval covers the full month."""
    declarations = {}
    if path is None:
        return declarations
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream, strict=True)
        if tuple(reader.fieldnames or ()) != METADATA_FIELDS:
            raise ValueError(f"Invalid capability header in {path}")
        for row in reader:
            if None in row or any(value is None for value in row.values()):
                raise ValueError(f"Wrong field count in {path}:{reader.line_num}")
            sensor_id = int(row["sensor_id"])
            metric, capability, source = (row[key] for key in ("metric", "capability", "source"))
            start, end = (date.fromisoformat(row[key]) for key in ("valid_from", "valid_until"))
            if (sensor_id not in ids or metric not in METRICS
                    or capability not in ("supported", "unsupported") or not source.strip()
                    or start.day != 1 or end.day != 1 or end <= start):
                raise ValueError(f"Invalid capability declaration in {path}:{reader.line_num}")
            for year in YEARS:
                for month in range(1, 13):
                    if start <= date(year, month, 1) < end:
                        key = (sensor_id, metric, year, month)
                        if key in declarations:
                            raise ValueError(f"Overlapping capability declarations for {key}")
                        declarations[key] = (capability, source)
    return declarations


def read_splits():
    path = Path(__file__).with_name("splits.json")
    splits = json.loads(path.read_text(encoding="utf-8"))
    if ([row["split"] for row in splits] != ["train", "validation", "test"]
            or splits[0]["start"] != f"{YEARS.start}-01-01"
            or splits[-1]["end_exclusive"] != f"{YEARS.stop}-01-01"):
        raise ValueError("Splits must cover the survey in chronological order")
    previous = None
    for row in splits:
        start, end = (date.fromisoformat(row[key]) for key in ("start", "end_exclusive"))
        if start.day != 1 or end.day != 1 or end <= start or (previous and start != previous):
            raise ValueError("Split boundaries must be contiguous and month-aligned")
        previous = end
    return splits


def sha256_file(path):
    with path.open("rb") as stream:
        digest = sha256()
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def ratio(numerator, denominator):
    return round(numerator / denominator, 8) if denominator else None


def write_year(scan, profile, year, ids, declarations, splits, output):
    results = {}
    traffic_ids = set()
    with scan.open(encoding="ascii") as stream:
        for line in stream:
            sensor, month, metric, *stats = map(int, line.split("\t"))
            key = (sensor, month, metric)
            if key in results:
                raise ValueError(f"Duplicate coverage key in {year}: {key}")
            results[key] = stats
            traffic_ids.add(sensor)

    calendar = {}
    for month in range(1, 13):
        label = f"{year}-{month:02d}"
        split = next(row["split"] for row in splits if row["start"] <= label + "-01" < row["end_exclusive"])
        slots = monthrange(year, month)[1] * 96
        if any(item["start"].startswith(label) for item in profile["excluded_clock"].values()):
            slots -= 4
        calendar[month] = (label, split, slots)

    start = datetime(year, 1, 1)

    def timestamp(slot):
        return (start + timedelta(minutes=15 * slot)).isoformat(sep=" ") if slot >= 0 else None

    by_metric = {metric: Counter() for metric in METRICS}
    all_ids = ids | traffic_ids
    with output.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(COLUMNS)
        for sensor in sorted(all_ids):
            for month, (label, split, slots) in calendar.items():
                for index, metric in enumerate(METRICS):
                    (rows, values, raw_zeros, observed, valid_zeros, first, last,
                     expected, absent, gaps, longest, longest_start) = results.get(
                        (sensor, month, index), (0, 0, 0, 0, 0, -1, -1, 0, 0, 0, 0, -1))
                    unobserved_present = expected - observed - absent
                    if not (0 <= valid_zeros <= min(raw_zeros, observed) <= values <= rows
                            and 0 <= raw_zeros <= values and 0 <= observed <= min(expected, values)
                            and expected <= slots and 0 <= absent <= expected - observed
                            and 0 <= gaps <= expected - observed and 0 <= longest <= expected - observed):
                        raise ValueError(f"Inconsistent coverage counts: {(sensor, label, metric)}")
                    declaration = declarations.get((sensor, metric, year, month))
                    if declaration:
                        capability, source = declaration
                        evidence = "effective_metadata"
                    elif observed:
                        capability, evidence, source = "supported", "observation", profile["file"]
                    else:
                        capability, evidence, source = "unknown", "none", ""
                    if capability == "unsupported" and observed:
                        raise ValueError(f"Metadata contradicts original observations: {(sensor, label, metric)}")

                    unknown_zeros = raw_zeros if capability == "unknown" else 0
                    unsupported_zeros = raw_zeros if capability == "unsupported" else 0
                    speed_zeros = raw_zeros if metric == "avg_speed" and capability == "supported" else 0
                    other_zeros = raw_zeros - valid_zeros - unknown_zeros - unsupported_zeros - speed_zeros
                    # An evidence window is inferred only from this month's original
                    # observations. Effective capability metadata alone gives no uptime.
                    has_window = expected > 0
                    writer.writerow([
                        sensor, metric, label, split, int(sensor in ids), capability, evidence, source,
                        slots, rows, values, raw_zeros, ratio(raw_zeros, values),
                        timestamp(first), timestamp(last), expected if has_window else
                        (0 if capability == "unsupported" else None), observed, ratio(observed, expected),
                        valid_zeros, ratio(valid_zeros, observed), unknown_zeros, unsupported_zeros,
                        speed_zeros, other_zeros, absent if has_window else None,
                        unobserved_present if has_window else None, gaps if has_window else None,
                        longest if has_window else None, timestamp(longest_start),
                    ])
                    by_metric[metric].update(
                        {capability + "_sensor_months": 1},
                        source_rows=rows, source_values=values, raw_zeros=raw_zeros,
                        expected_slots=expected, observed_slots=observed, valid_zeros=valid_zeros,
                        unknown_capability_zeros=unknown_zeros, unsupported_zeros=unsupported_zeros,
                        unresolved_speed_zeros=speed_zeros, other_excluded_zeros=other_zeros,
                        absent_row_slots=absent, unobserved_present_slots=unobserved_present,
                        gap_count=gaps)

    for metric, counts in by_metric.items():
        if (counts["source_rows"] != profile["rows"]
                or counts["source_values"] + profile["missing"][metric] != profile["rows"]
                or counts["raw_zeros"] != profile["measures"][metric]["zeros"]):
            raise ValueError(f"Coverage does not reconcile to source totals: {year} {metric}")
        if sum(counts[key] for key in ("valid_zeros", "unknown_capability_zeros",
                                      "unsupported_zeros", "unresolved_speed_zeros",
                                      "other_excluded_zeros")) != counts["raw_zeros"]:
            raise ValueError(f"Zero categories do not reconcile: {year} {metric}")
    return dict(file=output.name, sha256=sha256_file(output), rows=len(all_ids)*12*len(METRICS),
                traffic_source={key: profile[key] for key in ("file", "bytes", "rows", "first", "last")},
                excluded_clock=profile["excluded_clock"], metrics=by_metric)


def write_coverage(inputs, profiles, ids, declarations, capability_path, sensor_path, output, profile_path):
    splits = read_splits()
    output.mkdir()
    years = [
        write_year(inputs[year], profile, year, ids, declarations, splits, output / f"{year}.csv")
        for year, profile in zip(YEARS, profiles, strict=True)
    ]
    manifest = dict(schema_version=1, timezone="Europe/Madrid", interval_minutes=15,
                    period="calendar_month", rules="../quality_rules.md", splits=splits,
                    sensors=dict(file=sensor_path.name, bytes=sensor_path.stat().st_size,
                                 sha256=sha256_file(sensor_path)),
                    capability_metadata=(dict(file=capability_path.name, sha256=sha256_file(capability_path))
                                         if capability_path else None),
                    profile=dict(file="../profile.json", sha256=sha256_file(profile_path)),
                    years=years)
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
