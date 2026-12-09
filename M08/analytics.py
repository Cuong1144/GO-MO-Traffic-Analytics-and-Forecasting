"""Reconcile the shared-input analytics and archive both branches together."""
from collections import defaultdict
from datetime import date
from decimal import Decimal, ROUND_HALF_UP
import fcntl
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from M03.sensor_metadata import dfs, exists
from M06.hive import shared as hive_branch
from M06.pig.analytics import TABLES as PIG_CORE, read_tsv
from M06.shared import read_clean, read_input, recovery_proof
from M08.results import inventory, write_csv, write_json
from M08.shared_checks import observations, read_observations, verify_hive, verify_pig
from M09.common import VERSION, digest, encoded
from M09.release import path

PIG_TABLES = (*PIG_CORE, "hourly_traffic")
METRICS = ("traffic_intensity", "sensor_occupancy", "avg_speed")
COVERAGE_FIELDS = ("manifest_version", "date_madrid", "included_hours", "clock_hour", "metric", "row_keys",
                   "original_slots", "source_interpolated_slots", "model_slots", "missing_slots", "coverage_pct",
                   "rate_sum", "model_rate_sum", "estimated_passages", "model_passages", "model_passage_share_pct")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def amount(text):
    return None if text in ("", "NULL") else Decimal(text)


def reconcile(manifest, version, hive_rows, pig_rows):
    day, hours_csv = manifest["date_madrid"], manifest["included_hours"]
    hours = hours_csv.split(",")
    coverage = defaultdict(dict)
    for checksum, date_madrid, scope, hour, metric, *fields in hive_rows:
        counts = tuple(map(int, fields[:5]))
        require((checksum, date_madrid, scope) == (version, day, hours_csv)
                and metric in METRICS and hour not in coverage[metric] and min(counts) >= 0
                and counts[0] == sum(counts[1:]), f"Invalid Hive coverage: {hour} {metric}")
        expected_rows = sum(manifest["rows_by_hour"].values()) if hour == "DAY" else manifest["rows_by_hour"][hour]
        require(counts[0] == expected_rows, f"Hive coverage row count differs at {hour} {metric}")
        coverage[metric][hour] = (*counts, amount(fields[6]), amount(fields[7]))
        rate, model = coverage[metric][hour][-2:]
        covered_pct = None if not counts[0] else Decimal(100*(counts[0]-counts[-1])) / counts[0]
        require(amount(fields[5]) == (None if covered_pct is None else covered_pct.quantize(Decimal(".0001"), rounding=ROUND_HALF_UP)),
                f"Invalid coverage percentage: {hour} {metric}")
        require((amount(fields[8]), amount(fields[9])) == (None if rate is None else rate / 4, None if model is None else model / 4),
                f"Invalid 15-minute conversion: {hour} {metric}")
        share = None if not rate else (100 * model / rate).quantize(Decimal(".0001"), rounding=ROUND_HALF_UP)
        require(amount(fields[10]) == share, f"Invalid recovered share: {hour} {metric}")
    for metric in METRICS:
        entries = coverage[metric]
        require(set(entries) == {*hours, "DAY"}, f"Missing coverage periods for {metric}")
        for column, expected in enumerate(entries["DAY"]):
            values = [entries[hour][column] for hour in hours if entries[hour][column] is not None]
            require(expected == (sum(values) if values else None), f"Daily coverage does not add up for {metric}")

    pig = {}
    for hour, date_madrid, checksum, *fields in pig_rows:
        require((checksum, date_madrid) == (version, day) and hour not in pig, f"Invalid Pig hourly scope: {hour}")
        pig[hour] = (*map(int, fields[:5]), *map(amount, fields[5:]))
    expected = {hour: coverage["traffic_intensity"][hour] for hour in hours}
    require(pig == expected, f"Hourly Hive and Pig results differ: Hive={expected}, Pig={pig}")
    require(sum(coverage[metric]["DAY"][3] for metric in METRICS) == manifest["model_cells"],
            "Recovered cell count differs from the input manifest")
    return expected


def input_references(manifest):
    request = manifest["request"]
    day = date.fromisoformat(manifest["date_madrid"])
    clean, refs, snapshot, metadata = read_clean(request["clean"], day)
    require(request["run_id"] == manifest["run_id"] and request["date_madrid"] == str(day)
            and refs == manifest["clean"] and snapshot == manifest["sensor_snapshot_id"]
            and metadata == manifest["sensor_metadata"] and sorted(clean) == manifest["included_hours"].split(",")
            and {hour: entry["rows"] for hour, entry in clean.items()} == manifest["clean_rows_by_hour"],
            "Plan Analytics differs from the referenced Clean manifests")
    marker = request["recovered"]
    recovery = proof = None
    if marker:
        recovery, proof, *_ = recovery_proof(marker, day, clean, snapshot, metadata)
        require((recovery["recovery_id"], recovery["model_version"], recovery["rows"])
                == (manifest["recovery_id"], manifest["model_version"], manifest["model_cells"]),
                "Plan Analytics references a different recovery release")
    else:
        require(manifest["recovery_id"] is None and manifest["model_version"] is None and manifest["model_cells"] == 0,
                "Clean-only Plan Analytics has model data")
    bindings = dict(clean=refs, clean_orc_by_hour=clean, recovery_marker=marker, recovery=recovery,
                    shared_orc=dict(location=manifest["orc_location"], files=manifest["files"]))
    return clean, recovery, proof, bindings


def coverage_summary(coverage):
    result = {}
    for (hour, metric), row in coverage.items():
        keys, original, interpolated, modeled, missing = row[:5]
        share = (Decimal(100*modeled)/keys).quantize(Decimal(".0001"), rounding=ROUND_HALF_UP) if keys else None
        result.setdefault(hour, {})[metric] = dict(
            row_keys=keys, original_slots=original, source_interpolated_slots=interpolated,
            model_slots=modeled, missing_slots=missing, model_slot_share_pct=str(share) if share is not None else None,
            model_passage_share_pct=str(row[-1]) if row[-1] is not None else None)
    return result


def snapshot_outputs(paths, pig):
    return inventory([*paths.values(), *(f"{pig}/{name}" for name in PIG_TABLES)])


def checked_outputs(work, manifest, version, clean, recovery, proof, before):
    raw = read_observations(manifest, clean, recovery)
    if recovery and ("prepared_files" in recovery or any(row[5] == "absent_row" for row in raw["recovered"])):
        from M09.common import slot, wall

        for sensor, stamp, metric, _, _, reason, *_ in raw["recovered"]:
            if "prepared_files" in recovery or reason == "absent_row":
                require(proof.get((int(sensor), wall(slot(stamp)), metric)) == reason,
                        f"Unapproved recovered slot: {sensor} {stamp} {metric}")
    data = observations(raw, manifest, clean, recovery)
    del raw
    hive_counts, coverage, expected = verify_hive(data, work, manifest, version, before)
    pig_results = {name: read_tsv(f"{work}/pig/{name}") for name in PIG_TABLES}
    verify_pig(pig_results, data)
    hourly = reconcile(manifest, version, coverage, pig_results["hourly_traffic"])
    print(f"PASS M08 12 outputs against Plan Analytics {version}, hours {','.join(sorted(hourly))}", flush=True)
    return dict(hive_rows=hive_counts, pig_rows={name: len(rows) for name, rows in pig_results.items()},
                coverage=sorted(coverage, key=lambda row: (row[3], row[4])), origin_counts=coverage_summary(expected))


def put_once(destination, data):
    temporary = f"{destination}.{uuid4().hex}.tmp"
    dfs("-put", "-", temporary, data=data)
    dfs("-mv", temporary, destination)


def check_archive(folder, saved, version, expected):
    require(json.loads(dfs("-cat", f"{folder}/manifest.json")) == saved
            and inventory([f"{folder}/hive", f"{folder}/pig"]) ==
            {f"{folder}/{name}": info for name, info in expected.items()}
            and digest(dfs("-cat", f"{folder}/analytics_input.json")) == version,
            "Existing analytics archive differs from the publication checkpoint")
    reports = inventory([f"{folder}/report"])
    require(set(reports) == {f"{folder}/report/{name}" for name in saved["report_sha256"]},
            "Archived report filenames differ from the checkpoint")
    for name, checksum in saved["report_sha256"].items():
        require(digest(dfs("-cat", f"{folder}/report/{name}")) == checksum, f"Archived report checksum differs: {name}")


def archive(work, version, target, *, failure="none"):
    path(work)
    path(target)
    require(VERSION.fullmatch(version), "Expected the Plan Analytics SHA-256")
    lock_path = f"/var/lib/gomo/.m08-shared-{digest(target.encode())}.lock"
    with open(lock_path, "a", encoding="utf-8") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        return complete_archive(work, version, target, failure)


def complete_archive(work, version, target, failure):
    input_root = f"{work}/analytics_input"
    manifest, _ = read_input(input_root, version)
    clean, recovery, proof, bindings = input_references(manifest)
    paths = hive_branch.locations(work, manifest)
    pig = f"{work}/pig"
    copies = {**{location: f"hive/{name}" for name, location in paths.items()}, pig: "pig"}
    before = snapshot_outputs(paths, pig)
    expected = {destination+file.removeprefix(source): info for source, destination in copies.items()
                for file, info in before.items() if file.startswith(source + "/")}
    identity = dict(version=version, target=target, sources=before, inputs=bindings)
    checkpoint = f"{work}/m08_publication.json"
    if exists(checkpoint):
        envelope = json.loads(dfs("-cat", checkpoint))
        saved_checkpoint = envelope["data"]
        require(envelope["sha256"] == digest(encoded(saved_checkpoint)), "M08 publication checkpoint checksum differs")
        require(saved_checkpoint["identity"] == identity, "M08 input reference or branch checksum changed since verification")
        verified = saved_checkpoint["verified"]
        print(f"RECOVER reuse verified branch data {work}", flush=True)
    else:
        require(not exists(target), "Archive already exists without the M08 publication checkpoint")
        verified = checked_outputs(work, manifest, version, clean, recovery, proof, before)
        require(snapshot_outputs(paths, pig) == before, "Branch checksum changed during verification")
        read_input(input_root, version)
        saved_checkpoint = dict(identity=identity, verified=verified)
        put_once(checkpoint, encoded(dict(data=saved_checkpoint, sha256=digest(encoded(saved_checkpoint)))))
    if failure == "after-pig":
        raise RuntimeError("INJECTED after verified branches checkpoint, before archive")

    with TemporaryDirectory(prefix="gomo-m08-report-") as directory:
        report = Path(directory) / "measurement_coverage.csv"
        write_csv(report, COVERAGE_FIELDS, ([None if value == "NULL" else value for value in row]
                                             for row in verified["coverage"]))
        saved = dict(schema_version=3, status="verified", archive_run_id=manifest["run_id"],
                     pig_run_id=manifest["run_id"], date_madrid=manifest["date_madrid"],
                     included_hours=manifest["included_hours"].split(","), analytics_input_version=version,
                     sensor_snapshot_id=manifest["sensor_snapshot_id"], sensor_metadata=manifest["sensor_metadata"],
                     recovery_id=manifest["recovery_id"], model_version=manifest["model_version"],
                     recovery_status="applied" if recovery else "clean_only", model_cells=manifest["model_cells"],
                     input_references=bindings, source_clean_hours=manifest["clean_rows_by_hour"],
                     source_hdfs_files=before, hive_rows=verified["hive_rows"], pig_rows=verified["pig_rows"],
                     origin_counts=verified["origin_counts"], archived_hdfs_files=expected,
                     report_sha256={report.name: digest(report.read_bytes())})
        if exists(target):
            check_archive(target, saved, version, expected)
            print(f"RECOVER reuse verified archive {target}", flush=True)
            return saved
        staging = f"{target}.staging-{uuid4().hex}"
        dfs("-mkdir", "-p", f"{staging}/hive", f"{staging}/report")
        try:
            for source, destination in copies.items():
                dfs("-cp", "-p", source, f"{staging}/{destination}")
            dfs("-cp", f"{input_root}/meta/manifest.json", f"{staging}/analytics_input.json")
            dfs("-put", report, f"{staging}/report/")
            local = Path(directory) / "manifest.json"
            write_json(local, saved)
            dfs("-put", local, f"{staging}/manifest.json")
            check_archive(staging, saved, version, expected)
            require(snapshot_outputs(paths, pig) == before, "Analytics output checksum changed during archival")
            read_input(input_root, version)
            require(input_references(manifest)[3] == bindings, "M08 input references changed during archival")
            dfs("-mv", staging, target)
        finally:
            if exists(staging):
                dfs("-rm", "-r", "-skipTrash", staging)
    if failure == "after-archive":
        raise RuntimeError("INJECTED after archive commit, before receipt")
    print(f"PASS M08 shared input archive {target}", flush=True)
    return saved
