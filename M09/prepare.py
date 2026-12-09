"""Pin verified Clean files and prepare the recovery grid through Hive on Tez."""

from collections import Counter
import csv
from datetime import datetime, timezone
import io
import json
import re

import numpy as np

from M03.sensor_metadata import dfs, read_metadata
from M05.clean import TEZ, clean_files, clean_version, hive as run_hive, partition
from M09.common import MADRID, METRICS, SLOT, VERSION, WINDOW, digest, irregular, labels, slot, wall

SAFE_PATH = re.compile(r"/gomo/(?:[0-9A-Za-z_.=-]+/)*[0-9A-Za-z_.=-]+")
SQL_NAME = re.compile(r"[a-z][a-z0-9_]{0,63}")
MAX_TARGET_SLOTS = 96
TEZ_SMALL_BATCH = """SET tez.am.resource.memory.mb=512;
SET tez.am.launch.cmd-opts=-Xmx320m;
SET hive.tez.container.size=512;
SET hive.tez.java.opts=-Xmx320m;
"""


def hive(query):
    return run_hive(TEZ_SMALL_BATCH + query)


def path(value):
    if not SAFE_PATH.fullmatch(value) or any(part in (".", "..") for part in value.split("/")):
        raise ValueError(f"Expected a literal HDFS path under /gomo: {value}")
    return value


def utc(value):
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError(f"Expected a time with explicit UTC offset: {value}")
    return dt.astimezone(timezone.utc)


def stat_time(marker):
    millis = int(dfs("-stat", "%Y", path(marker)).strip())
    return datetime.fromtimestamp(millis / 1000, timezone.utc)


def load_request(document):
    if set(document) != {"target_start", "target_end", "cutoff", "as_of", "sources", "model_version"}:
        raise ValueError("Unexpected recovery request fields")
    start, end, cutoff = (slot(document[key]) for key in ("target_start", "target_end", "cutoff"))
    as_of = utc(document["as_of"])
    if not start < end <= cutoff or end-start > SLOT * MAX_TARGET_SLOTS:
        raise ValueError("Target must be a nonempty range of at most 96 slots ending by cutoff")
    if irregular(cutoff) or cutoff.replace(tzinfo=MADRID).astimezone(timezone.utc) > as_of:
        raise ValueError("Cutoff must have a unique Madrid offset and be no later than as_of")
    if as_of > datetime.now(timezone.utc):
        raise ValueError("The availability cutoff cannot be in the future")
    if (not isinstance(document["sources"], list) or not document["sources"]
            or not VERSION.fullmatch(document["model_version"])):
        raise ValueError("Recovery requires verified Clean references and a model version")
    return start, end, cutoff, as_of


def read_sources(sources, start, end, cutoff, as_of):
    hours = {}
    files = {}
    refs = []
    snapshot = metadata = None
    lower = (start-(WINDOW-1)*SLOT).replace(minute=0)
    for item in sorted(sources, key=lambda row: row["marker"]):
        if (set(item) not in ({"marker", "clean_version"}, {"marker", "clean_version", "partitions"})
                or not item["marker"].endswith("/_CLEAN_READY")):
            raise ValueError("Expected a pinned _CLEAN_READY reference")
        marker = path(item["marker"])
        published = stat_time(marker)
        if published > as_of:
            raise ValueError(f"Clean was published after as_of: {marker}")
        source = json.loads(dfs("-cat", marker))
        version = item["clean_version"]
        if (source["schema_version"] != 1 or source["clean_version"] != version
                or clean_version(source) != version or stat_time(marker) != published):
            raise ValueError(f"Invalid or changed Clean manifest {marker}")
        if snapshot is None:
            snapshot, metadata = source["sensor_snapshot_id"], source["sensor_metadata"]
        if source["sensor_snapshot_id"] != snapshot or source["sensor_metadata"] != metadata:
            raise ValueError("Target and context must use the same Sensors snapshot and metadata")
        day = datetime.fromisoformat(source["date_madrid"]).date()
        selected = item.get("partitions")
        if selected is not None:
            actual = {entry["partition"] for entry in source["partitions"].values()}
            if not isinstance(selected, list) or not selected or len(set(selected)) != len(selected) or not set(selected) <= actual:
                raise ValueError(f"Unknown or duplicate selected partitions: {marker}")
        used = []
        for hour, entry in source["partitions"].items():
            hour_start = slot(f"{day} {hour}:00:00")
            if not lower <= hour_start < min(cutoff, end+(WINDOW-1)*SLOT):
                continue
            spec = partition(day, hour, "/")
            if selected is not None and spec not in selected:
                continue
            table = entry["tables"]["traffic_enriched"]
            location = path(table["location"])
            if (hour_start in hours or entry["partition"] != spec
                    or not location.endswith(f"/traffic_enriched/{spec}")
                    or table["rows"] != entry["quality_counts"]["clean_rows"]):
                raise ValueError(f"Duplicate or invalid Clean partition: {spec}")
            for filename, file_info in table["files"].items():
                if path(filename).rsplit("/", 1)[0] != location or filename in files:
                    raise ValueError(f"Clean manifest file lies outside its input partition: {filename}")
                files[filename] = file_info
            hours[hour_start] = version
            used.append(spec)
        if used:
            refs.append(dict(marker=marker, clean_version=version, published_at=published.isoformat(),
                             partitions=sorted(used)))
    if not refs or not isinstance(metadata, dict):
        raise ValueError("No context with a pinned Sensors metadata version")
    reference, sensor_manifest = read_metadata(snapshot, metadata["version"])
    if reference != metadata or stat_time(reference["path"]) > as_of:
        raise ValueError("Pinned Sensors metadata is invalid or was published after as_of")
    return hours, files, refs, snapshot, reference, sensor_manifest


def capabilities(reference, sensor_manifest, dates, sensors):
    result = {}
    years = {dt.year for dt in dates}
    months = {dt.strftime("%Y-%m") for dt in dates}
    parent = reference["path"].rsplit("/", 1)[0]
    for year in sorted(years):
        filename = f"m01/coverage/{year}.csv"
        expected = sensor_manifest["files_sha256"].get(filename)
        if expected is None:
            continue
        data = dfs("-cat", path(f"{parent}/{filename}"))
        if digest(data) != expected:
            raise ValueError(f"Capability catalog checksum differs: {filename}")
        for row in csv.DictReader(io.StringIO(data.decode())):
            sensor = int(row["sensor_id"])
            if sensor not in sensors or row["month"] not in months or row["metric"] not in METRICS:
                continue
            key = (sensor, row["metric"], row["month"])
            if key in result:
                raise ValueError(f"Duplicate capability key {key}")
            result[key] = (row["capability"], row["evidence"], row["first_observed"])
    return result


def activity(sensor_manifest, sensors):
    result = {sensor: [] for sensor in sensors}
    for row in sensor_manifest["operating_metadata"]["records"]:
        sensor = row["sensor_id"]
        if sensor in result:
            result[sensor].append((utc(row["effective_from"]) if row["effective_from"] else None,
                                   utc(row["effective_until"]) if row["effective_until"] else None,
                                   row["schedule"]))
    return result


def eligibility(dt, capability, schedules):
    if irregular(dt):
        return "madrid_clock_transition"
    status, evidence, first = capability
    if status != "supported":
        return "unsupported" if status == "unsupported" else "unknown_capability"
    if evidence != "effective_metadata" and (not first or dt < slot(first)):
        return "before_capability_evidence"
    moment = dt.replace(tzinfo=MADRID).astimezone(timezone.utc)
    for begin, end, schedule in schedules:
        if (begin is None or begin <= moment) and (end is None or moment < end):
            hm = dt.strftime("%H:%M")
            if schedule is None or any(row["weekday"] == dt.isoweekday() and row["start"] <= hm < row["end"]
                                       for row in schedule["windows"]):
                return "expected"
    return "outside_operating_schedule" if schedules else "expected"


def copy_clean(files, location):
    if not files:
        return
    expected = {}
    parents = sorted({name.rsplit("/", 1)[0] for name in files})
    before = clean_files(parents)
    if {name: info for group in before.values() for name, info in group.items()} != files:
        raise ValueError("Clean files differ from the verified manifest")
    for index, (source, info) in enumerate(sorted(files.items())):
        destination = f"{location}/clean_{index:05d}.orc"
        dfs("-cp", source, destination)
        expected[destination] = info
    if clean_files([location])[location] != expected:
        raise ValueError("Pinned ORC copies do not match verified Clean bytes")


def write_grid(work, dates, sensors, hours, capabilities, schedules):
    grid_rows = []
    for t, stamp in enumerate(dates):
        month = stamp.strftime("%Y-%m")
        for sensor in sensors:
            for i, metric in enumerate(METRICS):
                state = eligibility(stamp, capabilities.get((sensor, metric, month), ("unknown", "", "")), schedules[sensor])
                if state == "expected" and stamp.replace(minute=0) not in hours:
                    state = "unavailable_partition"
                grid_rows.append(f"{t}\t{sensor}\t{i}\t{wall(stamp)}\t{state}\n")
    dfs("-put", "-", f"{work}/grid/grid.tsv", data="".join(grid_rows).encode())


def grid_sql(work, table_prefix, snapshot):
    prefix = table_prefix
    return TEZ + f"""
CREATE EXTERNAL TABLE {prefix}_grid (
  t INT, sensor_id INT, metric INT, entry_date TIMESTAMP, eligibility STRING
) ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t' STORED AS TEXTFILE LOCATION '{work}/grid';
CREATE EXTERNAL TABLE {prefix}_clean (
  sensor_id INT, entry_date TIMESTAMP, traffic_intensity INT, sensor_occupancy INT, avg_speed INT,
  read_error STRING, is_interpolated STRING, sensor_matched BOOLEAN, sensor_snapshot_id STRING
) STORED AS ORC LOCATION '{work}/clean';
WITH joined AS (
  SELECT g.t, g.sensor_id, g.metric, g.entry_date, g.eligibility, c.sensor_id AS clean_id,
    c.sensor_matched, c.sensor_snapshot_id, c.read_error, c.is_interpolated,
    CASE WHEN g.metric=0 THEN c.traffic_intensity ELSE c.sensor_occupancy END AS source_value
  FROM {prefix}_grid g LEFT JOIN {prefix}_clean c ON g.sensor_id=c.sensor_id AND g.entry_date=c.entry_date
), classified AS (
  SELECT *, CASE
    WHEN clean_id IS NOT NULL AND (sensor_snapshot_id IS NULL OR sensor_snapshot_id <> '{snapshot}') THEN 'wrong_snapshot'
    WHEN eligibility <> 'expected' THEN eligibility
    WHEN clean_id IS NULL THEN 'absent_row'
    WHEN NOT COALESCE(sensor_matched,false) THEN 'unmatched_sensor'
    WHEN read_error IS NULL THEN 'source_quality_unknown'
    WHEN read_error='E' THEN 'source_low_quality'
    WHEN read_error='S' THEN 'source_error'
    WHEN read_error<>'N' THEN 'invalid_read_error'
    WHEN is_interpolated IS NULL OR NOT (is_interpolated RLIKE '^(0|[01]{{3}})$') THEN 'invalid_interpolation_flag'
    WHEN is_interpolated<>'0' AND SUBSTR(is_interpolated,metric+1,1)='1' THEN 'gomo_interpolated'
    WHEN source_value IS NULL OR source_value<0 THEN 'missing_value'
    WHEN metric=1 AND source_value>100 THEN 'out_of_range'
    ELSE 'observed' END AS reason
  FROM joined
)
INSERT OVERWRITE DIRECTORY '{work}/prepared' ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
SELECT t, sensor_id, metric, entry_date, eligibility, source_value, read_error, is_interpolated,
  IF(reason='observed',1,0), reason FROM classified;
"""


def read_grid(work, dates, sensors):
    content = dfs("-cat", f"{work}/prepared/[0-9]*").decode()
    shape = (len(METRICS), len(sensors), len(dates))
    values = np.full(shape, np.nan)
    reasons = np.full(shape, "", dtype="<U40")
    observed = np.zeros(shape, dtype=bool)
    order = {sensor: i for i, sensor in enumerate(sensors)}
    counts = Counter()
    for row in content.splitlines():
        t, sensor, metric, stamp, state, raw, _, _, mask, reason = row.split("\t")
        t, sensor, metric, mask = int(t), int(sensor), int(metric), int(mask)
        key = (metric, order[sensor], t)
        if (not 0 <= t < len(dates) or not 0 <= metric < len(METRICS) or slot(stamp) != dates[t]
                or reasons[key] or reason == "wrong_snapshot" or mask != int(reason == "observed")
                or (mask and state != "expected")):
            raise ValueError("Prepared grid has a duplicate, invalid or wrong-snapshot row")
        if mask:
            values[key] = int(raw)
            observed[key] = True
        reasons[key] = reason
        counts[reason] += 1
    if sum(counts.values()) != observed.size:
        raise ValueError("Prepared grid is incomplete")
    return values, observed, reasons, dict(counts)


def prepare_grid(work, table_prefix, dates, sensors, hours, snapshot, capabilities, schedules):
    write_grid(work, dates, sensors, hours, capabilities, schedules)
    hive(grid_sql(work, table_prefix, snapshot))
    return read_grid(work, dates, sensors)
