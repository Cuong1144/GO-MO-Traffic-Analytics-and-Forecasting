"""Read completed GO-MO minute and forecast publications."""

import csv
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from io import StringIO
import json
import re
import subprocess
from zoneinfo import ZoneInfo

from M03.sensor_metadata import dfs


MINUTE_MARKER = re.compile(
    r"/(?P<stream>[A-Za-z0-9][A-Za-z0-9_-]{0,95})/minute-ready/(?P<minute>\d{8}T\d{4})(?P<offset>[+-]\d{4})?\.json$"
)
FORECAST_MARKER = re.compile(r"/forecast_id=(?P<ident>[0-9a-f]{64})/_FORECAST_READY$")
MAX_SENSOR_ID = 2_147_483_647
FLOW, OCCUPANCY, SPEED = range(3)


def madrid_minute(value):
    sample = datetime.fromisoformat(value.replace("Z", "+00:00"))
    madrid = ZoneInfo("Europe/Madrid")
    if sample.tzinfo is None:
        sample = sample.replace(tzinfo=madrid)
        if sample.utcoffset() != sample.replace(fold=1).utcoffset():
            raise ValueError("Ambiguous or nonexistent Madrid minute requires a UTC offset")
    if sample.second or sample.microsecond:
        raise ValueError("Minute publication must be aligned to a minute")
    return sample.astimezone(madrid)


def hdfs_list(pattern):
    result = subprocess.run(
        ["hdfs", "dfs", "-ls", "-C", pattern],
        capture_output=True, text=True, encoding="utf-8", timeout=45,
    )
    if result.returncode:
        if "No such file or directory" in result.stderr:
            return []
        raise subprocess.CalledProcessError(result.returncode, result.args, result.stdout, result.stderr)
    return sorted(path.strip() for path in result.stdout.splitlines() if path.strip())


def measures(row):
    quality, interpolation = row[5:]
    if interpolation == "0":
        interpolation = "000"
    usable = quality == "N" and re.fullmatch(r"[01]{3}", interpolation)
    values = []
    missing = invalid = 0
    for index, text in enumerate(row[2:5]):
        text = text.strip()
        try:
            value = int(text) if text else None
        except ValueError:
            value = -1
        low = 1 if index == SPEED else 0
        high = 100 if index == OCCUPANCY else MAX_SENSOR_ID
        if value is None:
            missing += 1
        elif not low <= value <= high:
            if index == SPEED and value == 0:
                missing += 1
            else:
                invalid += 1
            value = None
        elif not usable or interpolation[index] != "0":
            value = None
        values.append(value)
    return (*values, missing, invalid)


def decode_minute(marker, metadata, payload):
    match = MINUTE_MARKER.search(marker)
    if match is None:
        raise ValueError("Invalid minute marker path")
    manifest = json.loads(metadata)
    event = madrid_minute(manifest["sample_time"])
    received = datetime.fromisoformat(manifest["received_utc"].replace("Z", "+00:00"))
    if (manifest["schema_version"] != 1 or manifest["sha256"] != sha256(payload).hexdigest()
            or event.strftime("%Y%m%dT%H%M") != match["minute"]
            or (match["offset"] and event.strftime("%z") != match["offset"])
            or received.utcoffset() != timedelta(0)):
        raise ValueError("Minute marker, timestamp or CSV checksum mismatch")
    ids = manifest.get("expected_sensor_ids")
    if ids is not None and (not isinstance(ids, list) or not ids
                            or any(type(sid) is not int or not 0 <= sid <= MAX_SENSOR_ID for sid in ids)
                            or len(set(ids)) != len(ids)):
        raise ValueError("Invalid expected sensor catalog")
    expected = set(ids) if ids is not None else None
    grouped = {}
    conflicts = set()
    quality = dict(input_rows=0, malformed_rows=0, unexpected_sensor_rows=0, duplicate_rows=0,
                   missing_measure_cells=0, invalid_measure_cells=0, unqualified_rows=0)
    for row in csv.reader(StringIO(payload.decode("utf-8-sig")), strict=True):
        quality["input_rows"] += 1
        try:
            if (len(row) != 7 or madrid_minute(row[1]).astimezone(timezone.utc)
                    != event.astimezone(timezone.utc)):
                raise ValueError("Invalid observation timestamp or column count")
            sid = int(row[0])
            if not 0 <= sid <= MAX_SENSOR_ID:
                raise ValueError("Invalid sensor ID")
        except ValueError:
            quality["malformed_rows"] += 1
            continue
        if expected is not None and sid not in expected:
            quality["unexpected_sensor_rows"] += 1
            continue
        values = tuple(part.strip() for part in row[2:])
        if sid in grouped:
            quality["duplicate_rows"] += 1
            if values != grouped[sid][1]:
                conflicts.add(sid)
        else:
            grouped[sid] = (row, values)
    if (type(manifest["rows"]) is not int or manifest["rows"] < 0
            or manifest["rows"] != quality["input_rows"]):
        raise ValueError("Minute CSV row count differs from its manifest")

    quality.update(
        expected_sensors=len(expected) if expected is not None else None,
        received_sensors=len(grouped),
        missing_sensors=len(expected - grouped.keys()) if expected is not None else None,
        conflicting_sensors=len(conflicts),
    )
    samples = []
    for sid, (row, _) in grouped.items():
        if sid in conflicts:
            samples.append((sid, None, None, None))
            continue
        flow, occupancy, speed, missing, invalid = measures(row)
        quality["missing_measure_cells"] += missing
        quality["invalid_measure_cells"] += invalid
        quality["unqualified_rows"] += int(flow is None and occupancy is None and speed is None)
        samples.append((sid, flow, occupancy, speed))
    return {
        "stream": match["stream"], "event": event.astimezone(timezone.utc).isoformat(),
        "time_madrid": event.isoformat(), "day_madrid": event.date().isoformat(),
        "received_utc": received.isoformat(), "checksum": manifest["sha256"], "quality": quality,
        "marker": marker,
    }, samples


def read_minute(marker):
    content = dfs("-cat", marker)
    path = marker.replace("/minute-ready/", "/minute/").removesuffix(".json") + ".csv"
    return decode_minute(marker, content, dfs("-cat", path))


def read_forecast(marker):
    from M10.batch import read_forecast as verify

    manifest, table = verify(marker)
    published_ms = int(dfs("-stat", "%Y", marker))
    ready = datetime.fromtimestamp(published_ms / 1000, timezone.utc).isoformat()
    return manifest, table, ready

