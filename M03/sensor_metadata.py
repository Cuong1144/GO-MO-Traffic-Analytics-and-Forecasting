"""Publish immutable capability and operating metadata for an imported snapshot."""
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess
from uuid import uuid4


ROOT = "/gomo/raw/sensor_metadata"
VERSION = re.compile(r"[0-9a-f]{64}")
TIMESTAMP = re.compile(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,6})?(?:Z|[+-]\d\d:\d\d)")
SLOT_BOUNDARY = re.compile(r"(?:[01]\d|2[0-3]):(?:00|15|30|45)|24:00")


def json_bytes(value):
    return (json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")


def sensor_rows_digest(rows):
    return sha256(json_bytes(rows)).hexdigest()


def dfs(*args, data=None):
    return subprocess.run(["hdfs", "dfs", *map(str, args)], input=data, stdout=subprocess.PIPE, check=True).stdout


def exists(path):
    return subprocess.run(["hdfs", "dfs", "-test", "-e", path]).returncode == 0


def verified_local(path, checksum):
    value = path.read_bytes()
    if sha256(value).hexdigest() != checksum:
        raise ValueError(f"M01 content does not match the catalog: {path}")
    return value


def capability_files(path, sensor_sha256, *, explicit=False, capability_source=None):
    if path is None or not path.is_file():
        if explicit or capability_source:
            raise ValueError(f"M01 capability manifest does not exist: {path}")
        return {}
    payload = path.read_bytes()
    manifest = json.loads(payload)
    if manifest["sensors"]["sha256"] != sensor_sha256:
        if explicit or capability_source:
            raise ValueError("M01 capability catalog belongs to a different Sensors CSV")
        return {}
    if (manifest["schema_version"] != 1 or manifest["timezone"] != "Europe/Madrid"
            or manifest["interval_minutes"] != 15 or not manifest["years"]):
        raise ValueError(f"Unexpected M01 capability catalog format: {path}")
    files = {"m01/coverage/manifest.json": payload}
    for entry in manifest["years"]:
        name = entry["file"]
        if not re.fullmatch(r"\d{4}\.csv", name) or f"m01/coverage/{name}" in files:
            raise ValueError(f"Invalid or duplicate catalog filename: {name}")
        files[f"m01/coverage/{name}"] = verified_local(path.parent / name, entry["sha256"])
    files["m01/profile.json"] = verified_local(path.parent.parent / "profile.json", manifest["profile"]["sha256"])
    rules = path.parent.parent / "quality_rules.md"
    if rules.is_file():
        files["m01/quality_rules.md"] = rules.read_bytes()
    source = manifest.get("capability_metadata")
    if source:
        name = source["file"]
        if not re.fullmatch(r"[A-Za-z0-9_.-]+\.csv", name) or f"m01/coverage/{name}" in files:
            raise ValueError(f"Invalid capability declaration filename: {name}")
        files[f"m01/coverage/{name}"] = verified_local(capability_source or path.parent / name, source["sha256"])
    elif capability_source:
        raise ValueError("The M01 manifest does not reference capability declarations")
    return files


def operating_metadata(path, sensor_sha256, ids):
    """Validate optional source-supplied intervals and Madrid weekly schedules."""
    if path is None:
        return {"status": "unknown", "source": None, "records": []}
    document = json.loads(path.read_text(encoding="utf-8-sig"))
    if (document["schema_version"] != 1 or document["sensor_source_sha256"] != sensor_sha256
            or not isinstance(document["source"], str) or not document["source"].strip()
            or not isinstance(document["records"], list)):
        raise ValueError("Invalid operating metadata or Sensors source mismatch")
    records = []
    intervals = {}
    for record in document["records"]:
        sensor = record["sensor_id"]
        start, end, schedule = (record.get(key) for key in ("effective_from", "effective_until", "schedule"))
        if (type(sensor) is not int or str(sensor) not in ids
                or set(record) - {"sensor_id", "effective_from", "effective_until", "schedule"}
                or all(value is None for value in (start, end, schedule))):
            raise ValueError(f"Invalid operating record: {record}")
        for stamp in (start, end):
            if stamp is not None and (not isinstance(stamp, str) or not TIMESTAMP.fullmatch(stamp)):
                raise ValueError(f"Expected an ISO timestamp with UTC offset: {stamp}")
        lower = datetime.fromisoformat(start.replace("Z", "+00:00")) if start else datetime.min.replace(tzinfo=timezone.utc)
        upper = datetime.fromisoformat(end.replace("Z", "+00:00")) if end else datetime.max.replace(tzinfo=timezone.utc)
        if lower >= upper:
            raise ValueError(f"Invalid effective interval for sensor {sensor}")
        intervals.setdefault(sensor, []).append((lower, upper))
        if schedule is not None:
            if (set(schedule) != {"timezone", "windows"} or schedule["timezone"] != "Europe/Madrid"
                    or not isinstance(schedule["windows"], list) or not schedule["windows"]):
                raise ValueError(f"Invalid Madrid weekly schedule for sensor {sensor}")
            for window in schedule["windows"]:
                if (set(window) != {"weekday", "start", "end"} or type(window["weekday"]) is not int
                        or not 1 <= window["weekday"] <= 7
                        or any(not isinstance(window[key], str) or not SLOT_BOUNDARY.fullmatch(window[key])
                               for key in ("start", "end")) or window["start"] >= window["end"]):
                    raise ValueError(f"Invalid schedule window for sensor {sensor}: {window}")
            windows = sorted(schedule["windows"], key=lambda row: (row["weekday"], row["start"], row["end"]))
            if any(a["weekday"] == b["weekday"] and a["end"] > b["start"] for a, b in zip(windows, windows[1:])):
                raise ValueError(f"Overlapping schedule windows for sensor {sensor}")
            schedule = {"timezone": "Europe/Madrid", "windows": windows}
        records.append(dict(sensor_id=sensor, effective_from=start, effective_until=end, schedule=schedule))
    records.sort(key=lambda row: (row["sensor_id"], json_bytes(row)))
    for sensor, periods in intervals.items():
        periods.sort()
        if any(a[1] > b[0] for a, b in zip(periods, periods[1:])):
            raise ValueError(f"Overlapping effective intervals for sensor {sensor}")
    return {"status": "provided" if records else "unknown", "source": document["source"], "records": records}


def read_metadata(snapshot, version=None):
    if not re.fullmatch(r"sqoop_[0-9a-f]{24}", snapshot):
        raise ValueError(f"Invalid Sqoop snapshot: {snapshot}")
    parent = f"{ROOT}/snapshot_id={snapshot}"
    if version is None:
        version = dfs("-cat", f"{parent}/_DEFAULT").decode("ascii").strip()
    if not VERSION.fullmatch(version):
        raise ValueError(f"Invalid sensor metadata version: {version}")
    path = f"{parent}/version={version}/manifest.json"
    data = dfs("-cat", path)
    manifest = json.loads(data)
    if (sha256(data).hexdigest() != version or manifest["snapshot_id"] != snapshot
            or manifest["schema_version"] != 1 or "sqoop_" + manifest["sensor_source_sha256"][:24] != snapshot):
        raise ValueError(f"Sensor metadata does not match the requested snapshot and version: {path}")
    return {"version": version, "path": path}, manifest


def publish(snapshot, sensor_sha256, rows, files, activity):
    checksums = {name: sha256(data).hexdigest() for name, data in files.items()}
    manifest = {"schema_version": 1, "snapshot_id": snapshot, "sensor_source_sha256": sensor_sha256,
                "sensor_rows": len(rows), "sensor_rows_sha256": sensor_rows_digest(rows),
                "capability_profile": "m01/coverage/manifest.json" if files else None,
                "capability_status": "available" if files else "unknown",
                "operating_metadata": activity, "files_sha256": checksums}
    data = json_bytes(manifest)
    version = sha256(data).hexdigest()
    parent = f"{ROOT}/snapshot_id={snapshot}"
    target = f"{parent}/version={version}"
    if not exists(target):
        staging = f"{parent}/.staging-{uuid4().hex}"
        dfs("-mkdir", "-p", staging, *(f"{staging}/{name}" for name in sorted({str(Path(p).parent) for p in files})))
        for name, payload in {**files, "manifest.json": data}.items():
            dfs("-put", "-", f"{staging}/{name}", data=payload)
        dfs("-mv", staging, target)
    reference, _ = read_metadata(snapshot, version)
    for name, checksum in checksums.items():
        if sha256(dfs("-cat", f"{target}/{name}")).hexdigest() != checksum:
            raise RuntimeError(f"Published M01 file differs: {target}/{name}")
    default = f"{parent}/_DEFAULT"
    if not exists(default):
        dfs("-put", "-", default, data=(version + "\n").encode("ascii"))
    return reference
