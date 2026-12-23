"""Raw v1 observations. Times on the wire are UTC, never local wall times."""
from contextlib import nullcontext, closing
import csv
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from hashlib import sha256
import json
from pathlib import Path
import re
import sqlite3
import subprocess
from tempfile import TemporaryDirectory

from M02.simulate_sensors import FIRST_SENSOR_ID, observation
from M11.inputs import MAX_SENSOR_ID, madrid_minute

UTC = timezone.utc
FIELDS = ("traffic_intensity", "sensor_occupancy", "avg_speed")
HEADER = ("sensor_id", "entry_date", *FIELDS, "read_error", "is_interpolated")
UNITS = dict(zip(FIELDS, ("vehicles/hour", "%", "km/h")))
DEFAULT_MODEL = Path(__file__).resolve().parents[1] / "model_du_bao/best_model.pt"


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


@lru_cache(maxsize=8192)
def instant(text):
    if not re.fullmatch(r"\d{4}-\d\d-\d\d[T ]\d\d:\d\d(?::\d\d)?(?:Z|[+-]\d\d:\d\d)?", text):
        raise ValueError(f"Invalid measurement time: {text}")
    return madrid_minute(text).astimezone(UTC)


def integer(value):
    if type(value) is int:
        return value
    if isinstance(value, str) and re.fullmatch(r"-?[0-9]+", value):
        return int(value)
    raise ValueError(f"Expected integer: {value!r}")


def event(source, stream, sensor, at, interval, readings, error, interpolation):
    if source not in ("history", "sim", "sensor") or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,80}", stream):
        raise ValueError("Invalid source or stream")
    sensor = integer(sensor)
    if not 0 <= sensor <= MAX_SENSOR_ID or type(interval) is not int or interval not in (1, 15):
        raise ValueError("Invalid sensor or resolution")
    if at.utcoffset() is None or at.minute % interval or at.second or at.microsecond:
        raise ValueError("Measurement time must be aligned and timezone-aware")
    if len(readings) != 3 or not isinstance(error, (str, type(None))) or not isinstance(interpolation, (str, type(None))):
        raise ValueError("Expected three readings and string quality flags")
    payload = dict(schema_version=1, source=source, stream_id=f"{source}_{stream}", sensor_id=sensor,
                   event_time=at.astimezone(UTC).isoformat(), interval_min=interval,
                   units=UNITS, read_error=error or None, is_interpolated=interpolation or None,
                   w1_eligible=interval == 1, w2_mode="passthrough" if interval == 15 else "aggregate")
    for field, value in zip(FIELDS, readings):
        payload[field] = None if value in ("", None) else integer(value)
    payload["event_id"] = sha256(encode(payload)).hexdigest()
    return payload


def sensor_events(lines, stream):
    for line in lines:
        data = json.loads(line)
        item = event("sensor", stream, data["sensor_id"], instant(data["event_time"]), data["interval_min"],
                     [data[k] for k in FIELDS], data["read_error"], data["is_interpolated"])
        unit = data.get("units", UNITS)
        if unit not in (UNITS, dict(UNITS, traffic_intensity="vehicles")):
            raise ValueError("Unknown sensor units")
        if unit != UNITS:
            seconds = data.get("observation_seconds", item["interval_min"] * 60)
            if type(seconds) is not int or not 1 <= seconds <= item["interval_min"] * 60:
                raise ValueError("Invalid observation duration")
            item.update(units=unit, observation_seconds=seconds)
            del item["event_id"]
            item["event_id"] = sha256(encode(item)).hexdigest()
        yield item


def simulation(ids, start, minutes, stream):
    for minute in range(minutes):
        at = start + timedelta(minutes=minute)
        for index, sensor in enumerate(ids):
            values = observation(FIRST_SENSOR_ID + index, minute)
            yield event("sim", stream, sensor, at, 1, values, "N", "0")


def checkpoint_ids(checkpoint=DEFAULT_MODEL):
    # The Kafka venv stays separate from the PyTorch CPU runtime.
    script = """from M10.inference import Predictor
from pathlib import Path
import json, sys, torch
torch.set_num_threads(1)
print(json.dumps(Predictor.load(Path(sys.argv[1]), 'cpu').sensor_ids.tolist()))"""
    return json.loads(subprocess.check_output(
        ["/opt/gomo/recovery/current/bin/python", "-B", "-c", script, str(checkpoint.resolve())],
        cwd=DEFAULT_MODEL.parents[1]))


def history(path, stream, start=None, end=None, scratch=None, dst_rejects=None):
    """External sort by absolute instant, then sensor. Keep duplicate rows for G02."""
    if start and end and start >= end:
        raise ValueError("Expected start < end")
    with TemporaryDirectory(dir=scratch, prefix="m13-") as directory:
        rejects = dst_rejects.open("x", encoding="utf-8", newline="") if dst_rejects else nullcontext()
        with rejects as log, closing(sqlite3.connect(Path(directory) / "sort.db")) as db:
            if log:
                rejected = csv.writer(log)
                rejected.writerow(HEADER)
            low = local_date(start) if start else None
            high = local_date(end) if end else None
            db.execute("PRAGMA temp_store=FILE")
            db.execute("PRAGMA cache_size=-32768")
            db.execute("CREATE TABLE samples(t INTEGER, sensor INTEGER, flow, occ, speed, error, flags)")
            with path.open(encoding="utf-8-sig", newline="") as fp:
                rows = csv.reader(fp, strict=True)
                if tuple(next(rows, [])) != HEADER:
                    raise ValueError("Expected the GO-MO Traffic header")
                for number, row in enumerate(rows, 2):
                    try:
                        if len(row) != len(HEADER):
                            raise ValueError("Wrong column count")
                        # Exclude unrelated local dates before checking Madrid DST ambiguity.
                        if len(row[1]) == 19 and ((low and row[1][:10] < low) or (high and row[1][:10] > high)):
                            continue
                        try:
                            at = instant(row[1])
                        except ValueError:
                            if not log or not ambiguous_madrid(row[1]):
                                raise
                            rejected.writerow(row)
                            continue
                        if (start and at < start) or (end and at >= end):
                            continue
                        if at.minute % 15:
                            raise ValueError("Historical data must use the 15-minute grid")
                        sensor = integer(row[0])
                        if not 0 <= sensor <= MAX_SENSOR_ID:
                            raise ValueError("Invalid sensor ID")
                        values = [integer(v) if v else None for v in row[2:5]]
                        db.execute("INSERT INTO samples VALUES(?,?,?,?,?,?,?)",
                                   (int(at.timestamp()), sensor, *values, *row[5:]))
                    except ValueError as exc:
                        raise ValueError(f"{path}:{number}: {exc}") from exc
            db.commit()
            for stamp, sensor, flow, occ, speed, error, flags in db.execute(
                    "SELECT * FROM samples ORDER BY t, sensor, rowid"):
                yield event("history", stream, sensor, datetime.fromtimestamp(stamp, UTC), 15,
                            (flow, occ, speed), error, flags)


def local_date(at):
    return madrid_minute(at.isoformat()).date().isoformat()


def ambiguous_madrid(text):
    from zoneinfo import ZoneInfo
    value = datetime.fromisoformat(text)
    if value.tzinfo is not None:
        return False
    local = value.replace(tzinfo=ZoneInfo("Europe/Madrid"))
    return local.utcoffset() != local.replace(fold=1).utcoffset()
