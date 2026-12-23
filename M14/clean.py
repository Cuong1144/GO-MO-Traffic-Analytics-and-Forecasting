"""G02 validates the M13 envelope and separates measurement quality from transport errors."""
from datetime import datetime
import re

from M09.common import digest
from M11.inputs import MAX_SENSOR_ID
from M13.events import FIELDS, UNITS, encode, instant


def clean(raw, key, catalog=None):
    if type(raw["schema_version"]) is not int or raw["schema_version"] != 1:
        raise ValueError("schema_version")
    sid, interval = raw["sensor_id"], raw["interval_min"]
    if (type(sid) is not int or not 0 <= sid <= MAX_SENSOR_ID or key != str(sid).encode()
            or (catalog is not None and sid not in catalog)):
        raise ValueError("sensor_id")
    source = raw["source"]
    if source not in ("sensor", "history", "sim") or not re.fullmatch(source + r"_[A-Za-z0-9][A-Za-z0-9_-]{0,80}", raw["stream_id"]):
        raise ValueError("stream_id")
    if (type(interval) is not int or interval not in (1, 15)
            or (source == "history" and interval != 15) or (source == "sim" and interval != 1)
            or raw["w1_eligible"] is not (interval == 1)
            or raw["w2_mode"] != ("aggregate" if interval == 1 else "passthrough")):
        raise ValueError("interval_min")
    at = instant(raw["event_time"])
    if (at.minute % interval or datetime.fromisoformat(raw["event_time"].replace("Z", "+00:00")).tzinfo is None
            or datetime.fromisoformat(raw["ingested_at"].replace("Z", "+00:00")).tzinfo is None):
        raise ValueError("timestamp")
    body = {k: v for k, v in raw.items() if k not in ("event_id", "ingested_at")}
    if digest(encode(body)) != raw["event_id"]:
        raise ValueError("event_id")
    units = raw["units"]
    if units not in (UNITS, dict(UNITS, traffic_intensity="vehicles")):
        raise ValueError("units")
    duration = raw.get("observation_seconds", interval * 60)
    if type(duration) is not int or not 1 <= duration <= interval * 60:
        raise ValueError("observation_seconds")
    error, bits = raw["read_error"], raw["is_interpolated"]
    if error not in ("N", "S", "E", None) or not (bits is None or isinstance(bits, str) and re.fullmatch("0|[01]{3}", bits)):
        raise ValueError("quality_flags")
    result = dict(raw, event_time=at.isoformat(), units=UNITS, input_units=units, quality={}, clean_version=1)
    for index, name in enumerate(FIELDS):
        value = raw[name]
        reasons = []
        if value is None:
            reasons.append("missing")
        elif type(value) is not int or not 0 <= value <= (100 if index == 1 else MAX_SENSOR_ID):
            reasons.append("out_of_range")
        elif index == 0 and units[name] == "vehicles":
            value = value * 3600 / duration
            if value > MAX_SENSOR_ID:
                reasons.append("out_of_range")
        elif index == 2 and value == 0:
            reasons.append("speed_unknown")
        if error != "N":
            reasons.append({None: "quality_unknown", "S": "read_error", "E": "low_quality"}[error])
        if bits is None:
            reasons.append("interpolation_unknown")
        elif bits != "0" and bits[index] == "1":
            reasons.append("interpolated")
        result[name] = None if reasons else value
        result["quality"][name] = {"missing": bool(reasons), "reasons": reasons}
    return result
