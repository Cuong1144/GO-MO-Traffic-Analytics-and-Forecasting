"""Time, quality and package conventions shared by offline and online M09."""

from datetime import datetime, timedelta
from hashlib import sha256
import json
import re
from zoneinfo import ZoneInfo

METRICS = ("traffic_intensity", "sensor_occupancy")
UPPER = (2147483647, 100)
SLOT = timedelta(minutes=15)
WINDOW = 16
GAPS = (1, 2, 3, 4)
GROUPS = (1, 4)
MADRID = ZoneInfo("Europe/Madrid")
VERSION = re.compile(r"[0-9a-f]{64}")
QUALITY = {"E": "source_low_quality", "S": "source_error", None: "source_quality_unknown"}
FILL_REASONS = frozenset(("absent_row", "missing_value", "source_low_quality", "source_error",
                          "source_quality_unknown", "gomo_interpolated", "out_of_range"))


def encoded(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode()


def digest(value):
    return sha256(value).hexdigest()


def slot(value):
    whole, _, fraction = value.partition(".")
    if fraction and set(fraction) == {"0"}:
        value = whole
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is not None or dt.minute % 15 or dt.second or dt.microsecond:
        raise ValueError(f"Expected a Madrid wall-clock label on the 15-minute grid: {value}")
    return dt


def wall(dt):
    return dt.isoformat(sep=" ", timespec="seconds")


def irregular(dt):
    return dt.replace(tzinfo=MADRID, fold=0).utcoffset() != dt.replace(tzinfo=MADRID, fold=1).utcoffset()


def labels(start, end):
    while start < end:
        yield start
        start += SLOT


def quality(metric, value, read_error, bits):
    if read_error != "N":
        return QUALITY.get(read_error, "invalid_read_error")
    if bits != "0" and (bits is None or not re.fullmatch("[01]{3}", bits)):
        return "invalid_interpolation_flag"
    if bits != "0" and bits[metric] == "1":
        return "gomo_interpolated"
    if value is None or value < 0:
        return "missing_value"
    return "out_of_range" if value > UPPER[metric] else "observed"
