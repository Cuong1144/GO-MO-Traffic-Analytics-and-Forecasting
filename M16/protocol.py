"""M15/M16 v2 wire format. All digests cover M09.common.encoded bytes."""
from datetime import datetime, timezone
import re

from M09.common import VERSION, SLOT, digest, encoded, irregular, slot

STREAM = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,95}")
STEPS = 12


def validate(identity):
    size = identity["sensors"]
    origin = slot(identity["forecast_origin"])
    if "sensor_metadata_version" in identity and (
            not VERSION.fullmatch(identity["sensor_metadata_version"])
            or identity["history"] != STEPS or identity["possible_sensor_slots"] != STEPS * size
            or identity["coverage"] != identity["observed_sensor_slots"] / (STEPS * size)):
        raise ValueError("Invalid W3 metadata or coverage")
    if (not STREAM.fullmatch(identity["stream_id"]) or not VERSION.fullmatch(identity["window_version"])
            or not VERSION.fullmatch(identity["checkpoint_sha256"]) or identity["timezone"] != "Europe/Madrid"
            or type(size) is not int or not 0 < size <= 100000 or identity["horizon"] != STEPS
            or identity["rows"] != size * STEPS or identity["model"] != "sparsegwn-stid-v1"
            or type(identity["sensors_with_history"]) is not int or type(identity["observed_sensor_slots"]) is not int
            or not 0 <= identity["sensors_with_history"] <= size
            or not 0 <= identity["observed_sensor_slots"] <= size * STEPS
            or datetime.fromisoformat(identity["clean_as_of"]).utcoffset() is None
            or any(irregular(origin + i * SLOT) for i in range(1 - STEPS, STEPS + 1))
            or not isinstance(identity["checksums"], list) or not 1 <= len(identity["checksums"]) <= identity["rows"]
            or not all(VERSION.fullmatch(s) for s in identity["checksums"])):
        raise ValueError("Invalid M15 stream identity, coverage or time grid")


def messages(table, *, stream_id, window_version, checkpoint_sha256, origin, as_of,
             sensors_with_history, observed_sensor_slots, part_size=2000, metadata_version=None):
    """Split an M10 arrow_table into one manifest and zero-based JSON parts."""
    if not 1 <= part_size <= 4000 or as_of.utcoffset() is None:
        raise ValueError("Invalid part size or availability time")
    if (any(t != origin for t in table["forecast_origin"].to_pylist())
            or any(t != origin + SLOT * (h // 15) for t, h in zip(
                table["target_time"].to_pylist(), table["horizon_min"].to_pylist()))):
        raise ValueError("Forecast times differ from origin and horizons")
    columns = [table[name].to_pylist() for name in
               ("sensor_id", "horizon_min", "pred_traffic_intensity", "pred_sensor_occupancy")]
    rows = list(zip(*columns))
    chunks = [rows[i:i+part_size] for i in range(0, len(rows), part_size)]
    identity = dict(stream_id=stream_id, window_version=window_version, checkpoint_sha256=checkpoint_sha256,
                    forecast_origin=origin.isoformat(sep=" "), timezone="Europe/Madrid", horizon=STEPS,
                    sensors=len(rows)//STEPS, rows=len(rows), model="sparsegwn-stid-v1",
                    clean_as_of=as_of.astimezone(timezone.utc).isoformat(), sensors_with_history=sensors_with_history,
                    observed_sensor_slots=observed_sensor_slots, checksums=[digest(encoded(c)) for c in chunks])
    if metadata_version is not None:
        identity.update(sensor_metadata_version=metadata_version, history=STEPS,
                        possible_sensor_slots=len(rows), coverage=observed_sensor_slots / len(rows))
    validate(identity)
    header = dict(schema_version=2, forecast_id=digest(encoded(identity)), part_count=len(chunks))
    yield dict(header, kind="manifest", identity=identity)
    for index, chunk in enumerate(chunks):
        yield dict(header, kind="part", part_index=index, rows=chunk, checksum=identity["checksums"][index])


def inspect(item):
    count = item["part_count"]
    if (item["schema_version"] != 2 or not VERSION.fullmatch(item["forecast_id"])
            or type(count) is not int or not 1 <= count <= 1200000):
        raise ValueError("Invalid forecast envelope")
    if item["kind"] == "manifest":
        identity = item["identity"]
        validate(identity)
        if digest(encoded(identity)) != item["forecast_id"] or len(identity["checksums"]) != count:
            raise ValueError("Invalid manifest digest or part count")
        return -1
    index = item["part_index"]
    if (item["kind"] != "part" or type(index) is not int or not 0 <= index < count
            or not isinstance(item["rows"], list) or not 0 < len(item["rows"]) <= 4000
            or digest(encoded(item["rows"])) != item["checksum"]):
        raise ValueError("Invalid part index, rows or checksum")
    return index
