"""Resolve a forecast window from M07's immutable Clean references."""

from dataclasses import dataclass
from datetime import date, datetime, timezone
from getpass import getuser
import json
import os
import re
from urllib.error import HTTPError

import numpy as np
import pyarrow as pa
from pyarrow import orc

from M00.webhdfs import request
from M03.sensor_metadata import dfs, exists
from M09.common import MADRID, METRICS, SLOT, VERSION, digest, encoded, irregular, labels, slot


CATALOG = "/gomo/oozie/m07/clean_catalog"
COLUMNS = ("sensor_id", "entry_date", *METRICS)


@dataclass
class Window:
    origin: datetime
    values: np.ndarray
    sources: list
    snapshot: str
    metadata_version: str
    missing_hours: list
    availability: datetime


def hdfs_path(value):
    if (not re.fullmatch(r"/gomo/(?:[0-9A-Za-z_.=-]+/)*[0-9A-Za-z_.=-]+", value)
            or any(part in (".", "..") for part in value.split("/"))):
        raise ValueError(f"Expected a literal HDFS path under /gomo: {value}")
    return value


class ShellReads:
    def read(self, *paths):
        return dfs("-cat", *paths)

    def modified_ms(self, path):
        return int(dfs("-stat", "%Y", path))

    def list_dir(self, path):
        return dfs("-ls", "-C", path).decode().splitlines() if exists(path) else []

    def exists(self, path):
        return exists(path)


class WebReads:
    def __init__(self, endpoint):
        self.endpoint = endpoint
        self.user = os.environ.get("HADOOP_USER_NAME") or getuser()

    def read(self, *paths):
        return b"".join(request(self.endpoint, path, "OPEN", user=self.user) for path in paths)

    def modified_ms(self, path):
        return self.file_status(path)["modificationTime"]

    def file_status(self, path):
        return request(self.endpoint, path, "GETFILESTATUS", user=self.user)["FileStatus"]

    def list_dir(self, path):
        try:
            statuses = request(self.endpoint, path, "LISTSTATUS", user=self.user)
        except HTTPError as exc:
            if exc.code == 404:
                return []
            raise
        return [f"{path}/{entry['pathSuffix']}" for entry in statuses["FileStatuses"]["FileStatus"]]

    def exists(self, path):
        try:
            self.file_status(path)
        except HTTPError as exc:
            if exc.code == 404:
                return False
            raise
        return True


SHELL_READS = ShellReads()


def hour_partition(hour):
    return hour.strftime("year=%Y/month=%m/day=%d/hour=%H")


def read_ready(marker, reader=SHELL_READS):
    if not hdfs_path(marker).endswith("/_CLEAN_READY"):
        raise ValueError("Expected an M07 _CLEAN_READY marker")
    manifest = json.loads(reader.read(marker))
    payload = {key: value for key, value in manifest.items() if key != "clean_version"}
    if (manifest["schema_version"] != 1 or not manifest["partitions"]
            or digest(encoded(payload).removesuffix(b"\n")) != manifest["clean_version"]):
        raise ValueError(f"Invalid Clean manifest: {marker}")
    return manifest


def publication_time(marker, reader=SHELL_READS):
    return datetime.fromtimestamp(reader.modified_ms(hdfs_path(marker)) / 1000, timezone.utc)


def selected_history(root, snapshot, version, hours, as_of, reader):
    """Choose only catalog versions already available when the anchor was verified."""
    if not VERSION.fullmatch(version):
        raise ValueError("Clean has no valid Sensors metadata version")
    selected = {}
    for day in sorted({hour.date() for hour in hours}):
        directory = hdfs_path(f"{root}/{snapshot}/{version}/{day:year=%Y/month=%m/day=%d}")
        wanted = {hour.strftime("%H"): hour for hour in hours if hour.date() == day}
        entries = []
        for filename in reader.list_dir(directory):
            name = filename.rsplit("/", 1)[-1]
            match = re.fullmatch(r"(\d\d)-([0-9a-f]{64})\.json", name)
            if match and match[1] in wanted:
                if hdfs_path(filename) != f"{directory}/{name}":
                    raise ValueError(f"Unexpected Clean catalog path: {filename}")
                entries.append(filename)
        if not entries:
            continue
        for line in reader.read(*sorted(entries)).splitlines():
            ref = json.loads(line)
            hour = wanted[ref["hour"]]
            published = datetime.fromisoformat(ref["published_at"])
            if published.tzinfo is None:
                raise ValueError("Clean catalog publication time has no UTC offset")
            key = (published, ref["marker"], ref["clean_version"])
            if published <= as_of and (hour not in selected or key > selected[hour]):
                selected[hour] = key
    return selected


def read_hour(manifest, marker, hour, indices, reader):
    entry = manifest["partitions"][hour.strftime("%H")]
    table = entry["tables"]["traffic_enriched"]
    location = hdfs_path(table["location"])
    spec = hour_partition(hour)
    if (date.fromisoformat(manifest["date_madrid"]) != hour.date() or entry["partition"] != spec
            or not location.endswith(f"/traffic_enriched/{spec}")
            or table["rows"] != entry["quality_counts"]["clean_rows"]):
        raise ValueError(f"Invalid Clean partition in {marker}: {spec}")

    observations = {}
    row_count = 0
    for filename, expected in sorted(table["files"].items()):
        if hdfs_path(filename).rsplit("/", 1)[0] != location:
            raise ValueError(f"Clean file lies outside the pinned partition: {filename}")
        content = reader.read(filename)
        if expected != {"bytes": len(content), "sha256": digest(content)}:
            raise ValueError(f"Clean ORC bytes differ from _CLEAN_READY: {filename}")
        source = orc.ORCFile(pa.BufferReader(content))
        row_count += source.nrows
        for row in source.read(columns=list(COLUMNS)).to_pylist():
            stamp = slot(row["entry_date"].isoformat())
            if stamp.replace(minute=0) != hour:
                raise ValueError(f"Clean row timestamp is outside {spec}: {stamp}")
            index = indices.get(row["sensor_id"])
            if index is None:
                continue
            key = (stamp, index)
            if key in observations:
                raise ValueError(f"Duplicate Clean observation for {row['sensor_id']} at {stamp}")
            observations[key] = (row["traffic_intensity"], row["sensor_occupancy"])
    if row_count != table["rows"]:
        raise ValueError(f"Clean ORC row count differs from _CLEAN_READY: {spec}")
    return observations


def observed(pair):
    rate, occupancy = pair
    return rate is not None and 0 <= rate and occupancy is not None and 0 <= occupancy <= 100


def prepare(marker, catalog, sensor_ids, history, horizon, reader=SHELL_READS):
    ready = read_ready(marker, reader)
    as_of = publication_time(marker, reader)
    snapshot = ready["sensor_snapshot_id"]
    metadata = ready["sensor_metadata"]
    anchor_hour = max(slot(f"{ready['date_madrid']} {hour}:00:00") for hour in ready["partitions"])
    indices = {int(sensor): index for index, sensor in enumerate(sensor_ids)}
    anchor_rows = read_hour(ready, marker, anchor_hour, indices, reader)
    origin = max((at for (at, _), pair in anchor_rows.items() if observed(pair)), default=None)
    if origin is None:
        raise ValueError("The latest Clean hour has no complete observation for a checkpoint sensor")

    start = origin - (history - 1) * SLOT
    if any(irregular(at) for at in labels(start, origin + (horizon + 1) * SLOT)):
        raise ValueError("This window contains ambiguous or nonexistent Madrid clock labels")
    if origin.replace(tzinfo=MADRID).astimezone(timezone.utc) > as_of:
        raise ValueError("The forecast origin is later than publication of its Clean marker")

    times = {at: index for index, at in enumerate(labels(start, origin + SLOT))}
    hours = sorted({at.replace(minute=0) for at in times})
    recent = selected_history(hdfs_path(catalog), snapshot, metadata["version"],
                              [hour for hour in hours if hour != anchor_hour], as_of, reader)
    values = np.full((history, len(sensor_ids), len(METRICS)), np.nan, dtype=np.float32)
    sources, missing = [], []
    for hour in hours:
        if hour == anchor_hour:
            source, source_marker, rows = ready, marker, anchor_rows
        elif hour in recent:
            published, source_marker, version = recent[hour]
            source = read_ready(source_marker, reader)
            if (source["clean_version"] != version or publication_time(source_marker, reader) != published
                    or source["sensor_snapshot_id"] != snapshot or source["sensor_metadata"] != metadata):
                raise ValueError(f"Clean catalog reference differs from the pinned source: {source_marker}")
            rows = read_hour(source, source_marker, hour, indices, reader)
        else:
            missing.append(hour_partition(hour))
            continue
        sources.append({"marker": source_marker, "clean_version": source["clean_version"],
                        "partition": hour_partition(hour)})
        for (at, index), pair in rows.items():
            if at in times and observed(pair):
                values[times[at], index] = pair
    return Window(origin, values, sources, snapshot, metadata["version"], missing, as_of)
