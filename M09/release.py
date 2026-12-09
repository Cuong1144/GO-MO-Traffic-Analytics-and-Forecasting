"""Read a verified M09 publication without loading the inference runtime."""
import json
import re

from M03.sensor_metadata import dfs
from M05.clean import clean_files
from M09.common import VERSION, digest

RESULT_COLUMNS = (("sensor_id", "int"), ("entry_date", "timestamp"), ("metric", "string"),
                  ("recovered_value", "decimal(18,6)"), ("status", "string"), ("reason", "string"),
                  ("clean_version", "string"), ("model_version", "string"), ("recovery_id", "string"))


def path(value):
    if (not re.fullmatch(r"/gomo/(?:[0-9A-Za-z_.=-]+/)*[0-9A-Za-z_.=-]+", value)
            or any(part in (".", "..") for part in value.split("/"))):
        raise ValueError(f"Expected a literal HDFS path under /gomo: {value}")
    return value


def relative_files(location):
    return {name.rsplit("/", 1)[-1]: stats for name, stats in clean_files([location])[location].items()}


def read_release(parent):
    data = dfs("-cat", f"{path(parent)}/manifest.json")
    manifest = json.loads(data)
    recovery_id = manifest["recovery_id"]
    if (manifest["schema_version"] != 1 or manifest["status"] != "published" or manifest["rows"] < 1
            or not VERSION.fullmatch(recovery_id) or not parent.endswith("/recovery_id=" + recovery_id)
            or manifest["orc_location"] != parent + "/data"
            or relative_files(manifest["orc_location"]) != manifest["files"]):
        raise ValueError("Invalid recovery manifest or ORC bytes")
    if "prepared_files" in manifest and relative_files(parent + "/prepared") != manifest["prepared_files"]:
        raise ValueError("Recovery eligibility evidence differs from the manifest")
    return manifest, data


def read_ready(marker):
    if not path(marker).endswith("/_RECOVERED_READY"):
        raise ValueError("Expected a _RECOVERED_READY marker")
    manifest, data = read_release(marker.rsplit("/", 1)[0])
    if dfs("-cat", marker).decode().strip() != digest(data):
        raise ValueError("Recovery marker does not match the manifest")
    return manifest
