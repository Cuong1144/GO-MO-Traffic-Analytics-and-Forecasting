"""Join each archived Clean hour to the immutable G01 receipt without rewriting M08 v3."""
from datetime import date
from hashlib import sha256
import json
import re
from urllib.error import HTTPError

from M00.webhdfs import LOCAL_ENDPOINT, request

ARCHIVES = "/gomo/results/archive"
POLICY = "original-only-15m-half-up-v1"


def get(path, op="OPEN"):
    return request(LOCAL_ENDPOINT, path, op, user="gomo")


def directories(day):
    root = f"{ARCHIVES}/{date.fromisoformat(day):year=%Y/month=%m/day=%d}"
    try:
        entries = get(root, "LISTSTATUS")["FileStatuses"]["FileStatus"]
    except HTTPError as exc:
        if exc.code == 404:
            return []
        raise
    return sorted((e["modificationTime"], root+"/"+e["pathSuffix"]) for e in entries
                  if e["type"]=="DIRECTORY" and re.fullmatch(r"run_id=[A-Za-z0-9_-]+", e["pathSuffix"]))


def digest(data):
    return sha256(data).hexdigest()


def coverage_hash(counts):
    return digest(json.dumps(counts, sort_keys=True, separators=(",", ":")).encode())


def link(day, hour, ref, meta):
    marker = ref["marker"]
    if not re.fullmatch(r"/gomo/oozie/m07/runs/[A-Za-z0-9_-]+/_CLEAN_READY", marker):
        return None
    part = f"{date.fromisoformat(day):year=%Y/month=%m/day=%d}/hour={hour}"
    raw = "/gomo/raw/traffic/"+part
    try:
        owner = get(raw+"/_G01_OWNER")
    except HTTPError as exc:
        if exc.code == 404:
            return None
        raise
    receipt = json.loads(owner)
    stream = receipt["stream_id"]
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,95}",stream):
        raise ValueError("Invalid G01 stream")
    path = f"/gomo/stream/raw/stream={stream}/{part}/_M02_READY"
    clean = json.loads(get(marker))
    window = json.loads(get(marker.rsplit("/",1)[0]+"/window.json"))
    csv = raw+"/traffic-flume.csv"
    checksum = get(csv,"GETFILECHECKSUM")["FileChecksum"]
    fingerprint = [checksum["algorithm"], checksum["bytes"][:2*checksum["length"]]]
    if (owner != get(path) or receipt["hour"] != day+"T"+hour
            or receipt["interval_min"] not in (1,15) or receipt["expected_per_slot"]*receipt["interval_min"] != 15
            or not receipt["snapshot"] == window["snapshot"] == meta["sensor_snapshot_id"]
            or not receipt["metadata"] == window["sensor_metadata"] == meta["sensor_metadata"]
            or window["date"] != day or window["hour"] != hour
            or clean["run_id"] != marker.split("/")[-2] or clean["date_madrid"] != day
            or clean["clean_version"] != ref["clean_version"] or hour not in clean["partitions"]
            or window["raw_fingerprint"] != fingerprint or digest(get(csv)) != receipt["sha256"]):
        raise ValueError(f"Invalid G01 to M08 lineage for {part}")
    counts = receipt["valid_per_sensor"]
    if not counts or any(not sid.isdigit() or len(slots)!=4 or any(len(slot)!=3 for slot in slots)
                         for sid,slots in counts.items()):
        raise ValueError("Invalid G01 sensor coverage")
    return dict(stream_id=stream, hour=receipt["hour"], source_version=receipt["sha256"],
                receipt=path, sensor_count=len(counts), coverage_hash=coverage_hash(counts),
                sensor_hash=coverage_hash(sorted(map(int,counts))),
                interval_min=receipt["interval_min"], unit=receipt.get("unit","vehicles"),
                policy=receipt.get("policy",POLICY), clean_version=ref["clean_version"])


def resolve(folder, meta):
    day = meta["date_madrid"]
    archived = get(folder+"/analytics_input.json")
    plan = json.loads(archived)
    if (digest(archived)!=meta["analytics_input_version"] or plan["date_madrid"]!=day
            or plan["run_id"]!=meta["archive_run_id"] or not folder.endswith("/run_id="+plan["run_id"])
            or plan["included_hours"].split(",")!=meta["included_hours"]
            or plan["clean"]!=meta["input_references"]["clean"]
            or plan["sensor_snapshot_id"]!=meta["sensor_snapshot_id"]
            or plan["sensor_metadata"]!=meta["sensor_metadata"]):
        raise ValueError("Archive does not match the M06 input")
    links = {}
    for ref in plan["clean"]:
        for hour in ref["hours"]:
            if hour not in meta["included_hours"] or not re.fullmatch(r"[01]\d|2[0-3]",hour) or hour in links:
                raise ValueError("Invalid Clean hour")
            item = link(day,hour,ref,meta)
            if item:
                links[hour] = item
    return links
