"""G01 raw journal and strictly complete Madrid-hour handoff to M02."""
from collections import defaultdict
import csv
from datetime import datetime, timedelta
from io import StringIO
from itertools import groupby
import json
from pathlib import Path
import subprocess
from time import perf_counter
from tempfile import TemporaryDirectory
from urllib.request import Request, urlopen
from uuid import uuid4

from M02 import ingest_traffic as flume
from M03.sensor_metadata import read_metadata
from M09.common import digest, encoded, irregular
from M11.inputs import madrid_minute, measures
from M13.events import FIELDS, encode
from M14.clean import clean
from M16.protocol import STREAM
from M17 import state


def initialize(db):
    db.executescript("""
    CREATE TABLE IF NOT EXISTS journal(
      p INTEGER, off INTEGER, stream TEXT, hour TEXT, sid INTEGER, minute INTEGER,
      eid TEXT, raw BLOB, archived INTEGER DEFAULT 0, PRIMARY KEY(p,off));
    CREATE INDEX IF NOT EXISTS by_hour ON journal(stream,hour,sid,minute);
    CREATE INDEX IF NOT EXISTS unarchived ON journal(archived) WHERE archived=0;
    CREATE TABLE IF NOT EXISTS handed(hour TEXT PRIMARY KEY, stream TEXT, checksum TEXT);
    """)


def stage(db, partition, offset, payload):
    item = json.loads(payload)
    stream = item["stream_id"]
    at = madrid_minute(item["event_time"])
    interval = item["interval_min"]
    body = {k: v for k, v in item.items() if k not in ("event_id", "ingested_at")}
    if (item["schema_version"] != 1 or not STREAM.fullmatch(stream)
            or type(item["sensor_id"]) is not int or not 0 <= item["sensor_id"] <= 2147483647
            or type(interval) is not int or interval not in (1, 15) or at.minute % interval
            or digest(encode(body)) != item["event_id"] or b"\n" in payload):
        raise ValueError("Invalid M13 record")
    old = db.execute("SELECT raw FROM journal WHERE p=? AND off=?", (partition, offset)).fetchone()
    if old:
        if old[0] != payload:
            raise ValueError("Offset already pinned to a different event")
        return
    db.execute("INSERT INTO journal VALUES (?,?,?,?,?,?,?,?,0)",
               (partition, offset, stream, at.strftime("%Y-%m-%dT%H"), item["sensor_id"],
                at.minute, item["event_id"], payload))


def store(path, data):
    parent, name = path.rsplit("/", 1)
    flume.mkdir(parent)
    if not any(f["pathSuffix"] == name for f in flume.files(parent)):
        # Avoid starting two Hadoop JVMs per partition and poll. Publish only a closed file.
        tmp = f"{parent}/.{name}.{uuid4().hex}.tmp"
        location = flume.webhdfs(tmp, "CREATE", noredirect="true", overwrite="false")["Location"]
        with urlopen(Request(location, data=data, method="PUT"), timeout=60) as response:
            if response.status != 201:
                raise IOError(f"WebHDFS CREATE failed for {tmp}")
        if not flume.webhdfs(tmp, "RENAME", destination=path)["boolean"]:
            raise IOError(f"Cannot publish {path}")
    if flume.read(path) != data:
        raise ValueError(f"HDFS conflict at {path}")


def archive_pending(db, root):
    # Freeze each batch before polling again. On restart the same offset range is retried.
    while True:
        rows = db.execute("""SELECT stream,hour,p,off,raw FROM journal WHERE archived=0
                             ORDER BY p,off LIMIT 10000""").fetchall()
        if not rows:
            break
        groups = defaultdict(list)
        for stream, hour, p, off, raw in rows:
            groups[stream, hour, p].append((off, raw))
        for (stream, hour, p), entries in groups.items():
            folder = f"{root}/stream={stream}/{flume.partition(hour)}"
            name = f"p{p}-{entries[0][0]}-{entries[-1][0]}"
            data = b"".join(value + b"\n" for _, value in entries)
            started = perf_counter()
            store(f"{folder}/{name}.jsonl", data)
            store(f"{folder}/_{name}.json", encoded(dict(partition=p, offsets=[x[0] for x in entries],
                                                          sha256=digest(data))))
            with db:
                elapsed = (perf_counter()-started)*1000
                sent = [state.millis(json.loads(value).get("ingested_at")) for _,value in entries]
                db.execute("INSERT OR IGNORE INTO m17_archive VALUES(?,?,?,?,?,?)",
                           (f"{folder}/{name}",stream,len(entries),min((s for s in sent if s),default=None),
                            state.now(),elapsed))
                db.executemany("UPDATE journal SET archived=1 WHERE p=? AND off=?",
                               ((p, off) for off, _ in entries))


def fields(event):
    values = [event[k] for k in (*FIELDS, "read_error", "is_interpolated")]
    return ["" if v is None else str(v) for v in values]


def observed(event):
    if event["units"]["traffic_intensity"] == "vehicles":
        normalized = clean(event, str(event["sensor_id"]).encode())
        return tuple(normalized[k] for k in FIELDS)
    return measures(["", "", *fields(event)])[:3]


def hourly(db, stream, hour, expected):
    start = datetime.fromisoformat(hour)
    if irregular(start):
        return None  # M02's timezone-free partition cannot encode the repeated hour.
    rows = db.execute("""SELECT sid,minute,eid,raw FROM journal WHERE stream=? AND hour=? AND archived=1
                         ORDER BY sid,minute""", (stream, hour))
    seen = set()
    interval = None
    output = StringIO()
    coverage = {}
    writer = csv.writer(output, lineterminator="\n")
    for sid, records in groupby(rows, lambda r: r[0]):
        if sid not in expected:
            return None
        seen.add(sid)
        samples = {}
        for _, minute, eid, payload in records:
            if minute in samples:
                if samples[minute]["event_id"] != eid:
                    return None
                continue
            event = json.loads(payload)
            interval = interval or event["interval_min"]
            if interval != event["interval_min"]:
                return None
            samples[minute] = event
        if set(samples) != set(range(0, 60, interval)):
            return None
        coverage[sid] = []
        for minute in range(0, 60, 15):
            stamp = start + timedelta(minutes=minute)
            if interval == 15:
                values = fields(samples[minute])
                normalized = observed(samples[minute])
                if samples[minute]["units"]["traffic_intensity"] == "vehicles":
                    values[0] = "" if normalized[0] is None else int(normalized[0]+0.5)
                counts = [int(v is not None) for v in normalized]
            else:
                valid = [observed(samples[i]) for i in range(minute, minute+15)]
                counts, values = [], []
                for column in zip(*valid):
                    present = [x for x in column if x is not None]
                    n = len(present)
                    counts.append(n)
                    values.append(int(sum(present)/n + 0.5) if n else "")
                values.extend(["N", "0"])
            coverage[sid].append(counts)
            writer.writerow([sid, str(stamp), *values])
    if not expected or seen != expected:
        return None
    return output.getvalue().encode(), dict(interval_min=interval, expected_per_slot=15//interval,
                                            valid_per_sensor=coverage)


def forward(source, hour, end, receipt):
    subprocess.run(["bash", str(flume.HERE / "run.sh"), "--csv", str(source), "--extract",
                    "--start", hour, "--end", end, "--g01-receipt", receipt], check=True)


def handoff(db, root, stream, expected, snapshot):
    hours = db.execute("""SELECT DISTINCT hour FROM journal WHERE stream=? AND archived=1
                          AND hour NOT IN (SELECT hour FROM handed) ORDER BY hour""", (stream,)).fetchall()
    for (hour,) in hours:
        first = db.execute("SELECT raw FROM journal WHERE stream=? AND hour=? AND archived=1 LIMIT 1",
                           (stream,hour)).fetchone()
        if db.execute("SELECT count(*) FROM journal WHERE stream=? AND hour=? AND archived=1",
                      (stream,hour)).fetchone()[0] < (60//json.loads(first[0])["interval_min"])*len(expected):
            continue
        result = hourly(db, stream, hour, expected)
        if not result:
            continue
        content, coverage = result
        metadata, _ = read_metadata(snapshot)
        if not any(f["pathSuffix"].startswith("part-") and f["length"] > 0
                   for f in flume.files(f"/gomo/raw/sensors/snapshot_id={snapshot}")):
            raise ValueError("M03 Sensors snapshot missing")
        receipt = dict(coverage, stream_id=stream, hour=hour, snapshot=snapshot,
                       metadata=metadata, sha256=digest(content))
        folder = f"{root}/stream={stream}/{flume.partition(hour)}"
        store(f"{folder}/_W2.json", encoded(receipt))
        with TemporaryDirectory() as tmp:
            source = Path(tmp) / "hour.csv"
            source.write_bytes(content)
            end = datetime.fromisoformat(hour) + timedelta(hours=1)
            forward(source, hour, end.strftime("%Y-%m-%dT%H"), f"{folder}/_W2.json")
        store(f"{folder}/_M02_READY", encoded(receipt))
        with db:
            db.execute("INSERT INTO handed VALUES(?,?,?)", (hour, stream, digest(content)))
