"""Compare M08 v3 coverage with G01-compatible quarters of M11 observations."""
import csv
from datetime import timedelta, timezone
from hashlib import sha256
from io import StringIO
import json
import math
from pathlib import Path
import re
import logging
from M08 import sources

from M11.inputs import dfs, madrid_minute


REPORT = "measurement_coverage.csv"
METRICS = ("traffic_intensity", "sensor_occupancy", "avg_speed")


def load(stream, folder):
    if folder.startswith("hdfs:"):
        root = folder[5:].rstrip("/")
        if not root.startswith("/"):
            raise ValueError("Expected hdfs:/absolute/path")
        meta = json.loads(dfs("-cat", root + "/manifest.json"))
        content = dfs("-cat", root + "/report/" + REPORT)
    else:
        root = Path(folder)
        manifest = root / "manifest.json"
        meta = json.loads((manifest if manifest.exists() else root / "archive.json").read_bytes())
        content = ((root / "report" if (root / "report").is_dir() else root) / REPORT).read_bytes()
    return parse(meta, content, stream)


def parse(meta, content, stream=None, links=None, published=0):
    version = meta["analytics_input_version"]
    if (meta["schema_version"] != 3 or meta["status"] != "verified"
            or not re.fullmatch("[a-f0-9]{64}", version)
            or sha256(content).hexdigest() != meta["report_sha256"][REPORT]):
        raise ValueError("Invalid M08 archive, stream or checksum")
    hours = meta["included_hours"]
    day = meta["date_madrid"]
    grouped = {h: {} for h in hours}
    for row in csv.DictReader(StringIO(content.decode("utf-8-sig"))):
        if (row["manifest_version"], row["date_madrid"], row["included_hours"]) != (version, day, ",".join(hours)):
            raise ValueError("M08 scope mismatch")
        h, metric = row["clock_hour"], row["metric"]
        if h == "DAY":
            continue
        if metric not in METRICS or metric in grouped[h]:
            raise ValueError("Unexpected M08 metric")
        counts = [int(row[k]) for k in ("original_slots", "source_interpolated_slots", "model_slots", "missing_slots")]
        if min(counts) < 0 or sum(counts) != int(row["row_keys"]):
            raise ValueError("Invalid M08 coverage")
        grouped[h][metric] = dict(original=counts[0], interpolated=counts[1], recovered=counts[2], missing=counts[3])
        if metric == METRICS[0]:
            value = row["estimated_passages"]
            passages = None if value in ("", "NULL") else float(value)
            if passages is not None and (not math.isfinite(passages) or passages < 0):
                raise ValueError("Invalid M08 passages")
            grouped[h][metric]["passages"] = passages
    result = []
    for hour, metrics in grouped.items():
        source = (links or {}).get(hour)
        if links is not None and not source:
            continue
        owner = source["stream_id"] if source else stream
        if not owner or meta.get("stream_id",owner)!=owner:
            raise ValueError("M08 stream differs from source")
        if set(metrics) != set(METRICS):
            raise ValueError("Incomplete M08 hour")
        local = madrid_minute(f"{day}T{hour}:00")
        start = local.astimezone(timezone.utc).isoformat()
        summary = dict(stream=owner, hour_madrid=local.isoformat(), version=version,
                       run=meta["archive_run_id"], verified=metrics, unit=meta.get("unit","vehicles"),
                       source=source, published=published, policy=meta.get("policy",sources.POLICY))
        result.append((owner, start, version, json.dumps(summary)))
    return result


def discover(db, seen):
    for day, in db.execute("SELECT DISTINCT day FROM minute_batch").fetchall():
        for modified, folder in sources.directories(day):
            if (modified,folder) in seen:
                continue
            try:
                meta = json.loads(sources.get(folder+"/manifest.json"))
                if meta.get("schema_version")==3 and meta["date_madrid"]==day:
                    links = sources.resolve(folder,meta)
                    if links:
                        content = sources.get(folder+"/report/"+REPORT)
                        save(db,parse(meta,content,links=links,published=modified))
                seen.add((modified,folder))
            except (OSError,KeyError,TypeError,ValueError,AttributeError,csv.Error) as exc:
                logging.getLogger("M11").warning("M08 %s: %s",folder,exc)


def save(db, records):
    with db:
        db.execute("BEGIN IMMEDIATE")
        for stream, start, version, summary in records:
            if db.execute("SELECT 1 FROM verified_hour WHERE version=? AND start=? AND stream<>?",
                          (version,start,stream)).fetchone():
                raise ValueError("M08 version already bound to another stream")
            db.execute("""INSERT INTO verified_hour(stream,start,version,summary) VALUES(?,?,?,?)
                          ON CONFLICT(stream,start) DO UPDATE SET version=excluded.version,summary=excluded.summary
                          WHERE coalesce(json_extract(excluded.summary,'$.published'),0) >=
                                coalesce(json_extract(verified_hour.summary,'$.published'),0)
                            AND verified_hour.summary<>excluded.summary""",
                       (stream, start, version, summary))


def refresh(db):
    # Compute outside the write lock. A late batch invalidates the cached hour transactionally.
    for stream, start in db.execute("""SELECT stream,start FROM verified_hour
                                       WHERE direct IS NULL OR json_extract(direct,'$.source_version') IS NULL""").fetchall():
        end = (madrid_minute(start).astimezone(timezone.utc) + timedelta(hours=1)).isoformat()
        key = stream, start, end
        scope = "WHERE stream=? AND event>=? AND event<?"
        revision = "SELECT MAX(revision) FROM minute_batch " + scope
        before = db.execute(revision, key).fetchone()[0]
        batches = [json.loads(r[0]) for r in db.execute("SELECT summary FROM minute_batch "+scope+" ORDER BY event",key)]
        local = madrid_minute(start)
        fingerprint = sha256()
        coverage, valid, slots, total = {}, [0,0,0], 0, 0
        for sid,slot,rate,occ,speed,a,b,c in db.execute(f"""
                SELECT sid, CAST(substr(event,15,2) AS INTEGER)/15 AS slot,
                       round(avg(flow)), round(avg(occupancy)), round(avg(speed)),
                       count(flow), count(occupancy), count(speed)
                FROM observation {scope} GROUP BY sid,slot ORDER BY sid,slot""", key):
            coverage.setdefault(str(sid),[]).append([a,b,c])
            slots += 1
            total += rate or 0
            for i,v in enumerate((rate,occ,speed)):
                valid[i] += v is not None
            values = ",".join("" if v is None else str(int(v)) for v in (rate,occ,speed))
            fingerprint.update(f"{sid},{local:%Y-%m-%d %H}:{slot*15:02d}:00,{values},N,0\n".encode())
        aligned = all(b["event"]==(local.astimezone(timezone.utc)+timedelta(minutes=i)).isoformat()
                      and b.get("interval_min")==1 and b.get("source")=="kafka" for i,b in enumerate(batches))
        reasons = {reason for batch in batches for reason in batch["quality"].get("reasons",{})}
        direct = dict(minutes=len(batches), slots=slots, valid=dict(zip(METRICS,valid)),
                      passages=total*0.25 if valid[0] else None, source_version=fingerprint.hexdigest(),
                      coverage_hash=sources.coverage_hash(coverage), aligned=aligned,
                      interpolated="interpolated" in reasons,unit="vehicles",policy=sources.POLICY)
        with db:
            db.execute(f"UPDATE verified_hour SET direct=? WHERE stream=? AND start=? AND ({revision}) IS ?",
                       (json.dumps(direct), stream, start, *key, before))


def comparisons(db, stream):
    result = []
    for summary, direct in db.execute("SELECT summary,direct FROM verified_hour WHERE stream=? ORDER BY start DESC",
                                      (stream,)):
        item = json.loads(summary)
        live = json.loads(direct) if direct else None
        flow = item["verified"][METRICS[0]]
        delta = None
        source = item.get("source")
        if not live or live["minutes"] != 60:
            state = "waiting"
        elif any(c["interpolated"] or c["recovered"] for c in item["verified"].values()) or live.get("interpolated"):
            state = "quality"
        elif not source or not live.get("aligned") or source["interval_min"]!=1 or source["stream_id"]!=stream or (
                source["hour"]!=item["hour_madrid"][:13]):
            state = "source"
        elif not source["unit"]==item["unit"]==live["unit"]=="vehicles":
            state = "unit"
        elif not source["policy"]==item["policy"]==live["policy"]==sources.POLICY:
            state = "policy"
        elif (live["coverage_hash"]!=source["coverage_hash"] or
              any(live["slots"]!=c["original"]+c["missing"] or live["valid"][m]!=c["original"]
                  for m,c in item["verified"].items())):
            state = "coverage"
        elif live["source_version"]!=source["source_version"]:
            state = "source"
        elif live["passages"] is None or flow["passages"] is None:
            state = "missing"
        else:
            delta = live["passages"] - flow["passages"]
            state = "match" if delta == 0 else "difference"
        original_delta = {}
        if delta is not None:
            for metric, counts in item["verified"].items():
                if live["slots"] == sum(counts[k] for k in ("original","interpolated","recovered","missing")):
                    original_delta[metric] = live["valid"][metric] - counts["original"]
        result.append(dict(item, direct=live, delta=delta, state=state, original_slot_delta=original_delta))
    return result
