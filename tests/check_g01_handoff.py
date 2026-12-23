"""Verify a real G01/M02/M07 handoff using the Oozie workflow and HDFS receipts."""
import argparse
import csv
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path
from xml.etree import ElementTree

from M02.ingest_traffic import files, hive, partition, read
from M07.control import ROOT, identifier, status
from M07.ready import RAW, READY, utc_hours


def verify(job_id, folder):
    job = status(job_id)
    parent = status(job["parentId"])
    assert parent["externalId"] == job_id and parent["status"] in ("RUNNING", "SUCCEEDED")
    actions = {a["name"]: a for a in job["actions"]}
    assert actions["prepare-window"]["status"] == "OK"
    config = {p.findtext("name"): p.findtext("value") for p in ElementTree.fromstring(job["conf"])}
    work = f"{ROOT}/runs/{job_id}"
    window = json.loads(read(work+"/window.json"))
    hour = window["date"]+"T"+window["hour"]
    utc, = utc_hours(datetime.fromisoformat(hour))
    ready = READY+"/"+partition(utc.strftime("%Y-%m-%dT%H"))
    assert config["window"].rstrip("/") == config["nameNode"] + ready
    raw = RAW+"/"+partition(hour)
    assert read(ready+"/_READY").decode().strip() == raw
    names = {f["pathSuffix"] for f in files(raw)}
    assert {n for n in names if not n.startswith(("_","."))} == {"traffic-flume.csv"}
    owner = read(raw+"/_G01_OWNER")
    receipt = json.loads(owner)
    src = f"/gomo/stream/raw/stream={receipt['stream_id']}/{partition(hour)}"
    assert owner == read(src+"/_W2.json") == read(src+"/_M02_READY")
    assert receipt["hour"] == hour and receipt["snapshot"] == window["snapshot"] == config["snapshot"]
    assert receipt["metadata"] == window["sensor_metadata"]
    data = read(raw+"/traffic-flume.csv")
    assert sha256(data).hexdigest() == receipt["sha256"]
    ids = set(receipt["valid_per_sensor"])
    expected = {(sid, hour.replace("T"," ")+f":{minute:02d}:00") for sid in ids for minute in range(0,60,15)}
    rows = list(csv.reader(data.decode().splitlines()))
    assert len(rows)==len(expected) and {(r[0],r[1]) for r in rows}==expected
    where = " AND ".join(f"`{k}`='{v}'" for k,v in (part.split("=") for part in partition(hour).split("/")))
    counts = hive(f"""SELECT entry_date,count(*),count(distinct sensor_id) FROM gomo_raw.traffic
                      WHERE {where} GROUP BY entry_date ORDER BY entry_date;""")
    assert counts.splitlines()==[f"{stamp}\t{len(ids)}\t{len(ids)}" for stamp in sorted({t for _,t in expected})]
    folder.mkdir(parents=True,exist_ok=True)
    (folder/"_M02_READY").write_bytes(owner)
    (folder/"_READY").write_bytes(read(ready+"/_READY"))
    (folder/"window.json").write_text(json.dumps(window,indent=2)+"\n")
    (folder/"hive-verified.tsv").write_text(counts+"\n")
    report = dict(status="PASS",workflow=job_id,tick=job["parentId"],app=job["appPath"],
                  prepare=actions["prepare-window"]["status"],raw=raw,ready=ready+"/_READY",
                  receipt=src+"/_M02_READY",stream=receipt["stream_id"],snapshot=receipt["snapshot"],
                  sha256=receipt["sha256"],rows=len(rows),sensors=len(ids),checked=datetime.now(timezone.utc).isoformat())
    (folder/"handoff.json").write_text(json.dumps(report,indent=2)+"\n")
    print(json.dumps(report,indent=2))


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workflow",type=identifier)
    parser.add_argument("--evidence",type=Path,required=True)
    args = parser.parse_args()
    verify(args.workflow,args.evidence)
