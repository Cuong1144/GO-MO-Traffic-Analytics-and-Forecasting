"""Bound an old M07 fixture by the actual ingest, not by the coordinator lifetime."""
from collections import Counter
from datetime import datetime, timezone, timedelta
from email.utils import parsedate_to_datetime
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sys
from urllib.request import urlopen

from .limits import require
from .markers import paths, exists
from lambda2.p6.review import BASE, ROOT, read

FIX = BASE.parent/"m07_cutover_20261212"


def scope(name):
    out = BASE/name
    require(re.fullmatch("p8d[1-9][0-9]{0,3}",name) and out.resolve()==out,"Invalid P8 case")
    return out


def save(out,key,data):
    with (out/(key+".json")).open("x",encoding="utf8") as dst:
        json.dump(data,dst,indent=2,allow_nan=False)


def fixture():
    summary,pair,receipt,reused = [read(FIX/(key+".json")) for key in
                                   ("summary","pair","receipt","reused_receipt")]
    job = pair["coordinator"]
    require(re.fullmatch("[0-9]+-[0-9]+-oozie-gomo-C",job) and summary["active"]==[job] and
            summary["status"]==pair["status"]=="PASS" and pair["ticks"]==[job+"@1",job+"@2"] and
            pair["processed"]==summary["processed"]==receipt["run_id"] and
            pair["skipped"]==summary["skipped"]!=pair["processed"] and pair["reused_receipt"]==reused and
            all(reused[k]==v for k,v in receipt.items()),"Not the original two-tick exercise")
    src = ROOT/"M02/runtime/traffic-2022-01-01-00-04.extract"
    rebuilt = b"".join(line.replace(b"2022-01-01 03:",b"2026-12-12 15:")+b"\n"
                       for line in src.read_bytes().splitlines() if line.split(b",")[1].startswith(b"2022-01-01 03:"))
    log = (FIX/"ingest.log").read_text(errors="replace")
    require(rebuilt==(FIX/"replay.extract").read_bytes() and
            sha256(rebuilt).hexdigest()==summary["raw_sha256"] and rebuilt.count(b"\n")==summary["rows"]==17672
            and pair["raw"]==summary["raw"]==(FIX/"_READY").read_text().strip()
            and "PASS M02 hours=1 rows=17672 flume_batches=1 reused=0" in log
            and "--start 2026-12-12T15 --end 2026-12-12T16" in (FIX/"publish.sh").read_text(),
            "Input extent or integrity differs")
    return dict(job=job,marker=pair["ready"],raw=pair["raw"]+"/traffic-flume.csv",rows=summary["rows"],
                sha=summary["raw_sha256"],source=summary["source"],run=receipt["run_id"])


def classify(doc,old,live):
    require(len(old)==90 and len(live)>=len(old),"Incomplete history")
    stored = {r["action"]:r for r in old}
    require(sorted(stored)==list(range(1,91)),"Duplicate or missing historical action")
    slots = {}
    origin = parsedate_to_datetime(stored[1]["nominal"])
    for n,row in enumerate(sorted(live,key=lambda a:a["actionNumber"]),1):
        stamp = row["nominalTime"]
        marker,raw = paths(stamp)
        require(row["actionNumber"]==n and parsedate_to_datetime(stamp)==origin+timedelta(minutes=(n-1)*15),
                "Changed schedule")
        if n in stored:
            prior = stored[n]
            require((prior["nominal"],prior["marker"],prior["raw"])==(stamp,marker,raw),"Changed path")
            if n<=2:
                require((marker,raw)==(doc["marker"],doc["raw"]) and prior["state"]==row["status"]=="SUCCEEDED"
                        and prior["has_marker"] and prior["has_raw"],"Unconfirmed fixture")
            else:
                require(prior["state"] in ("WAITING","TIMEDOUT") and prior["missing_matches"] and
                        not prior["has_marker"] and not prior["has_raw"],"Unexpected historical input")
        slot = slots.setdefault(marker,dict(marker=marker,raw=raw,actions=[],states=[]))
        slot["actions"].append(n)
        slot["states"].append(row["status"])
    missing = [s for s in slots.values() if any(3<=n<=90 for n in s["actions"])]
    require(len(missing)==22 and all(len(s["actions"])==4 for s in missing),"Wrong historical coverage")
    return list(slots.values())


def disposition(slot,doc,has_marker,has_raw):
    if slot["marker"]==doc["marker"]:
        require(has_marker and has_raw,"Missing known input")
        return "already_verified"
    if has_marker or has_raw or any(s not in ("WAITING","TIMEDOUT") for s in slot["states"]):
        return "manual_review"
    return "outside_fixture"


def inspect():
    from M00.webhdfs import request, LOCAL_ENDPOINT
    doc = fixture()
    recorded = read(BASE/"p8s2/markers.json")
    require(recorded["job"]==doc["job"],"Coordinator mismatch")
    url = "http://127.0.0.1:11000/oozie/v2/job/"+doc["job"]+"?user.name=gomo&len=300&order=desc"
    with urlopen(url,timeout=15) as response:
        state = json.load(response)
    live = state["actions"]
    require(len(live)<300 and state["coordJobName"]=="gomo-quarter-hour","Unbounded schedule")
    slots = classify(doc,recorded["actions"],live)
    for slot in slots:
        marker,raw = exists(slot["marker"]),exists(slot["raw"])
        slot.update(has_marker=marker,has_raw=raw,decision=disposition(slot,doc,marker,raw))
    def get(path):
        return request(LOCAL_ENDPOINT,path,"OPEN",user="gomo")
    require(get(doc["marker"]).decode().strip()+"/traffic-flume.csv"==doc["raw"] and
            sha256(get(doc["raw"])).hexdigest()==doc["sha"],"HDFS content mismatch")
    return dict(at=datetime.now(timezone.utc).isoformat(),fixture=doc,coordinator=state["status"],
                states=Counter(a["status"] for a in live),historical=Counter(s["decision"] for s in slots[1:23]),
                decisions=Counter(s["decision"] for s in slots),slots=slots,backfill=False,retire=False)


if __name__=="__main__":
    run, = sys.argv[1:]
    require(os.environ.get("WSL_DISTRO_NAME")=="GO-MO-P0","Clone only")
    out = scope(run)
    result = inspect()
    save(out,"01-scope",result)
    print(result["coordinator"],result["states"],result["decisions"])
