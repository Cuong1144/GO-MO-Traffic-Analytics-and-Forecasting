"""Resolve both receipt types. Recompute every quarter directly from archived Raw."""
from collections import defaultdict
from contextlib import closing
from datetime import datetime
import json
import math
from M08 import sources
from M09.common import wall
from M10.inputs import read_ready, WebReads
from M13.events import FIELDS
from .common import (STREAM, HOURS, ROOT, previous, passed, owner, require, base, digest, encoded)
from .storage import CAT, SNAP, local, raw_rows, fingerprint, put, read, read_orc

DAY = "2022-01-08"


def reference():
    for _,folder in reversed(sources.directories(DAY)):
        manifest = json.loads(base.get(folder+"/manifest.json"))
        links = sources.resolve(folder,manifest)
        if set(links)=={local(h).strftime("%H") for h in HOURS} and all(x["stream_id"]==STREAM for x in links.values()):
            return folder,manifest,links
    raise ValueError("No complete archive")


def independent(h):
    slots = defaultdict(dict)
    n = 0
    with closing(base.ro(base.STATE/"raw.sqlite")) as db:
        for _,_,raw in raw_rows(db,h):
            r = json.loads(raw)
            t = int(datetime.fromisoformat(r["event_time"]).timestamp())//60
            require(h<=t<h+60 and r["interval_min"]==1 and r["stream_id"]==STREAM,"Raw range")
            group = slots[r["sensor_id"],t-t%15]
            if t in group:
                require(group[t][0]==r["event_id"],"Conflicting minute")
            values = []
            for i,name in enumerate(FIELDS):
                x,bits = r[name],r["is_interpolated"]
                if (r["read_error"]!="N" or not bits or (bits!="0" and bits[i]=="1")
                    or x is None or not 0<=x<=(100 if i==1 else 2147483647) or (i==2 and x==0)):
                    x = None
                elif i==0 and r["units"][name]=="vehicles":
                    x = x*3600/r.get("observation_seconds",60)
                values.append(x)
            group[t] = r["event_id"],values
            n+=1
    result,counts = {},defaultdict(list)
    for key,group in sorted(slots.items()):
        require(len(group)==15,"Raw missing")
        columns = [[x for x in col if x is not None] for col in zip(*(item[1] for item in group.values()))]
        counts[str(key[0])].append(list(map(len,columns)))
        result[key] = tuple(math.floor(math.fsum(c)/len(c)+.5) if c else None for c in columns)
    return result,sources.coverage_hash(counts),n


def legacy(meta,hh):
    ref, = [r for r in meta["input_references"]["clean"] if hh in r["hours"]]
    doc = read_ready(ref["marker"],WebReads(base.LOCAL_ENDPOINT))
    table = doc["partitions"][hh]["tables"]["traffic_enriched"]
    rows = {}
    for name,proof in table["files"].items():
        for row in read_orc(name,proof["sha256"]).to_pylist():
            key = row["sensor_id"],wall(row["entry_date"])
            require(key not in rows,"Duplicate legacy key")
            rows[key] = row
    require(len(rows)==table["rows"],"Legacy count")
    return rows


def verify(h,meta,link):
    hh = local(h).strftime("%H")
    g,table = read("g08",h,"_G08_RECEIPT")
    clean,data = read("clean",h,"_CLEAN_READY")
    require(digest(encoded(g))==clean["receipt"]==previous("01-g08")["hours"][str(h)]["receipt"]
            and digest(encoded(clean))==previous("02-clean")["hours"][str(h)] and g["source"]=="G08"
            and g["snapshot"]==meta["sensor_snapshot_id"]==SNAP and g["version"]==2
            and g["catalog"]==CAT["id"] and g["metadata"]==CAT["version"] and g["raw"]==fingerprint(h)
            and g["sensors"]==link["sensor_hash"] and g["coverage"]==link["coverage_hash"]==clean["coverage"],
            "Lineage mismatch")
    old = legacy(meta,hh)
    raw,coverage,n = independent(h)
    require(coverage==g["coverage"] and len(old)==len(raw)==table.num_rows==data.num_rows,"Raw or G01 coverage")
    for row in data.to_pylist():
        sid,t = row["sensor_id"],row.pop("t")
        stamp = wall(local(t).replace(tzinfo=None))
        prior = old.pop((sid,stamp))
        require(row.pop("entry_date")==local(t).isoformat(),"Bad UTC mapping")
        prior.pop("entry_date")
        require(prior==row,str([(k,v,row.get(k)) for k,v in prior.items() if row.get(k)!=v])[:350])
        require(raw.pop((sid,t))==tuple(row[k] for k in FIELDS),"Independent Raw mismatch")
    require(not raw and not old,"Missing keys")
    doc = dict(g08=g,g01=link,clean=clean,raw_records=n,differences=0)
    put(f"{ROOT}/m08/{h}.json",encoded(doc))
    return dict(sha=digest(encoded(doc)),raw=n,keys=data.num_rows,coverage=coverage,differences=0)


if __name__=="__main__":
    with owner("m08"):
        previous("02-clean")
        archive,meta,links = reference()
        result = {}
        for h in HOURS:
            result[h] = verify(h,meta,links[local(h).strftime("%H")])
            print(h,result[h])
        require(sum(r["raw"] for r in result.values())==803459,"Count")
        passed("03-reconcile",archive=archive,hours=result,rows=53268,changed=0)
