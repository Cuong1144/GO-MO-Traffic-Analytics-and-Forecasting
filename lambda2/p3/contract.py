"""Schema 2 is isolated on the trial quarter topic. V1 wire bytes stay unchanged."""
from collections import Counter
from hashlib import sha256
import json
import math
import re
import sqlite3
from types import SimpleNamespace

from M13.events import FIELDS, UNITS, encode, event, instant
from M14 import windows as v1
from M14.clean import clean
from .common import owner, passed, previous, require

VERSION = v1.DEFAULT_METADATA


def digest(obj):
    return sha256(encode(obj)).hexdigest()


def slot(item):
    return int(instant(item["event_time"]).timestamp())//60


def build(stream,sid,start,step,records,metadata=VERSION,threshold=0):
    require(step in (1,15) and start%15==0 and 0<=threshold<=1 and
            re.fullmatch("[0-9a-f]{64}",metadata),"W2 configuration")
    raw = []
    for r in sorted(records,key=slot):
        t = slot(r)
        require((r["stream_id"],r["sensor_id"],r["interval_min"],r["units"],r["clean_version"])==
                (stream,sid,step,UNITS,1) and start<=t<start+15 and t%step==0,"Wrong observation")
        raw.append(dict(minute=t-start,id=r["event_id"],flags=[r["read_error"],r["is_interpolated"]],
                        units=r["input_units"],seconds=r.get("observation_seconds",step*60),
                        values=[r[k] for k in FIELDS],reasons=[r["quality"][k]["reasons"] for k in FIELDS]))
    return aggregate(stream,sid,start,step,raw,metadata,threshold)


def aggregate(stream,sid,start,step,raw,metadata,threshold):
    expected = 15//step
    ticks = [r["minute"] for r in raw]
    require(ticks==sorted(set(ticks)) and all(0<=t<15 and t%step==0 for t in ticks),"Bad slots")
    out = dict(schema_version=2,stream_id=stream,sensor_id=sid,interval_min=15,
               source_interval_min=step,event_time=v1.timestamp(start).isoformat(),
               window_end=v1.timestamp(start+15).isoformat(),units=UNITS,
               sensor_metadata_version=metadata,quality_version="m14-v1",
               policy=dict(min_coverage=threshold,rounding="identity" if step==15 else "half_up"),
               status="missing" if not raw else "complete" if len(raw)==expected else "partial",
               expected=expected,received=len(raw),samples=raw,valid={},coverage={},sums={},
               reasons={},input_sha256=digest([r["id"] for r in raw]))
    for i,k in enumerate(FIELDS):
        vals = [r["values"][i] for r in raw if r["values"][i] is not None]
        total = math.fsum(vals)
        n = len(vals)
        out["sums"][k] = total if n else None
        out["valid"][k] = n
        out["coverage"][k] = n/expected
        out["reasons"][k] = dict(Counter(x for r in raw for x in r["reasons"][i]))
        out[k] = None
        if n and n/expected>=threshold:
            out[k] = vals[0] if step==15 else math.floor(total/n+.5)
    out["event_id"] = digest(out)
    return out


def legacy(doc):
    fields = ("stream_id","sensor_id","interval_min","source_interval_min","event_time","window_end",
              "units","sensor_metadata_version","expected","received","valid","coverage","input_sha256",*FIELDS)
    old = dict(schema_version=1,**{k:doc[k] for k in fields})
    old["event_id"] = digest(old)
    return old


def decode(body,key,metadata=VERSION):
    doc = json.loads(body)
    sid,stream,step = doc["sensor_id"],doc["stream_id"],doc["source_interval_min"]
    start = slot(doc)
    require(type(sid) is int and 0<=sid<=2147483647 and key==str(sid).encode()
            and re.fullmatch("(sim|sensor|history)_[A-Za-z0-9][A-Za-z0-9_-]{0,80}",stream)
            and type(step) is int and step in (1,15) and start%15==0 and doc["schema_version"]==2
            and metadata==doc["sensor_metadata_version"] and re.fullmatch("[0-9a-f]{64}",metadata),
            "W2 envelope")
    threshold = doc["policy"]["min_coverage"]
    require(type(threshold) in (float,int) and 0<=threshold<=1,"W2 policy")
    for row in doc["samples"]:
        error,bits = row["flags"]
        require(re.fullmatch("[a-f0-9]{64}",row["id"]) and type(row["minute"]) is int and
                row["units"] in (UNITS,dict(UNITS,traffic_intensity="vehicles")) and
                type(row["seconds"]) is int and 1<=row["seconds"]<=step*60 and
                error in (None,"N","S","E") and (bits is None or re.fullmatch("0|[01]{3}",bits)) and
                len(row["values"])==len(row["reasons"])==3,"W2 sample")
        for i,(value,reasons) in enumerate(zip(row["values"],row["reasons"])):
            require(isinstance(reasons,list) and (value is None)==bool(reasons)
                    and (value is None or (type(value) in (int,float) and 0<=value<=(100 if i==1 else 2147483647)))
                    and (value is None or (error=="N" and bits and (bits=="0" or bits[i]=="0"))),"Metric quality")
    expected = aggregate(stream,sid,start,step,doc["samples"],metadata,threshold)
    require(encode(expected)==encode(doc),"W2 content or digest")
    return doc


def g05(body,key,metadata=VERSION):
    return legacy(decode(body,key,metadata))


def g08(body,key,metadata=VERSION):
    return decode(body,key,metadata)


def samples():
    from M15.window import Network
    from M11 import store
    import tempfile
    from pathlib import Path
    t = 27360540
    key = b"1001"
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder)/"legacy.sqlite"
        store.initialize(path)
        db = store.connect(path)
        model = SimpleNamespace(sensor_ids=[1001],history=12,horizon=12,version="0"*64)
        network = Network(db,model)
        cases = []
        for step,series in [(1,[(0,1,"N","0"),(1,2,"N","010")]),(15,[(0,37,"N","010")]),
                            (15,[(0,45,"S","0")]),(1,[])]:
            name = "fixture"+str(len(cases))
            records = [clean(dict(event("sensor",name,1001,v1.timestamp(t+i),step,[f,8,10],err,bits),
                                  ingested_at=v1.timestamp(t).isoformat()),key) for i,f,err,bits in series]
            doc = build("sensor_"+name,1001,t,step,records)
            body = encode(doc)
            old = g05(body,key)
            require(g08(body,key)==doc,"G08 round-trip")
            if records:
                rows = [dict(sid=1001,step=step,eid=r["event_id"],flow=r[FIELDS[0]],occ=r[FIELDS[1]],
                             speed=r[FIELDS[2]]) for r in records]
                require(old==v1.quarter("sensor_"+name,t,rows,0),"V1 projection")
                network.stage(old,key,0,0)
            cases.append(doc)
            for decoder in (g05,g08):
                for bad,k in [(dict(doc,received=99),key),(doc,b"1"),(old,key),
                              (dict(doc,event_id="0"*64),key)]:
                    try:
                        decoder(encode(bad),k)
                    except ValueError:
                        continue
                    raise AssertionError("Malformed W2 accepted")
        db.close()
    require(cases[0][FIELDS[0]]==2 and cases[1][FIELDS[0]]==37 and cases[1][FIELDS[1]] is None
            and cases[2][FIELDS[0]] is None and cases[3]["status"]=="missing","Fixture semantics")
    passed("03-contract",fixtures=cases,negative=32,v1_accepted=3,metadata=VERSION)


if __name__=="__main__":
    with owner("contract"):
        previous("02-history")
        previous("02-kafka")
        samples()
