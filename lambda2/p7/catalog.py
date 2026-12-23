"""Durable G07 routing. Every historical ID has an independently readable V1 fallback."""
import json
import re
import pyarrow as pa
from pyarrow import orc
from M10 import batch
from lambda2.p4.model import load
from .common import STATE,STREAM,ROOT,base,p4,require,encoded,digest,read


def paths(fid):
    require(re.fullmatch("[0-9a-f]{64}",fid),"Forecast ID")
    return STATE/("fallback-"+fid+".json"),STATE/("fallback-"+fid+".orc")


def stage(doc,table):
    fid = doc["forecast_id"]
    identity = doc["identity"]
    require(digest(encoded(identity))==fid and identity["stream_id"]==STREAM,"Foreign G07 identity")
    manifest,path = paths(fid)
    sink = pa.BufferOutputStream()
    orc.write_table(table,sink,compression="snappy")
    data = sink.getvalue().to_pybytes()
    info = batch.checked_orc(data,identity,load().sensor_ids)
    p4.immutable(path,data)
    p4.immutable(manifest,encoded(dict(doc,file=info)))
    return info["sha256"]


def local(fid,reader):
    manifest,path = paths(fid)
    doc = read(manifest)
    identity = doc["identity"]
    require(digest(encoded(identity))==doc["forecast_id"]==fid and identity["stream_id"]==STREAM and
            identity["checkpoint_sha256"]==reader.version,"Invalid catalog binding")
    data = path.read_bytes()
    require(doc["file"]==batch.checked_orc(data,identity,reader.sensor_ids),"Standby archive drift")
    return data


def remote(fid,reader):
    parent = ROOT+"/forecast/forecast_id="+fid
    payload = base.get(parent+"/manifest.json")
    require(base.get(parent+"/"+batch.READY)==(digest(payload)+"\n").encode(),"G07 marker drift")
    doc = json.loads(payload)
    require(doc["forecast_id"]==fid==digest(encoded(doc["identity"])) and
            doc["identity"]["stream_id"]==STREAM and doc["identity"]["checkpoint_sha256"]==reader.version and
            doc["orc_location"]==parent+"/data","Archive path or version drift")
    data = base.get(parent+"/data/"+batch.FILE)
    require(batch.checked_orc(data,doc["identity"],reader.sensor_ids)==doc["file"],"G07 readback")
    return data


def build(ids,expected):
    require(len(ids)==len(set(ids))==5 and set(ids)==set(expected),"Incomplete G07 catalog")
    reader = load()
    fallback = {}
    for fid in ids:
        sha = digest(local(fid,reader))
        require(sha==expected[fid],"Changed G06 forecast")
        fallback[fid] = dict(id=fid,store="v1",sha=sha)
    head = ids[-1]
    require(digest(remote(head,reader))==expected[head],"Hive/V1 mismatch")
    # The four earlier IDs retain their old location even while the V2 catalog is primary.
    primary = dict(fallback)
    primary[head] = dict(fallback[head],store="v2")
    return dict(v1=fallback,v2=primary)


def check_http(api,ids,expected,owner):
    for fid in ids:
        route,_ = api.probe(fid,True)
        require(route["catalog"]==owner and route["archive"]==expected[owner][fid],"Wrong G07 reader")
