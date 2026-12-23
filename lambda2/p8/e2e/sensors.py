"""Import directly from Sensors CSV + M01. No Sqoop export or database writer."""
from contextlib import closing
from datetime import datetime,timezone
from pathlib import Path
import os
import json
import sqlite3
from M03.import_sensors import rows_from_csv,FIELDS
from M03.sensor_metadata import capability_files,operating_metadata,json_bytes,sensor_rows_digest
from M16.raw import store
from lambda2.p2 import catalog
from .common import (WORK,OUT,ROOT,STREAM,N,START,base,digest,require,guard,services,save,done,p4,read)


def publish(csv,manifest,operating=None):
    data = csv.read_bytes()
    rows = rows_from_csv(data.decode("utf-8-sig"),header=True)
    source = digest(data)
    files = capability_files(manifest,source,explicit=True)
    activity = operating_metadata(operating,source,rows)
    proof = dict(files={k:digest(v) for k,v in files.items()},source=source)
    payload = json_bytes(dict(schema_version=2,fields=FIELDS,rows=rows,timezone="Europe/Madrid",
                              operating=activity,capability=proof))
    version = digest(payload)
    parent = ROOT+"/sensors/"+version
    for k,v in files.items():
        store(parent+"/"+k,v)
    store(parent+"/snapshot.json",payload)
    store(parent+"/_SENSORS_READY",version.encode())
    return dict(id=version,n=len(rows),version=version,source=source,files=proof["files"])


def snapshot(cat):
    path = ROOT+"/sensors/"+cat["id"]
    payload = base.get(path+"/snapshot.json")
    require(digest(payload)==base.get(path+"/_SENSORS_READY").decode()==cat["id"]==cat["version"],"Bad catalog")
    doc = json.loads(payload)
    require(doc["capability"]==dict(files=cat["files"],source=cat["source"]),"Changed capability")
    for k,v in cat["files"].items():
        require(digest(base.get(path+"/"+k))==v,"Capability mismatch")
    return doc


def run():
    if not WORK.exists():
        WORK.mkdir()
    guard()
    if not (OUT/"baseline.json").exists():
        save("baseline",status="PASS",services=services(),root=ROOT)
    ids = sorted(map(int,p4.predictor().sensor_ids))
    require(len(set(ids))==len(ids)==N and 1001 in ids,"Model axis")
    if not (OUT/"axis.json").exists():
        save("axis",status="PASS",ids=ids,checkpoint=p4.CHECKPOINT)
    args = (Path(os.environ["P2_PROJECT"])/"data/traffic_sensors.csv",Path("M01/coverage/manifest.json"))
    cat = publish(*args)
    require(publish(*args)==cat,"Repeat changed snapshot")
    snap = snapshot(cat)
    # Historical comparison is a separate acceptance check, never the input to the new catalog.
    ref = read(OUT.parent/"p2/02-catalog.json")["versions"]["sqoop_"+cat["source"][:24]]
    old = catalog.read(ref["id"])
    require(old["rows"]==snap["rows"] and old["operating"]==snap["operating"] and
            old["capability"]["files"]==cat["files"] and ref["n"]==cat["n"] and
            all(str(k) in snap["rows"] for k in ids),"Catalog regression")
    with closing(sqlite3.connect(WORK/"pins.sqlite")) as db:
        for t in range(START,START+180,15):
            at = datetime.fromtimestamp(t*60,timezone.utc).isoformat()
            require(catalog.pin(db,STREAM,at,cat["id"])==catalog.pin(db,STREAM,at,ref["id"])==cat["id"],"Pin")
    done("m03",catalog=cat,reference=ref["id"],pins=12,rows=sensor_rows_digest(snap["rows"]),differences=0)


if __name__=="__main__":
    run()
