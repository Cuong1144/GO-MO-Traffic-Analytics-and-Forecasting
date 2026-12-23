"""Checkpoint-bound metadata for consumers. Only the builder needs weights."""
from contextlib import closing
from copy import deepcopy
import json
from types import SimpleNamespace
import numpy as np

from M09.common import digest,encoded
from M11 import store
from M16 import forecast
from M17 import state
from .common import (CHECKPOINT,STATE,owner,require,passed,previous,predictor,immutable,
                     PREPROCESS,save)


def load(content=None):
    raw = (STATE/"model.json").read_bytes() if content is None else content
    pinned = (STATE/"model.sha256").read_text()
    require(digest(raw)==pinned,"Manifest digest")
    meta = json.loads(raw)
    ids = meta["sensor_ids"]
    require(meta["checkpoint_sha256"]==CHECKPOINT and meta["schema"]==1 and
            meta["model"]=="sparsegwn-stid-v1" and meta["preprocess"]==PREPROCESS and
            meta["history"]==meta["horizon"]==12 and len(ids)==len(set(ids))==4439 and
            all(type(i) is int and 0<=i<=2147483647 for i in ids) and
            digest(encoded(ids))==meta["axis"],"Invalid model manifest")
    return SimpleNamespace(version=CHECKPOINT,history=12,horizon=12,sensor_ids=np.array(ids,dtype=np.int32))


def pieces():
    return [json.loads(line) for line in (STATE/"release.jsonl").read_bytes().splitlines()]


def assemble(db,branch,fid,model):
    row = db.execute("SELECT manifest,total,received FROM m16_release WHERE branch=? AND id=?",
                     (branch,fid)).fetchone()
    require(row and row[0]==1 and row[1]==row[2],"Incomplete forecast")
    meta,table = forecast.assemble(db,branch,fid,model)
    identity = meta["identity"]
    require(identity["history"]==model.history and
            identity["sensor_metadata_version"]==previous("01-resume")["fingerprint"]["metadata"],
            "Wrong input contract")
    return meta,table


def check(branch,items,model):
    with closing(store.connect(":memory:")) as db:
        db.executescript(store.SCHEMA+state.SCHEMA)
        forecast.initialize(db)
        for item in items:
            forecast.stage(db,branch,item)
        return assemble(db,branch,items[0]["forecast_id"],model)


def corrupt(items,case):
    altered = deepcopy(items)
    if case=="checksum":
        altered[1]["checksum"]="0"*64
    if case=="manifest":
        altered[0]["identity"]["history"]=10
    if case=="id":
        # Recompute all digests, so only a check against the ordered model IDs can reject the change.
        part = altered[1]
        part["rows"][0][0]=part["rows"][1][0]
        part["checksum"]=digest(encoded(part["rows"]))
        altered[0]["identity"]["checksums"][0]=part["checksum"]
    if case=="checkpoint":
        altered[0]["identity"]["checkpoint_sha256"]="0"*64
    if case in ("id","checkpoint"):
        fid = digest(encoded(altered[0]["identity"]))
        for item in altered:
            item["forecast_id"]=fid
    return altered


def build():
    previous("02-clock")
    model = predictor()
    ids = model.sensor_ids.tolist()
    manifest = dict(schema=1,model="sparsegwn-stid-v1",checkpoint_sha256=model.version,
                    history=model.history,horizon=model.horizon,sensor_ids=ids,axis=digest(encoded(ids)),
                    preprocess=PREPROCESS)
    require(manifest["axis"]==previous("01-warm")["axis"],"G05 used a different axis")
    raw = encoded(manifest)
    immutable(STATE/"model.json",raw)
    immutable(STATE/"model.sha256",digest(raw).encode())
    handle = load()
    require(np.array_equal(handle.sensor_ids,model.sensor_ids) and model.version==handle.version
            and model.history==handle.history and model.horizon==handle.horizon,"Prediction contract")
    items = pieces()
    denied = {}
    for branch in ("G06","G07"):
        denied[branch]=[]
        for case in ("model_order","manifest","id","checksum","checkpoint"):
            try:
                if case=="model_order":
                    load(encoded(dict(manifest,sensor_ids=ids[::-1])))
                else:
                    check(branch,corrupt(items,case),handle)
            except ValueError as exc:
                denied[branch].append([case,str(exc)])
            else:
                raise AssertionError("Accepted "+case)
        one,tab = check(branch,items,handle)
        old,truth = check(branch,items,model)
        require(one==old and tab.equals(truth) and tab.num_rows==53268,"Mismatch with Predictor")
    save("model",manifest)
    passed("03-model",sha256=digest(raw),checkpoint=handle.version,history=12,horizon=12,ids=len(ids),
           rejected=denied,rows=tab.num_rows)


if __name__=="__main__":
    with owner("model"):
        build()
