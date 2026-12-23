"""P4 is restricted to the P0 clone and a frozen P3 source."""
from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import re
from M09.common import encoded, digest
from lambda2.p3 import common as p3

base,require = p3.base,p3.require
RUN = os.environ["P4_RUN"]
require(re.fullmatch("p4[a-z0-9_]{0,13}",RUN),"Invalid trial")
OUT = p3.OUT.parent/RUN
STATE = base.STATE.parent/RUN
require(STATE.resolve()==STATE and OUT.resolve()==OUT,"Redirected trial")
frames = base.previous("04-history")["frames"]
base.previous("06-audit")
base.OUT = OUT
passed,previous,save = base.passed,base.previous,base.save
STREAM = base.OLD
CHECKPOINT = "053cd7a2383efb7185f36b40a0b7e63bfab8b974bf47ef3dddf8f23bbc5c0b83"
ROOT = "/gomo/v2/"+RUN+"/forecast"
DATABASE = "gomo_"+RUN
TOPIC = "gomo.v2."+RUN+".forecast"
G05 = STATE/"G05.sqlite"
PREPROCESS = "sparsegwn-stid-v1:masked-pair:f32:madrid:15m"


@contextmanager
def owner(name):
    base.guard()
    with (STATE/(name+".lock")).open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        yield


def predictor():
    import torch
    from M10.inference import DEFAULT_CHECKPOINT, Predictor
    torch.set_num_threads(1)
    content = DEFAULT_CHECKPOINT.read_bytes()
    require(digest(content)==CHECKPOINT and
            json.loads((OUT.parent/"cold.json").read_bytes())["files"]["model_du_bao/best_model.pt"]==CHECKPOINT,
            "Untrusted model")
    model = Predictor.from_bytes(content,"cpu")
    require((model.history,model.horizon,len(model.sensor_ids))==(12,12,4439),"Checkpoint configuration")
    return model


def immutable(path,data):
    if not path.exists():
        tmp = path.with_suffix(".tmp")
        tmp.write_bytes(data)
        os.link(tmp,path)
        tmp.unlink()
    require(path.read_bytes()==data,"Conflicting "+path.name)


def original():
    with base.ro(p3.REF) as db:
        row = db.execute("SELECT id,summary FROM forecast_release WHERE json_extract(summary,'$.stream_id')=?",
                         (STREAM,)).fetchall()
    require(len(row)==1,"Legacy forecast not unique")
    fid = row[0][0]
    folder = "/gomo/forecast/forecast_id="+fid
    content = base.get(folder+"/manifest.json")
    identity = json.loads(content)["identity"]
    require(base.get(folder+"/_FORECAST_READY").strip()==digest(content).encode() and
            digest(encoded(identity))==fid and identity["checkpoint_sha256"]==CHECKPOINT,"Legacy identity")
    return fid,identity
