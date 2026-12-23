import os
import re
import json
import time
from lambda2.p4 import common as p4
from M09.common import digest,encoded
base,require = p4.base,p4.require
RUN = os.environ["P6_RUN"]
require(re.fullmatch("p6[a-z0-9_]{0,13}",RUN),"Bad run")
OUT,STATE = p4.OUT.parent/RUN,base.STATE.parent/RUN
require(OUT.resolve()==OUT and STATE.resolve()==STATE,"Redirected trial")
base.previous("06-audit")
base.OUT = OUT.parent/"p5"
base.previous("06-audit")
base.OUT = OUT
previous,passed,save,owner = base.previous,base.passed,base.save,p4.owner
STREAM = base.OLD


def append(name,record):
    with (OUT/(name+".jsonl")).open("a") as fp:
        print(json.dumps(dict(at=time.time(),**record)),file=fp,flush=True)
