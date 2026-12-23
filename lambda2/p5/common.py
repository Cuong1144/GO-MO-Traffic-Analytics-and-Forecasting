"""P5 is restricted to the P0 clone and a frozen P3 source."""
from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import re
from M09.common import encoded, digest
from lambda2.p3 import common as p3

base,require = p3.base,p3.require
RUN = os.environ["P5_RUN"]
require(re.fullmatch("p5[a-z0-9_]{0,13}",RUN),"Invalid trial")
OUT = p3.OUT.parent/RUN
STATE = base.STATE.parent/RUN
require(STATE.resolve()==STATE and OUT.resolve()==OUT,"Redirected trial")
frames = base.previous("04-history")["frames"]
base.previous("06-audit")
base.OUT = OUT.parent/"p4"
base.previous("06-audit")
base.OUT = OUT
passed,previous,save = base.passed,base.previous,base.save
STREAM = base.OLD
ROOT = "/gomo/v2/"+RUN
DATABASE = "gomo_"+RUN
TOPIC = "gomo.v2."+RUN+".traffic.15m"
GROUP = "gomo.v2."+RUN+".g08"
HOURS = sorted(set(f["t"]//60*60 for f in frames))


@contextmanager
def owner(name):
    base.guard()
    with (STATE/(name+".lock")).open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        yield
