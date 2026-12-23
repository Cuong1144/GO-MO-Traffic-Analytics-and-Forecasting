"""Confine the P3 finite replay to a single, named clone trial."""
from contextlib import contextmanager
import fcntl
import json
import os
import re
from lambda2.p2 import common as base

require = base.require
RUN = os.environ["P3_RUN"]
require(re.fullmatch("p3[a-z0-9_]{0,15}",RUN),"P3 trial name")
OUT = base.OUT.parent/RUN
STATE = base.STATE.parent/RUN
PREFIX = "gomo.v2."+RUN+"."
require(STATE.resolve()==STATE and OUT.resolve()==OUT,"Redirected trial")
reference = base.previous("04-sync")
require(base.previous("05-api")["generation"]==reference["generation"],"P2 API not verified")
REF = base.STATE/reference["reference"]
base.OUT = OUT
passed, previous, save = base.passed, base.previous, base.save


@contextmanager
def owner(name):
    base.guard()
    with (STATE/(name+".lock")).open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        yield


def read(name):
    return json.loads((OUT/(name+".json")).read_bytes())
