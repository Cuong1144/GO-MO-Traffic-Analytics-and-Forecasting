from datetime import datetime,timezone
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import time
from lambda2.p6.common import OUT,STATE,base,p4,require,digest,encoded
from lambda2.p6.review import read,lines,percentile

RUN = os.environ["E2E_RUN"]
require(os.environ["WSL_DISTRO_NAME"]=="GO-MO-P0" and re.fullmatch("e2e[1-9][0-9]{0,3}",RUN),"Clone only")
WORK = STATE.parent/RUN
OUT = OUT.parent/RUN
require(WORK.resolve()==WORK and OUT.resolve()==OUT and Path.cwd()==OUT.parent/"v1","Bad path")
HOST = read(OUT/"host.json")
require(HOST["run"]==RUN and HOST["short"]=="PASS" and HOST["production"]=="HOLD"
        and HOST["promote"] is False and HOST["retire"] is False and
        re.fullmatch("[0-9a-f]{8}",HOST["nonce"]),"No preflight")
TAG = RUN+"_"+HOST["nonce"]
STREAM = ("sensor_" if "feed" in HOST else "sim_")+TAG
ROOT = "/gomo/v2/"+TAG
START = int(datetime(2022,1,10,9,tzinfo=timezone.utc).timestamp())//60
if "feed" in HOST:
    START = int(HOST["feed"]["start"])
N = 4439


def services():
    result = {}
    for unit in ("gomo-kafka","gomo-namenode","gomo-datanode","gomo-oozie","mysql","gomo-stack-m11","gomo-v2-p2-api"):
        output = subprocess.check_output(["systemctl","show",unit,"-p","MainPID,ActiveState,NRestarts"],text=True)
        result[unit] = dict(line.split("=",1) for line in output.splitlines())
    require(all(result[u]["ActiveState"]=="active" for u in ("gomo-kafka","gomo-namenode","gomo-datanode")),
            "Missing infrastructure")
    reader = STATE.parent/"p2-api/readers.json"
    if not reader.exists() and OUT.parent==Path("/opt/gomo-p8/tests/runtime/lambda2_a18"):
        require(result["gomo-v2-p2-api"]["ActiveState"]=="inactive","Missing active reader configuration")
        result["reader"] = None
    else:
        result["reader"] = digest(reader.read_bytes())
    return result


def guard():
    require(not (OUT/"stop").exists() and min(shutil.disk_usage(p).free for p in (OUT,WORK))>12*2**30
            and int(Path("/proc/meminfo").read_text().split("MemAvailable:")[1].split()[0])>1800000,"Stop or reserve")


def save(name,**kw):
    dest = OUT/(name+".json")
    require(not dest.exists(),"Already completed "+name)
    with dest.open("x") as f:
        json.dump(dict(run=RUN,stream=STREAM,at=time.time(),**kw),f,indent=2,allow_nan=False)


def prior(name):
    d = read(OUT/(name+".json"))
    require(d["run"]==RUN and d["stream"]==STREAM and d["status"]=="PASS","Stage "+name)
    return d


def check():
    guard()
    require(services()==prior("baseline")["services"],"Infrastructure drift")


def done(name,**kw):
    check()
    save(name,status="PASS",**kw)
    print("PASS",name,flush=True)
