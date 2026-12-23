"""P7 uses its own stores, ports, database, state and evidence. P2-P6 inputs are read only."""
from contextlib import contextmanager,closing
import fcntl
import json
import os
import re
import shutil
import subprocess
import time
from pathlib import Path
from lambda2.p6.common import base,p4,STREAM,require,digest,encoded

RUN = os.environ["P7_RUN"]
require(re.fullmatch("p7[a-z][a-z0-9]{0,6}",RUN),"Trial ID")
BASE = p4.OUT.parent
OUT,STATE = BASE/RUN,base.STATE.parent/RUN
require(OUT.resolve()==OUT and STATE.resolve()==STATE,"Redirected trial")
ROOT = "/gomo/v2/"+RUN
NAME = "gomo_"+RUN
CLOCK = os.environ.get("P7_CLOCK","replay")
require(CLOCK in ("wall","replay"),"Explicit clock")
PORT = 29772 if CLOCK=="wall" else 29771
SOURCE = STATE.parent/"p6/fast.sqlite"
V1,V2 = STATE/"v1.sqlite",STATE/"v2.sqlite"
LOG = STATE/"publication.sqlite"
SNAP = "sqoop_daa556f2647ede7977bd2b0c"
CAT = json.loads((BASE/"p2/02-catalog.json").read_bytes())["versions"][SNAP]
ROWS = [json.loads(r) for r in (BASE/"p6/fast.jsonl").read_bytes().splitlines()]
START = ROWS[0]["t"]
require(len(ROWS)==180 and START%60==0 and all(r["t"]==i+START for i,r in enumerate(ROWS)),"Time grid")


def read(path):
    return json.loads(path.read_bytes())


def previous(name):
    doc = read(OUT/(name+".json"))
    require(doc["status"]=="PASS" and doc["run"]==RUN and doc["clock"]==CLOCK,name)
    return doc


def save(name,**kw):
    doc = dict(run=RUN,clock=CLOCK,at=time.time(),**kw)
    dst = OUT/(name+".json")
    tmp = dst.with_suffix(".tmp")
    tmp.write_bytes(json.dumps(doc,indent=2,ensure_ascii=False).encode())
    tmp.replace(dst)


def passed(name,**kw):
    save(name,status="PASS",**kw)
    print(name,"PASS",str(kw)[:260],flush=True)


def event(name,**kw):
    with (OUT/(name+".jsonl")).open("a") as f:
        print(json.dumps(dict(at=time.time(),**kw)),file=f,flush=True)


def safety():
    require(shutil.disk_usage(OUT).free>12*1024**3 and shutil.disk_usage(STATE).free>12*1024**3,"Disk reserve")
    avail = int(Path("/proc/meminfo").read_text().split("MemAvailable:")[1].split()[0])
    require(avail>1200*1024,"Memory reserve")
    require(not (OUT/"stop").exists(),"Local stop requested")


def baseline():
    if re.fullmatch("p7s[0-9]+",RUN):
        from lambda2.p6.short import recovered_services
        return "p6f",recovered_services()
    if RUN=="p7e":
        return "p6f",read(BASE/"p6f/start.json")["services"]
    if (BASE/"p6e/start.json").exists():
        return "p6e",read(BASE/"p6e/start.json")["services"]
    return "p6c",read(BASE/"p6d/isolation.json")["services"]


def services():
    base.guard()
    trial,expected = baseline()
    base.stack.configure_g01()
    now = base.stack.inspect()
    require(now["ready"] and now["services"]==expected,"V1 service change")
    units = {}
    for name in (trial+"-live",trial+"-monitor",trial+"-watch","p6-m17","p2-api"):
        info = subprocess.check_output(["systemctl","show","gomo-v2-"+name,
                  "-p","ActiveState,MainPID,NRestarts"],text=True)
        data = dict(x.split("=",1) for x in info.splitlines())
        units[name] = data
    for port,n in [(8767,21),(18767,24)]:
        m = base.api(port,"stream="+STREAM)["monitor"]
        require(not m["alerts"] and not m["stale"] and len(m["partitions"])==n and
                all(x["lag"]==0 for x in m["partitions"]),"Unhealthy backend")
    for name in ("p6-m17","p2-api"):
        require(units[name]["ActiveState"]=="active" and units[name]["NRestarts"]=="0","Shared service restart")
    return dict(v1=now["services"],units=units,trial=trial)


def stable_services(start,now):
    require(now["v1"]==start["v1"] and now["trial"]==start.get("trial","p6c"),"V1 or T06 changed")
    for k,v in start["units"].items():
        if now["units"][k]==v:
            continue
        # A 24 h T06 trial may end before the final P7 step. Never waive a V1/API change.
        trial = now["trial"]
        require(k.startswith(trial+"-") and now["units"][k]["ActiveState"]=="inactive" and
                (BASE/trial/"07-audit.json").is_file() and read(BASE/trial/"07-audit.json").get("finished"),
                "Unexpected service change: "+k)


@contextmanager
def owner():
    base.guard()
    safety()
    with (STATE/"run.lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        yield
