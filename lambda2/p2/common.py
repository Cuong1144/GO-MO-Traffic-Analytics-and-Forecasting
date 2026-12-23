"""All P2 experiments are local to the recovery clone."""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import time
from urllib.request import urlopen

from M00 import stack
from M00.webhdfs import request, LOCAL_ENDPOINT

OUT = Path(os.environ["P2_OUT"])
STATE = Path(os.environ["P2_STATE"])
V1 = Path(stack.DASH)
SOURCE = OUT.parent/"p0/dashboard.sqlite"
ROOT = "/gomo/v2/p2"
URL = "http://127.0.0.1:"
OLD = "sim_e2e_20261215"


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def guard():
    require(os.getenv("WSL_DISTRO_NAME")=="GO-MO-P0" and STATE.resolve()==Path("/var/lib/gomo/v2/p2")
            and (OUT.parent/"cold.json").is_file(), "Expected GO-MO-P0")
    require(Path.cwd().resolve()==(OUT.parent/"v1").resolve(), "Use frozen V1")
    units = stack.services()
    for service,port in (("gomo-kafka",9092),("gomo-namenode",19870),("gomo-stack-m11",8767)):
        pid = units[service]["pid"]
        sockets = subprocess.check_output(["ss","-lntp","sport","=",":"+str(port)],text=True)
        require(pid and f"pid={pid}," in sockets, "Check local "+service)


def sha(content):
    return hashlib.sha256(content).hexdigest()


def get(path, op="OPEN"):
    return request(LOCAL_ENDPOINT,path,op,user="gomo")


def files(path):
    return get(path,"LISTSTATUS")["FileStatuses"]["FileStatus"]


def ro(path):
    db = sqlite3.connect(path.as_uri()+"?mode=ro",uri=True,timeout=10)
    db.row_factory = sqlite3.Row
    db.execute("BEGIN")
    return db


def save(name,data):
    dst = OUT/(name+".json")
    tmp = dst.with_suffix(".tmp")
    tmp.write_text(json.dumps(data,ensure_ascii=False,indent=2))
    tmp.replace(dst)


def api(port,query=""):
    with urlopen(URL+str(port)+"/api/status?"+query,timeout=6) as response:
        return json.load(response)


def passed(stage,**kw):
    value = dict(status="PASS",at=time.time(),**kw)
    save(stage,value)
    print(stage,json.dumps(value,ensure_ascii=False)[:1050])


def previous(stage):
    data = json.loads((OUT/(stage+".json")).read_bytes())
    require(data.get("status")=="PASS",stage)
    return data
