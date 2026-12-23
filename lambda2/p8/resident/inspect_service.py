"""Collect a read-only deployment report from GO-MO-P0."""
from pathlib import Path
from urllib.request import urlopen
import json,os,sqlite3,subprocess,time

if os.environ.get("WSL_DISTRO_NAME")!="GO-MO-P0":
    raise RuntimeError("Clone only")
state=Path("/var/lib/gomo-p8")
base=Path("/opt/gomo-p8/tests/runtime/lambda2_a18")

def read(path):
    return json.loads(path.read_bytes())


def system(*args):
    return subprocess.check_output(["systemctl",*args],text=True).strip()


def get(path):
    with urlopen("http://127.0.0.1:28880/api/"+path,timeout=8) as response:
        return json.load(response)


def report():
    units={}
    for unit in ("gomo-p8-worker.service","gomo-p8-feed.service","gomo-p8-serve.service","gomo-p8-watch.timer"):
        values=system("show",unit,"-p","ActiveState,MainPID,NRestarts,LastTriggerUSec")
        units[unit]=dict(line.split("=",1) for line in values.splitlines())
        if units[unit]["ActiveState"]!="active" or system("is-enabled",unit)!="enabled":
            raise RuntimeError(unit)
    runtime=get("runtime")
    d=get("status?sensor=1001&forecast_sensor=1001")
    conn=sqlite3.connect((state/"queue.db").as_uri()+"?mode=ro",uri=True)
    queue=conn.execute("SELECT name,attempts,state,run FROM queue ORDER BY rowid").fetchall()
    conn.close()
    run=next((r for _,_,s,r in reversed(queue) if s=="done"),"e2e2")
    proof=base/run
    if run!="e2e2" and read(proof/"sealed.json")["status"]!="PASS":
        raise RuntimeError("Unsealed")
    source=read(proof/"04-speed.json")
    f=read(proof/"05-sinks.json")
    if not (source["stream"]==d["observed"]["stream"]==runtime["published"] and
            d["observed"]["revision"]==180 and d["forecast"]["release"]["id"]==f["fid"]
            and d["forecast"]["release"]["rows"]==53268 and len(d["comparisons"])==3
            and all(x["state"]=="match" and x["delta"]==0 for x in d["comparisons"])):
        raise RuntimeError("Wrong publication")
    return dict(at=time.time(),units=units,runtime=runtime,queue=queue,run=run,forecast=f["fid"],
                minutes=180,points=53268,matched_hours=3,production="HOLD")


if __name__=="__main__":
    print(json.dumps(report(),indent=2))
