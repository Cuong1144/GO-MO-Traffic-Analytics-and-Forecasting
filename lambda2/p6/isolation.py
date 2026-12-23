"""Observe T06 and V1 without touching their units, pointers or evidence files."""
import json
import subprocess
import time
from lambda2.p2 import schema,serve
from .common import OUT,RUN,base,owner,passed,require
from .review import lines,read


def run():
    require(RUN=="p6d","Separate evidence directory only")
    live = OUT.parent/"p6c"
    baseline = read(live/"start.json")
    base.stack.configure_g01()
    now = base.stack.inspect()
    require(now["ready"] and now["services"]==baseline["services"],"V1 PID drift")
    units = {}
    for task in ("p6c-live","p6c-watch","p6c-monitor","p2-api","p6-m17"):
        raw = subprocess.check_output(["systemctl","show","gomo-v2-"+task,
            "-p","MainPID,ActiveEnterTimestamp,ActiveState,NRestarts"],text=True)
        unit = dict(line.split("=",1) for line in raw.splitlines())
        require(unit["ActiveState"]=="active" and int(unit["MainPID"])>0 and unit["NRestarts"]=="0",task)
        units[task] = unit
    ports = {}
    for p in (8767,18767,28770,28871,28872,28873):
        seen = subprocess.check_output(["ss","-lntHp","sport","=",":"+str(p)],text=True)
        require(bool(seen.strip())==(p<28871),f"Port {p}")
        if seen:
            ports[p] = seen.strip()
    require(json.loads(serve.CONFIG.read_bytes())==dict.fromkeys(serve.FEATURES,"mysql"),"Changed P2 routing")
    with schema.connect("read") as db,db.cursor() as c:
        c.execute("SELECT gen FROM publication WHERE slot=1")
        require(c.fetchone()==(2,),"Changed P2 generation")
    probes = lines(live/"watch.jsonl")
    resources = lines(live/"resources.jsonl")
    minutes = lines(live/"live.jsonl")
    latest = resources[-1]
    require(time.time()-probes[-1]["t"]<30 and time.time()-latest["at"]<90 and
            time.time()-minutes[-1]["at"]<150,"Stale telemetry")
    require(not any("error" in r for r in probes[-10:]+resources[-2:]),"Recent failure")
    positions = [x for m in latest["monitors"].values() for x in m["positions"]]
    require(len(positions)==45 and all(p[-1]==0 for p in positions) and
            all(not m["stale"] and not m["alerts"] for m in latest["monitors"].values()),"M17 or lag")
    gaps = [[a["t"],b["t"],b["t"]-a["t"]] for a,b in zip(probes,probes[1:]) if b["t"]-a["t"]>60]
    passed("isolation",services=now["services"],units=units,ports=ports,publication=2,
           minutes=len(minutes),positions=len(positions),lag=0,watch_gaps=gaps,
           historical_errors=[r for r in probes+resources if "error" in r],
           t06_evaluated=False,trial_ports_closed=True)


if __name__=="__main__":
    with owner("p6d-check"):
        run()
