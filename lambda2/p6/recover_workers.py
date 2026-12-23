"""Time first real work and catch-up in fresh P3/P4 processes on dedicated topics."""
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from unittest.mock import patch

from lambda2.p2 import common as base

clock = time.monotonic
run = os.environ["P6_RUN"]
base.require(run=="p6d" and os.environ["WSL_DISTRO_NAME"]=="GO-MO-P0","Only p6d")
out = base.OUT.parent/run
os.environ["P4_RUN"] = "p4_"+run
branch = sys.argv[1]
if branch=="G02":
    os.environ["P3_RUN"] = "p3_"+run
    from lambda2.p3 import common as phase,transport as wire
else:
    from lambda2.p4 import common as phase,wire


def restart(name):
    start = clock()
    subprocess.run([sys.executable,"-B","-m",__spec__.name,name,str(start)],check=True,timeout=160)
    data = json.loads((out/(name+".json")).read_bytes())
    base.require(data["ready_s"]<60 and data["catchup_s"]>0,name+" timing")
    return {int(p):n for p,n in data["offsets"].items()}


def child(start):
    first = None
    def ready():
        nonlocal first
        if first is None:
            first = clock()

    offsets = {}
    if branch in ("G02","G06","G07"):
        class Measured(wire.Consumer):
            def consume(self,*args,**kw):
                records = super().consume(*args,**kw)
                if records and not records[0].error():
                    ready()
                return records

            def poll(self,*args,**kw):
                msg = super().poll(*args,**kw)
                if msg is not None and not msg.error():
                    ready()
                return msg
        with patch.object(wire,"Consumer",Measured):
            offsets = wire.g02(False) if branch=="G02" else wire.receive(branch)
        end = clock()
        base.require(wire.admin.offsets(wire.admin.connect(),wire.route(branch))==offsets,"Broker offset drift")
    elif branch=="G05":
        from lambda2.p4 import resume
        stage = resume.stage
        def accept(db,net,tick):
            ready()
            return stage(db,net,tick)
        advance = resume.Network.advance
        end = None
        def advance_once(*args,**kwargs):
            nonlocal end
            for item in advance(*args,**kwargs):
                if item["state"]=="queued":
                    end = clock()
                yield item
        with phase.owner("G05"),patch.object(resume,"stage",accept),patch.object(resume.Network,"advance",advance_once):
            resume.run()
        base.require(phase.previous("01-resume")["different"]==0,"G05 points")
    elif branch=="Hive":
        from lambda2.p4 import archive
        assemble = archive.model.assemble
        def receive(*args):
            ready()
            return assemble(*args)
        with patch.object(archive.model,"assemble",receive):
            base.require(archive.register(),"G07 registration failed")
        end = clock()
    else:
        raise ValueError(branch)
    base.require(first and end and start<first<end,"Incomplete timings")
    data = dict(worker=branch,pid=os.getpid(),ready_s=first-start,catchup_s=end-first,
                total_s=end-start,offsets=offsets,at=time.time())
    with (out/(branch+".json")).open("x") as f:
        json.dump(data,f,indent=2)
    print(data,flush=True)


def parent():
    phase.STATE.mkdir(mode=0o700,exist_ok=True)
    phase.OUT.mkdir(exist_ok=True)
    base.guard()
    if branch=="G02":
        with phase.owner("transport"),patch.object(wire,"g02",lambda crash: restart("G02")):
            wire.probe()
    elif branch=="G05":
        restart(branch)
    elif branch=="transfer":
        from lambda2.p4 import transfer
        with phase.owner("transfer"),patch.object(wire,"receive",restart):
            transfer.run()
    elif branch=="sinks":
        from lambda2.p4 import sinks
        register = sinks.archive.register
        def retry():
            if not (out/"Hive.json").exists():
                restart("Hive")
                return True
            return register()
        with phase.owner("sinks"),patch.object(sinks.archive,"register",retry):
            sinks.run()
    else:
        raise ValueError(branch)


if __name__=="__main__":
    if len(sys.argv)==3:
        child(float(sys.argv[2]))
    else:
        parent()
