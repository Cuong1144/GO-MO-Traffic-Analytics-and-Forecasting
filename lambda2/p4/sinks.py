"""Recover from process loss before/after SQL commit and retry G07 from its own checkpoint."""
from contextlib import closing
import json
import os
import subprocess
import sys
from M17 import state
from . import archive,serving
from .common import OUT,STATE,DATABASE,owner,passed,previous,require,save,base


def faults(name,code):
    result = subprocess.run([sys.executable,"-B","-m","lambda2.p4.sinks",name],timeout=120)
    require(result.returncode==code,"Expected process exit "+str(code))


def run():
    previous("04-transfer")
    fid = previous("01-resume")["forecast_id"]
    serving.setup()
    marker = archive.stage()
    if not (OUT/"waiting.json").exists():
        faults("hive-down",95)
        with closing(base.ro(STATE/"G07.sqlite")) as db:
            pending = db.execute("SELECT attempts,error,ready FROM registration WHERE fid=?",(fid,)).fetchone()
            require(pending[0]>=1 and pending[1]=="ConnectionRefusedError" and not pending[2]
                    and not archive.reader.exists(marker),"Missing pending state")
            save("waiting",dict(attempts=pending[0],error=pending[1],ready=False))
    print("G07 is pending")
    if not (OUT/"before-commit.json").exists():
        require(serving.visible(fid) is None,"Unexpected previous release")
        faults("before",93)
        require(serving.visible(fid) is None,"Orphan release before commit")
        save("before-commit",dict(visible=False,exit=93))
    if not (OUT/"after-commit.json").exists():
        if not serving.visible(fid):
            faults("after",94)
        when = serving.visible(fid)
        require(when and not archive.reader.exists(marker),"Serving depends on Hive")
        save("after-commit",dict(visible=True,published=when,exit=94,hive_ready=False))
    when = serving.publish()
    require(when==serving.publish() and when==json.loads((OUT/"after-commit.json").read_bytes())["published"],
            "Duplicate publication")
    print("G06 complete",when)
    require(archive.register() and archive.register(),"Registration retry")
    phases = {}
    for branch in ("G06","G07"):
        with closing(base.ro(STATE/(branch+".sqlite"))) as db:
            for row in db.execute("SELECT phase,started,finished,detail FROM p4_status WHERE fid=?",(fid,)):
                require(row[2] and row[2]>=row[1],"Missing phase")
                phases[row[0]]=dict(start=row[1],end=row[2],detail=row[3])
            require(db.execute("SELECT done FROM m16_release WHERE id=?",(fid,)).fetchone()[0]==1,
                    "Unfinished sink")
    require(phases["archive"]["end"]<=state.millis(when)<phases["registration"]["end"],"Wrong phase order")
    passed("04-sinks",forecast_id=fid,rows=53268,phases=phases,marker=marker,database=DATABASE,
           published=when,artifact_sha256=archive.reader.read(marker).decode().strip())


if __name__=="__main__":
    if len(sys.argv)==1:
        with owner("sinks"):
            run()
    elif sys.argv[1]=="hive-down":
        if not archive.register(probe=True):
            os._exit(95)
    elif sys.argv[1] in ("before","after"):
        serving.publish(sys.argv[1])
