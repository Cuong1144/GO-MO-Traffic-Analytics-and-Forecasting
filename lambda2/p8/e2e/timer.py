"""M07 timer tick. No Oozie, no dependency on G05/G06/G07. One owner per trial."""
from contextlib import closing
import fcntl
import os
import sqlite3
import subprocess
import sys
import time
from .common import (WORK,OUT,ROOT,START,STREAM,TAG,prior,check,require,read,base,digest,encoded,done,lines)
from . import ledger

DB = WORK/"schedule.sqlite"
PERIODS = [str(START+i) for i in (0,60,120)]+["DAY"]
LOG = OUT/"ticks.jsonl"
UNIT = "gomo-m07-"+TAG
FAULT = os.environ.get("E2E_TRIAL_FAULT")=="after-marker"


def progress(state,**other):
    event = dict(state=state,at=time.time(),unit=UNIT,invocation=os.environ["INVOCATION_ID"],**other)
    tmp = WORK/"timer.tmp"
    tmp.write_bytes(encoded(event))
    tmp.replace(WORK/"timer.json")
    with LOG.open("ab") as fp:
        fp.write(encoded(event).rstrip()+b"\n")
        fp.flush()
        os.fsync(fp.fileno())
    print(state,other,flush=True)


def plan():
    receipt = prior("g08-ready")
    require(receipt["cluster"]==prior("cluster")["cluster"] and
            receipt["catalog"]==prior("m03")["catalog"]["id"] and
            receipt["frames"]==prior("04-speed")["frames"] and sum(receipt["offsets"])==53268,
            "Unqualified G08 input")
    return STREAM,receipt["version"],receipt["generation"]


def verify(period,sha):
    parent = ROOT+"/m07/"+period
    manifest = base.get(parent+"/manifest.json")
    marker = parent+"/_M06_READY"
    require(digest(manifest)==sha==base.get(marker).decode(),"Changed job")
    return base.get(marker,"GETFILESTATUS")["FileStatus"]["modificationTime"]


def worker():
    from . import batch
    key = plan()
    with closing(sqlite3.connect(DB)) as db:
        def publish(period,sha,root):
            require(period in PERIODS and root==ROOT+"/m07/"+period,"Outside plan")
            stamp = verify(period,sha)
            if FAULT and period==PERIODS[0] and not (WORK/"interrupted.json").exists():
                body = encoded(dict(period=period,sha=sha,mtime=stamp))
                (WORK/"interrupted.json").write_bytes(body)
                # Test boundary after atomic HDFS commit, before the local acknowledgement.
                os._exit(75)
            ledger.confirm(db,key,period,sha,stamp)
        batch.run(publish)


def tick():
    check()
    require(UNIT+".service" in open("/proc/self/cgroup").read(),"Use the isolated systemd timer")
    if (OUT/"schedule.json").exists():
        return
    if not (OUT/"g08-ready.json").exists():
        progress("waiting")
        return
    key = plan()
    with closing(sqlite3.connect(DB)) as db:
        added = ledger.schedule(db,key,PERIODS)
        pending = ledger.claim(db,key)
        if pending:
            progress("running",pending=pending,added=added,version=key[1])
            result = subprocess.run([sys.executable,"-B","-u","-m",__spec__.name,"--worker"],timeout=540)
            if result.returncode:
                progress("retry",child=result.returncode,unacknowledged=ledger.jobs(db,key))
                if result.returncode!=75:
                    raise RuntimeError("M07 child failed")
                return
            progress("published",jobs=ledger.jobs(db,key))
            return
        output = prior("08-batch")
        jobs = ledger.jobs(db,key)
        require(len(jobs)==4 and added==0,"Duplicate schedule")
        for job in jobs:
            k = job["period"]
            require(job["state"]=="done" and job["sha"]==output["markers"][k] and
                    verify(k,job["sha"])==job["mtime"],"Published output drift")
        history = lines(LOG)
        if FAULT:
            old = read(WORK/"interrupted.json")
            require(any(j["period"]==old["period"] and j["sha"]==old["sha"] and
                        j["mtime"]==old["mtime"] for j in jobs),"Recovery rewrote a marker")
            require(any(x.get("child")==75 for x in history),"Child loss was not observed")
        progress("verified",added=added,pending=pending)
        done("schedule",unit=UNIT,key=key,jobs=jobs,fault=FAULT,duplicate=added,
             recovered=read(WORK/"interrupted.json") if FAULT else None,
             invocations=len(set(r["invocation"] for r in lines(LOG))))


if __name__=="__main__":
    if sys.argv[1:]==["--worker"]:
        worker()
    else:
        with (WORK/"schedule.lock").open("a") as lock:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            tick()
