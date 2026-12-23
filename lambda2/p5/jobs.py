"""Finite M07 catch-up scanner. One local owner; HDFS commit is the source of truth."""
from contextlib import closing
import json
import os
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from .common import (STATE, ROOT, HOURS, STREAM, require, previous, passed, owner, base, digest, encoded)
from .storage import local, put, read
from . import reports, recovery

DB = STATE/"m07.sqlite"
PERIODS = [str(h) for h in HOURS]+["DAY"]
GEN = 1


def plan():
    previous("05-recovery")
    clean = previous("02-clean")["hours"]
    checked = previous("03-reconcile")["hours"]
    result = previous("04-reports")["artifacts"]
    for h in HOURS:
        proof = base.get(f"{ROOT}/m08/{h}.json")
        require(digest(proof)==checked[str(h)]["sha"] and
                digest(encoded(json.loads(proof)["clean"]))==clean[str(h)],"M08 changed")
    for artifact in result.values():
        require(artifact["path"]==ROOT+"/m06/staging/"+artifact["sha"]+".json" and
                digest(base.get(artifact["path"]))==artifact["sha"],"Report drift")
    return dict(stream=STREAM,clean=clean,artifacts=result,policy="clean",generation=GEN,
                sql=digest(Path(reports.__file__).with_suffix(".hql").read_bytes()))


def connect():
    db = sqlite3.connect(DB,timeout=10)
    db.executescript("""
    PRAGMA journal_mode=WAL;
    PRAGMA synchronous=FULL;
    CREATE TABLE IF NOT EXISTS jobs(stream,period,version,generation,state,attempts,proof,error,
      PRIMARY KEY(stream,period,version,generation));
    CREATE TABLE IF NOT EXISTS log(at,period,version,action);
    CREATE TABLE IF NOT EXISTS forecasts(stream,period,clean,state,PRIMARY KEY(stream,period,clean));
    """)
    return db


def schedule(db,info):
    version = digest(encoded(info))
    with db:
        for period in PERIODS:
            db.execute("INSERT OR IGNORE INTO jobs VALUES(?,?,?,?,'pending',0,NULL,NULL)",(STREAM,period,version,GEN))
            if period!="DAY":
                db.execute("INSERT OR IGNORE INTO forecasts VALUES(?,?,?,'pending')",
                           (STREAM,period,info["clean"][period]))
    return version


def forecast_failure(db):
    # Test-only destination. The forecast queue contains Clean references exclusively.
    result = subprocess.run([sys.executable,"-c","raise SystemExit(10)"])
    require(result.returncode==10,"M10 fault injection")
    with db:
        db.execute("UPDATE forecasts SET state='failed:10' WHERE state='pending'")


def batch():
    rows = reports.archive_rows()
    reason,records = recovery.select(rows,False,30)
    require((reason,records)==("disabled",[]),"Unexpected recovered source")
    actual = reports.compare(rows,reports.execute(rows),None)
    require(actual["artifacts"]==previous("04-reports")["artifacts"],"Independent M06 execution changed")
    print("Clean-only M06 verified",len(rows))


def location(version,period):
    return f"{ROOT}/m07/{STREAM}/{version}/g{GEN}/{period}"


def document(info,period):
    totals = json.loads(base.get(info["artifacts"]["coverage"]["path"]))
    key = "DAY" if period=="DAY" else str(int(period)//60)
    rows = [row for row in totals if row[0]==key]
    require(len(rows)==3,"Missing hourly totals")
    return encoded(dict(plan=info,period=period,totals=rows,m09="disabled",
                        madrid=local(HOURS[0]).date().isoformat() if period=="DAY" else local(int(period)).isoformat()))


def validate(path,payload):
    marker = path+"/_M06_READY"
    require(base.get(path+"/manifest.json")==payload and base.get(marker)==digest(payload).encode()+b"\n",
            "Invalid published result")
    return base.get(marker,"GETFILESTATUS")["FileStatus"]["modificationTime"]


def scan(fault=None):
    with owner("m07"),closing(connect()) as db:
        info = plan()
        version = schedule(db,info)
        pending = db.execute("SELECT period,state FROM jobs WHERE version=? AND state!='done' ORDER BY period",
                             (version,)).fetchall()
        if fault=="lost":
            forecast_failure(db)
        for i,(period,old) in enumerate(pending):
            path = location(version,period)
            payload = document(info,period)
            with db:
                db.execute("UPDATE jobs SET state='running',attempts=attempts+1 WHERE version=? AND period=?",
                           (version,period))
                db.execute("INSERT INTO log VALUES(?,?,?,?)",(time.time(),period,version,"claim:"+old))
            if fault=="lost":
                os._exit(91)
            try:
                if i==0:
                    command = ([sys.executable,"-c","raise SystemExit(23)"] if fault=="child" else
                               [sys.executable,"-B","-m","lambda2.p5.jobs","batch"])
                    subprocess.run(command,check=True,timeout=360)
                put(path+"/manifest.json",payload)
                if fault=="partial":
                    os._exit(92)
                put(path+"/_M06_READY",digest(payload).encode()+b"\n")
                if fault=="marker":
                    os._exit(93)
                validate(path,payload)
            except Exception as exc:
                with db:
                    db.execute("UPDATE jobs SET state='retry',error=? WHERE version=? AND period=?",
                               (str(exc),version,period))
                raise
            with db:
                db.execute("UPDATE jobs SET state='done',proof=?,error=NULL WHERE version=? AND period=?",
                           (digest(payload),version,period))
                db.execute("INSERT INTO log VALUES(?,?,?,?)",(time.time(),period,version,"done"))
        markers = {p:validate(location(version,p),document(info,p)) for p in PERIODS}
        if pending:
            passed("06-scan",version=version,markers=markers,completed=len(pending),timer=os.getenv("INVOCATION_ID"))
        print("M07 completed",len(pending))
        return markers


if __name__=="__main__":
    action = sys.argv[1:] or ["scan"]
    require(len(action)==1 and action[0] in ("batch","lost","child","partial","marker","scan"),"Invalid mode")
    if action[0]=="batch":
        with owner("sql"):
            batch()
    else:
        scan(action[0])
