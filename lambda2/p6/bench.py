"""Compare identical W1 keys, historical forecasts and incremental resource cost."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
import os
from pathlib import Path
import resource
import sqlite3
import subprocess
import sys
import time
import numpy as np
from M11 import store
from M14.windows import timestamp
from lambda2.p3 import ring
from .common import base,STREAM,STATE,OUT,RUN,p4,owner,require,previous,passed,save
from .verify import status,QUERY
from .switch import point_hash

clock = time.monotonic


def view():
    def query(port):
        begin = clock()
        data = status(port,QUERY)
        return (clock()-begin)*1000,data["observed"]["latest"]["checksum"],data["forecast"]["release"]["id"]
    stats = {}
    with ThreadPoolExecutor(4) as pool:
        for clients in (1,2):
            for port in (8767,18767):
                values = []
                for _ in range(8):
                    values.extend(pool.map(query,[port]*clients))
                require(len(set(row[1:] for row in values))==1,"Unstable results")
                stats[f"{port}/{clients}"] = dict(n=len(values),p95_ms=float(np.percentile([x[0] for x in values],95)),
                                                minute=values[0][1],forecast=values[0][2])
    require(len({(r["minute"],r["forecast"]) for r in stats.values()})==1,"M11 drift")
    return stats


def live():
    with closing(base.ro(STATE/"fast.sqlite")) as src,closing(base.ro(p4.p3.REF)) as original:
        n = 0
        days = {}
        for t,body in src.execute("SELECT t,body FROM outbox ORDER BY t"):
            meta,values = ring.unpack(body)
            event = timestamp(t).isoformat()
            sql = "SELECT sid,flow,occupancy,speed FROM observation WHERE stream=? AND event=? ORDER BY sid"
            rows = list(map(tuple,src.execute(sql,(STREAM,event))))
            ref = list(map(tuple,original.execute(sql,(STREAM,event))))
            require(rows==ref and len(rows)==4439,"Observation mismatch")
            projected = [(sid,*[x[j] if x[j+1] else None for j in (1,3,5)])
                         for sid,x in zip(meta["ids"],values[0,:-1],strict=True)]
            require(rows==projected,"W1 key/value mismatch")
            days.setdefault(meta["day"],np.zeros_like(values[0]))
            days[meta["day"]]+=values[0]
            require(np.array_equal(days[meta["day"]],values[-1]),"Day drift")
            n+=len(rows)
        require(n==799020,"Wrong total")
        fid = src.execute("SELECT id FROM forecast_release").fetchone()[0]
        old = json.loads((OUT.parent/"p4/01-resume.json").read_bytes())["forecast_id"]
        cols = "SELECT sid,horizon,target,flow,occupancy FROM forecast_point WHERE id=? ORDER BY sid,horizon"
        left = list(map(tuple,src.execute(cols,(fid,))))
        right = list(map(tuple,original.execute(cols,(old,))))
        require(left==right and len(left)==53268,"Forecast drift")
    path = STATE/"lock-test.sqlite"
    store.initialize(path)
    with closing(store.connect(path)) as a,closing(store.connect(path)) as b:
        a.execute("BEGIN IMMEDIATE")
        b.execute("PRAGMA busy_timeout=100")
        start = clock()
        try:
            b.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as exc:
            require("locked" in str(exc),"Wrong failure")
        else:
            raise ValueError("No lock")
        delay = clock()-start
        a.rollback()
        b.execute("BEGIN IMMEDIATE")
        b.rollback()
    return dict(keys=n,forecasts=len(left),lock_s=delay,retry=True)


def run():
    previous("02-routing")
    stats = {}
    for mode in ("view","live","batch"):
        start = clock()
        cmd = [sys.executable,"-B","-m","lambda2.p6.bench",mode]
        if mode=="batch":
            cmd = ["bash",str(OUT.parents[3]/"lambda2/p4/run.sh"),"batch"]
        with subprocess.Popen(cmd,env=dict(os.environ,P4_RUN="p4_"+RUN if mode=="batch" else "p4")) as proc:
            _,exitcode,usage = os.wait4(proc.pid,0)
            proc.returncode = os.waitstatus_to_exitcode(exitcode)
            require(proc.returncode==0,"Failed "+mode)
        stats[mode] = dict(seconds=clock()-start,user_s=usage.ru_utime,system_s=usage.ru_stime,
                           peak_kib=usage.ru_maxrss,read_blocks=usage.ru_inblock,write_blocks=usage.ru_oublock)
    passed("04-bench",stats=stats,view=previous("view"),live=previous("points"))


if __name__=="__main__":
    if sys.argv[1:]==["view"]:
        passed("view",results=view())
    elif sys.argv[1:]==["live"]:
        passed("points",**live())
    else:
        with owner("bench"):
            run()
