"""Isolated M09 inference. M10 only sees the original immutable Clean release."""
from datetime import datetime, timedelta
import json
import math
import subprocess
import sys
from tempfile import TemporaryDirectory
from pathlib import Path
from M09.common import METRICS, SLOT, quality, wall, UPPER, FILL_REASONS
from .common import base, digest, encoded, require, passed, previous, owner, ROOT
from .storage import put

MODEL = "c7d72974ca83367eec90a91d844cdfcbc62c7eef03e7793bb01b2661b36cc302"
SOURCE = "/gomo/models/graph_wavenet/version="+MODEL


def sensors():
    doc = json.loads(base.get(SOURCE+"/manifest.json"))
    require(doc.pop("model_version")==MODEL==digest(encoded(doc)) and len(doc["sensor_ids"])==24,"Wrong M09")
    return doc["sensor_ids"]


def fixture():
    """One gap on each trained sensor, at most two sensors missing simultaneously."""
    rows = []
    for i,sid in enumerate(sensors()):
        for j in range(16):
            gap = j==2+i%12
            rows.append(dict(sensor_id=sid,stamp=wall(datetime(2022,1,9,8)+j*SLOT),
                             traffic_intensity=None if gap else 400+i*5+j,
                             sensor_occupancy=None if gap else 30,avg_speed=15,
                             read_error="N",is_interpolated="0",sensor_matched=True,max_speed=40))
    return rows


def infer(rows):
    import numpy as np
    from M09 import batch
    from M09.model import package,FILES
    from M09.common import slot
    ids = sensors()
    dates = sorted({slot(r["stamp"]) for r in rows})
    cols = {d:i for i,d in enumerate(dates)}
    values = np.zeros((2,len(ids),len(dates)))
    reasons = np.full(values.shape,"absent_row",dtype=object)
    for r in rows:
        if r["sensor_id"] not in ids:
            continue
        i,j = ids.index(r["sensor_id"]),cols[slot(r["stamp"])]
        for k,name in enumerate(METRICS):
            x = r[name]
            reasons[k,i,j] = quality(k,x,r["read_error"],r["is_interpolated"]) if r["sensor_matched"] else "unmatched"
            values[k,i,j] = x or 0
    with TemporaryDirectory() as folder:
        path = Path(folder)
        for name in (*FILES,"manifest.json"):
            (path/name).write_bytes(base.get(SOURCE+"/"+name))
        manifest,mean,std = package(path,MODEL)
        identity = dict(target_start=wall(dates[0]),target_end=wall(dates[-1]+SLOT),
                        model_version=MODEL,recovery_id=digest(encoded(rows)))
        hours = {dt.replace(minute=0):identity["recovery_id"] for dt in dates}
        records,_ = batch.infer_batch(path,manifest,(mean,std),identity,dates,hours,
                                      (values,reasons=="observed",reasons,{}))
        return records


def select(rows,enabled,timeout,command=None):
    if not enabled:
        return "disabled",[]
    try:
        result = subprocess.run(command or [sys.executable,"-B","-m","lambda2.p5.recovery","worker"],
                                input=encoded(rows),capture_output=True,check=True,timeout=timeout)
        records = json.loads(result.stdout)
        valid = set(sensors())
        keys = {(r["sensor_id"],r["stamp"]):r for r in rows}
        seen = set()
        for sid,stamp,name,value,state,reason,version,model,rid in records:
            i = METRICS.index(name)
            r = keys[sid,stamp]
            key = sid,stamp,name
            require(sid in valid and key not in seen and model==MODEL and rid==version==digest(encoded(rows))
                    and r["sensor_matched"] and state=="recovered" and reason in FILL_REASONS
                    and reason==quality(i,r[name],r["read_error"],r["is_interpolated"])
                    and 0<=float(value)<=UPPER[i],"Unsafe recovery")
            seen.add(key)
        return "success",records
    except subprocess.TimeoutExpired:
        return "timeout",[]
    except (subprocess.CalledProcessError,OSError,ValueError,KeyError,TypeError) as exc:
        print(str(exc)[:170],getattr(exc,"stderr",b"")[-500:],file=sys.stderr)
        return "error",[]


def run():
    previous("04-reports")
    rows = fixture()
    source = digest(encoded(rows))
    results = {}
    for mode,enabled,limit,cmd in [("disabled",False,30,None),("success",True,90,None),
            ("error",True,10,[sys.executable,"-c","raise SystemExit(17)"]),
            ("timeout",True,.2,[sys.executable,"-c","import time;time.sleep(30)"])]:
        reason,recovered = select(rows,enabled,limit,cmd)
        require(reason==mode and digest(encoded(rows))==source,"Unexpected fallback "+reason)
        require(len(recovered)==(48 if mode=="success" else 0),"Recovery count")
        if recovered:
            require(len({r[0] for r in recovered})==24 and
                    digest(encoded(recovered))==previous("04-reports")["model_sha"],"Recovery mismatch")
        results[mode] = dict(reason=reason,cells=len(recovered),m10=source,
                             m06="clean+recovery" if recovered else "clean")
        put(ROOT+"/m09/"+mode+".json",encoded(dict(status=results[mode],rows=recovered)))
    passed("05-recovery",model=MODEL,sensors=24,metrics=METRICS,tests=results)


if __name__=="__main__":
    if sys.argv[1:]==["worker"]:
        base.guard()
        print(json.dumps(infer(json.load(sys.stdin))))
    else:
        with owner("m09"):
            run()
