"""Finite dual-reader replay. No production producer or consumer offsets."""
from collections import defaultdict, deque
from contextlib import closing
from itertools import groupby
import json
import os
import resource
import shutil
import sys
import time
import numpy as np
from M11 import store
from M13.events import FIELDS, encode
from M14.clean import clean
from M14.windows import timestamp, quarter
from M15.window import Network
from M16 import forecast
from lambda2.p3 import ring,contract
from .common import STATE,OUT,STREAM,base,p4,owner,require,passed,append,digest,encoded

START = p4.frames[0]["t"]
clock = time.monotonic


def batches(src,cycles):
    for cycle in range(cycles):
        records = src.execute("""SELECT hour,minute,p,off,raw FROM journal
          WHERE archived=1 AND stream=? ORDER BY hour,minute,sid,off""",(STREAM,))
        count = 0
        for _,group in groupby(records,lambda r:tuple(r[:2])):
            yield cycle,list(group)
            count+=1
        require(count==180,"Missing source minute")


def decode(group,t,cycle,positions):
    unique = {}
    for _,_,p,off,body in group:
        raw = json.loads(body)
        sid = raw["sensor_id"]
        require(raw["event_time"]==timestamp(t-180*cycle).isoformat(),"Minute drift")
        positions[p]+=1
        if sid in unique:
            require(unique[sid]["event_id"]==raw["event_id"],"Conflicting duplicate")
            continue
        unique[sid] = raw
    result = []
    for sid,raw in sorted(unique.items()):
        if cycle:
            raw["event_time"] = timestamp(t).isoformat()
            raw["event_id"] = digest(encode({k:v for k,v in raw.items() if k not in ("event_id","ingested_at")}))
        result.append(clean(raw,str(sid).encode()))
    return result


def w2(net,db,groups,t,cycle,idx):
    versions,legacy = [],[]
    start = t-14
    with db:
        for sid,items in sorted(groups.items()):
            d = contract.build(STREAM,sid,start,1,items)
            old = quarter(STREAM,start,[dict(sid=sid,eid=x["event_id"],step=1,flow=x[FIELDS[0]],
                          occ=x[FIELDS[1]],speed=x[FIELDS[2]]) for x in items],0)
            projected = contract.legacy(d)
            require(projected==old,"V1/V2 W2 mismatch")
            versions.append(d["event_id"])
            legacy.append(old["event_id"])
            net.stage(projected,str(sid).encode(),sid%3,int(time.time()*1000))
    if not cycle:
        require(contract.digest(versions)==p4.frames[idx]["v2"] and contract.digest(legacy)==p4.frames[idx]["v1"],
                "W2 differs from P3")
    closed = clock()
    info, = list(net.advance(STREAM,0))
    if idx<11:
        require(info["state"]=="warming","Early W3")
        return dict(w2=contract.digest(versions),warming=True)
    require(info["state"]=="queued","Missed forecast "+str(info))
    fid = info["forecast_id"]
    parts = db.execute("SELECT payload FROM g05_out WHERE k=? ORDER BY id",(fid,)).fetchall()
    require(len(parts)==28,"Bad forecast envelope")
    with db:
        for row in parts:
            forecast.stage(db,"G06",json.loads(row[0]))
    forecast.drain(db,"G06",net.model)
    elapsed = clock()-closed
    require(db.execute("SELECT count(*) FROM forecast_point WHERE id=?",(fid,)).fetchone()[0]==53268,
            "Incomplete G06")
    return dict(w2=contract.digest(versions),fid=fid,g06_s=elapsed)


def run(mode,observe=None):
    count,speed = {"fast":(180,45),"live":(1440,1),"pilot":(15,45),
                   "day":(1440,45),"hour":(225,45)}[mode]
    if mode in ("day","hour"):
        require(observe is not None,"Use the isolated short runner")
    measured = None
    path = STATE/(mode+".sqlite")
    require(not path.exists() and not (OUT/(mode+".jsonl")).exists(),"New trial required")
    model = p4.predictor()
    ids = sorted(map(int,model.sensor_ids))
    store.initialize(path)
    with closing(store.connect(path)) as db,closing(base.ro(base.STATE/"raw.sqlite")) as src:
        if mode=="day":
            # Only the disposable accelerated replay may batch its disk flushes.
            # Recovery and the 1x observation keep the original durability settings.
            db.execute("PRAGMA cache_size=-131072")
            db.execute("PRAGMA synchronous=NORMAL")
            db.execute("PRAGMA wal_autocheckpoint=8192")
        net = Network(db,model,.8)
        forecast.initialize(db)
        ring.init(db)
        reader = ring.Ring(db,STREAM,ids)
        groups = defaultdict(list)
        totals = deque(maxlen=60)
        positions = {0:0,1:0,2:0}
        first = None
        for i,(cycle,group) in zip(range(count),batches(src,(count+179)//180)):
            if first is None:
                first = clock()
            if mode=="hour" and i==165:
                measured = clock()
                observe.start()
            if measured is not None:
                # The VM's monotonic clock can drift from wall time. Keep the
                # publication cadence on the same clock as M17 and P7.
                due = observe.wait_until((i-165)*60)
            else:
                due = first+i*60/speed
                time.sleep(max(0,due-clock()))
            if observe:
                observe.check()
                if mode=="day":
                    observe.yield_disk()
            require(shutil.disk_usage(str(OUT)).free>10*1024**3 and not (OUT/"stop").exists(),"Disk reserve or stop")
            t = START+i
            arrived = clock()
            items = decode(group,t,cycle,positions)
            require([r["sensor_id"] for r in items]==ids,"Incomplete axis")
            samples = [(r["sensor_id"],*[r[k] for k in FIELDS]) for r in items]
            version = digest(encode(samples))
            meta = dict(stream=STREAM,event=timestamp(t).isoformat(),day_madrid=ring.day(t),checksum=version,
                        source="kafka",marker=f"p6:{t}",quality=dict(expected_sensors=4439,received_sensors=4439))
            ready = clock()
            with db:
                db.execute("BEGIN IMMEDIATE")
                values = reader.advance(db,t,ring.frame(ids,items),positions)
            v2 = clock()
            require(store.apply_minute(db,meta,samples)==i+1,"V1 revision")
            v1 = clock()
            totals.append(values[0])
            for j,width in enumerate(ring.SIZES):
                require(np.array_equal(values[j+1],np.sum(list(totals)[-width:],axis=0)),"Wrong rolling sum")
            require(tuple(values[-1,-1])==tuple(db.execute("SELECT "+store.TOTAL_COLUMNS+
                    " FROM observed_total WHERE stream=? AND day=? AND sid=-1",(STREAM,ring.day(t))).fetchone()),
                    "Daily mismatch")
            for item in items:
                groups[item["sensor_id"]].append(item)
            metrics = dict(i=i,t=t,raw=len(group),unique=len(items),positions=positions,sha=version,
                           arrival_s=arrived-due,w1_s=v2-ready,from_raw_s=v2-arrived,from_boundary_s=v2-due,
                           v1_s=v1-v2,day=ring.day(t))
            if i%15==14:
                metrics.update(w2(net,db,groups,t,cycle,i//15))
                metrics["quarter_end_s"]=clock()-due
                groups.clear()
            metrics.update(cpu=time.process_time(),peak_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                           db_bytes=path.stat().st_size,io=open("/proc/self/io").read().splitlines()[:6])
            append(mode,metrics)
        if measured is not None:
            observe.wait_until(3600)
            observe.check()
        if speed==1:
            time.sleep(max(0,first+86400-clock()))
        lines = [json.loads(x) for x in (OUT/(mode+".jsonl")).read_text().splitlines()]
        times = [r["g06_s"] for r in lines if "fid" in r]
        n = db.execute("SELECT count(*) FROM observation").fetchone()[0]
        require(n==count*4439 and len(times)==max(0,count//15-11) and
                sum("w2" in r for r in lines)==count//15,"Totals")
        if count%180==0:
            require(sum(positions.values())==803459*(count//180),"Raw totals")
        if observe:
            observe.finish(lines,n,first,measured)
            return
        passed(mode,seconds=clock()-first,speed=speed,minutes=count,raw=sum(positions.values()),keys=n,
               w2=count//15,w2_keys=4439*(count//15),forecasts=len(times),positions=positions,
               w1_p95=float(np.percentile([r["w1_s"] for r in lines],95)),
               g06_p95=float(np.percentile(times,95)) if times else None)


if __name__=="__main__":
    with owner("replay-"+sys.argv[1]):
        run(sys.argv[1])
