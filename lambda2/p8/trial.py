"""One bounded P8 stage per transient cgroup on GO-MO-P0."""
from contextlib import closing
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import threading
import time
from urllib.request import urlopen

from lambda2.p6.common import base, STATE, OUT, STREAM, p4, digest, require
from lambda2.p6.review import read
from lambda2.p6.short import baseline, probe

STEPS = ("start","kafka","orc","r0","r1","r2","r3","r4","finish")


def write(path,data):
    with path.open("x") as f:
        json.dump(data,f,indent=2,allow_nan=False)


def schedules():
    counts = {}
    names = []
    for kind in ("wf","coord","bundle"):
        url = base.URL+"11000/oozie/v2/jobs?user.name=gomo&jobtype="+kind+"&filter=status%3DRUNNING"
        with urlopen(url,timeout=10) as response:
            doc = json.load(response)
            counts[kind] = doc["total"]
            if kind=="coord":
                for item in doc.get("coordinatorjobs",[]):
                    names.append({key:item[key] for key in ("coordJobName","appName","status","frequency",
                        "timeUnit","nextMaterializedTime","coordJobId") if key in item})
    for item in names:
        ident = item.get("coordJobId","")
        if re.fullmatch("[a-zA-Z0-9_-]+",ident):
            url = base.URL+"11000/oozie/v2/job/"+ident+"?user.name=gomo&len=1&order=desc"
            with urlopen(url,timeout=10) as response:
                details = json.load(response)
            item["schedule"] = {k:details.get(k) for k in ("startTime","endTime","lastActionTime","nextMaterializedTime")}
            item["sample"] = [{k:row.get(k) for k in ("actionNumber","status","nominalTime")}
                              for row in details.get("actions",[])[:1]]
    pattern = r"gomo|go-mo|oozie|flume|sqoop|\bpig\b|BTLBigdata"
    timers = subprocess.check_output(["systemctl","list-timers","--all","--no-pager"],text=True)
    cron = [f for root in (Path("/etc"),Path("/var/spool")) for folder in root.glob("cron*")
            for f in ([folder] if folder.is_file() else folder.rglob("*")) if f.is_file()]
    return dict(running=counts,coordinators=names,timers=[t.split()[-2:] for t in timers.splitlines() if re.search(pattern,t,re.I)],
                cron=[str(f) for f in cron if re.search(pattern,f.read_text(errors="replace"),re.I)],
                cron_files=len(cron),retire=False)


def inventory_orc(check):
    import pyarrow as pa
    import pyarrow.orc as orc
    releases = read(OUT.parent/"p5/02-clean.json")["hours"]
    result = []
    for key,sha in sorted(releases.items()):
        check()
        h = int(key)
        root = f"/gomo/v2/p5/clean/stream={STREAM}/utc={h}"
        meta = base.get(root+"/manifest.json")
        doc = json.loads(meta)
        require(digest(meta)==sha==base.get(root+"/_CLEAN_READY").strip().decode()
                and doc["utc"]==[h,h+60] and doc["stream"]==STREAM and doc["status"]=="qualified","P5 receipt")
        row, = base.files(root+"/data")
        require(row["type"]=="FILE" and row["pathSuffix"]=="part.orc" and
                doc["file"]==root+"/data/part.orc","Check compaction plan")
        start = time.monotonic()
        payload = base.get(doc["file"])
        file = orc.ORCFile(pa.BufferReader(payload))
        data = file.read()
        keys = set(zip(data["sensor_id"].to_pylist(),data["t"].to_pylist()))
        require(digest(payload)==doc["sha256"] and len(payload)==row["length"] and
                file.compression.upper()=="SNAPPY" and data.num_rows==len(keys)==doc["rows"]==17756
                and all(h<=t<h+60 and t%15==0 for _,t in keys) and len({s for s,_ in keys})==4439,"ORC data")
        result.append(dict(hour=h,sha=doc["sha256"],bytes=len(payload),rows=len(keys),files=1,
                           schema=digest(str(data.schema).encode()),read_s=time.monotonic()-start))
    require(len(result)==3 and len({r["schema"] for r in result})==1,"P5 schema or hours")
    return dict(hours=result,decision="SKIP_SINGLE_FILE")


def execute(run,part):
    require(re.fullmatch("p8s[1-9][0-9]{0,3}",run) and part in STEPS,"Run scope")
    base.guard()
    dest,work = OUT.parent/run,STATE.parent/run
    cg = Path("/sys/fs/cgroup/system.slice")/f"gomo-{run}-{part}.service"
    require(str(cg.relative_to("/sys/fs/cgroup")) in Path("/proc/self/cgroup").read_text(),"Wrong cgroup")
    cpu,period = map(int,(cg/"cpu.max").read_text().split())
    mem = int((cg/"memory.max").read_text())//2**20
    require(cpu*100==(65 if part=="r1" else 100)*period and
            mem=={"kafka":1536,"r3":768}.get(part,1024),"Resource caps")
    require(dest.resolve()==dest and work.resolve()==work,"Redirected path")
    gate = read(dest/"host.json")
    require(gate["laptop"]=="PASS" and gate["production"]=="HOLD" and gate["promote"] is False and
            not gate["pending"] and len(gate["gates"])==8 and
            all(r["status"]=="PASS" for r in gate["gates"].values()),"Host checks")
    if part=="start":
        work.mkdir()
    ref = read(OUT.parent/"p6sb2/before.json")
    for name in STEPS[:STEPS.index(part)]:
        row = read(dest/(name+".json"))
        require(row["run"]==run and row["stage"]==name and row["after"]==ref and row["status"]=="PASS",
                "Previous step")
    initial = baseline()
    require(initial==ref,"Changed services or source")
    done = threading.Event()
    errors,samples = [],[]
    def sample():
        require(probe()==initial["positions"],"Positions or alerts")
        samples.append(time.time())
    def monitor():
        try:
            while not done.wait(8):
                sample()
        except Exception as e:
            errors.append(str(e))
    def check():
        require(not errors and not (dest/"stop").exists(),"Stop or monitor "+str(errors))
        require(min(shutil.disk_usage(p).free for p in (dest,work))>12*2**30 and
                int(Path("/proc/meminfo").read_text().split("MemAvailable:")[1].split()[0])>1800000,"Reserve")
    with (work/(part+".lock")).open("x"):
        started = time.time()
        watcher = threading.Thread(target=monitor,daemon=True)
        watcher.start()
        try:
            check()
            sample()
            if part=="start":
                result = dict(schedules=schedules(),model=p4.CHECKPOINT,stream=STREAM)
                with closing(base.ro(base.STATE/"raw.sqlite")) as db:
                    result["source"] = [list(r) for r in db.execute("""SELECT hour,minute,count(*) FROM journal
                        WHERE stream=? AND archived=1 GROUP BY hour,minute ORDER BY hour,minute LIMIT 3""",(STREAM,))]
            elif part=="kafka":
                from .transport import experiment
                result = experiment(work,check)
            elif part=="orc":
                result = inventory_orc(check)
            elif part=="finish":
                from .workload import restore
                result = restore(work,check)
                result["schedules"] = schedules()
            else:
                from .workload import profile
                result = profile(work,part,check)
            sample()
            check()
        except Exception as e:
            write(dest/(part+"-failed.json"),dict(reason=str(e),at=time.time()))
            raise
        finally:
            done.set()
            watcher.join(30)
        after = baseline()
        events = {k:int(v) for k,v in (line.split() for line in (cg/"memory.events").read_text().splitlines())}
        require(not errors and not watcher.is_alive() and after==initial and
                events["oom"]==events["oom_kill"]==0 and not (dest/"stop").exists(),"Health drift")
        write(dest/(part+".json"),dict(run=run,stage=part,start=started,end=time.time(),before=initial,
              after=after,samples=sorted(samples),cpu=cpu/period,mem_mib=mem,memory_events=events,
              result=result,status="PASS",promote=False))
        print(run,part,"PASS",round(time.time()-started,2),"s",len(samples),"probes")


if __name__=="__main__":
    with open(__file__,"rb") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        execute(*sys.argv[1:])
