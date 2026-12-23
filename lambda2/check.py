"""Exercise the P1 release under observation from the restored V1 Python environment."""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import threading
import time

from M00 import stack
from M12 import admin, clients
from M17 import monitor
from baseline import probe, stats
from routing import PORT, DB


def require(test, message):
    if not test:
        raise RuntimeError(message)


def check(root, name):
    require(os.getenv("WSL_DISTRO_NAME")=="GO-MO-P0" and re.fullmatch("[a-z0-9_-]+",name),"Wrong target")
    release = Path("/opt/gomo-v2")/name
    evidence = root/("check_"+str(time.time_ns()))
    evidence.mkdir()
    stream = "p1_"+str(time.time_ns())
    ref = json.loads((root.parent/"e2e_20261215/final.json").read_bytes())
    query = "stream="+ref["stream"]+"&forecast_id="+ref["forecast_id"]
    client = admin.connect()
    stack.configure_g01()
    events, samples, faults = [], [], []
    stop = threading.Event()

    def cmd(*args):
        start = time.monotonic()
        p = subprocess.run(["bash","lambda2/run.sh",*args], cwd=release, capture_output=True,
                           text=True, timeout=210)
        path = evidence/f"{len(events):02d}-{'-'.join(args[:2])}"
        path.with_suffix(".log").write_text(p.stderr)
        path.with_suffix(".json").write_text(p.stdout)
        print(args, p.returncode, path, flush=True)
        require(p.returncode==0, p.stderr[-1200:])
        events.append(dict(cmd=args, seconds=time.monotonic()-start))
        return json.loads(p.stdout)

    def observe():
        api = probe(8767,query)
        require(api["forecast"]["release"]["id"]==ref["forecast_id"] and
                len(api["forecast"]["network"])==12,"Historical forecast changed")
        require(not api["monitor"]["stale"],"Stale V1 monitor")
        requests = client.describe_consumer_groups([r.group_id for r in clients.GROUPS.values()],
                                                    request_timeout=6)
        groups = {k:[f.result().state.name,sorted(m.member_id for m in f.result().members)]
                  for k,f in requests.items()}
        return dict(groups=groups, latest=api["observed"]["latest"]["checksum"],
                    network=api["forecast"]["network"])

    def snapshot():
        report = stack.inspect()
        require(report["ready"],report["issues"])
        parts = monitor.snapshot(client,monitor.DEFAULT_DBS)["partitions"]
        require(len(parts)==21 and all(r["committed"]==r.get("local_next",0)==r["end"]
                and not r["alerts"] for r in parts),"V1 not caught up")
        listing = subprocess.check_output(["runuser","-u","gomo","--","bash","-c",
                    "source M00/env.sh && hdfs dfs -ls -R /gomo"],text=True,timeout=90)
        files = sorted(line for line in listing.splitlines() if line.startswith("-")
                       and " /gomo/v2/" not in line)
        require(any("_FORECAST_READY" in line for line in files) and
                any("_CLEAN_READY" in line for line in files),"Incomplete HDFS manifest")
        with closing(sqlite3.connect("file:"+stack.DASH+"?mode=ro",uri=True)) as db:
            db.execute("BEGIN")
            releases = db.execute("SELECT id,count(*) FROM forecast_point GROUP BY id ORDER BY id").fetchall()
            minutes = db.execute("SELECT stream,event,checksum FROM minute_batch ORDER BY stream,event").fetchall()
        return dict(hdfs_files=len(files), hdfs_manifest=hashlib.sha256("\n".join(files).encode()).hexdigest(),
                    v1_releases=releases, v1_minutes=hashlib.sha256(repr(minutes).encode()).hexdigest(),
                    units=report["services"], offsets=[[r["branch"],r["partition"],r["committed"]]
                    for r in parts], ends=sorted([t,p,n] for (t,p),n in admin.end_offsets(client,clients.TOPICS).items()),
                    baseline=observe())

    def loop():
        while not stop.is_set():
            start = time.monotonic()
            try:
                require(observe()==before["baseline"], "Changed V1 data, group or membership")
                samples.append(dict(t=time.time(),ms=(time.monotonic()-start)*1000))
            except Exception as exc:
                faults.append(str(exc))
            stop.wait(1)

    def until(test):
        deadline = time.monotonic()+100
        while time.monotonic()<deadline:
            report = cmd("status")
            if test(report):
                return report
            time.sleep(2)
        raise TimeoutError("Readiness was not reached")

    def positions(report):
        rows = report["partitions"]
        require(len(rows)==24 and len({(r["branch"],r["partition"]) for r in rows})==24,"V2 positions")
        return sorted((r["branch"],r["partition"],r["committed"],r.get("local_next",0),r["end"]) for r in rows)

    def history():
        with closing(sqlite3.connect(DB["G03"].as_uri()+"?mode=ro",uri=True)) as db:
            data = db.execute("SELECT * FROM observation WHERE stream=? ORDER BY sid,event",
                              ("sim_"+stream,)).fetchall()
        require(len(data)==31*12, ("Unexpected W1",len(data)))
        return hashlib.sha256(repr(data).encode()).hexdigest()

    before = snapshot()
    (evidence/"before.json").write_text(json.dumps(before,indent=2))
    observer = threading.Thread(target=loop,daemon=True)
    observer.start()
    try:
        require(not cmd("init")["modes"],"Use a clean V2 run only")
        view = cmd("start","view")
        require(view["api"] and not view["refs"].get("kafka"),"View depends on Kafka")
        live = cmd("start","live")
        again = cmd("start","live")
        require(live["units"]==again["units"],"Duplicate start changed PID")
        alone = cmd("stop","view")
        require(alone["units"]["M11"]==view["units"]["M11"],"Lost shared API")
        cmd("publish","--stream",stream,"--minutes","32")
        def paused_backlog(s):
            require(not any(label=="error" for label in s["groups"].values()),"Live sampling error")
            return s["ready"]["live"] and any(r["branch"]=="G08" and r["lag"] and
                        r["oldest_unread_ms"] is not None for r in s["partitions"])
        paused = until(paused_backlog)
        require(paused["groups"]["G08"]=="off","Inactive consumer")
        full = cmd("start","full")
        limits = subprocess.check_output(["systemctl","show","gomo-v2-m17.service",
                    "-p","CPUQuotaPerSecUSec,MemoryMax,IOWeight"],text=True)
        (evidence/"limits.txt").write_text(limits)
        require(all(k in limits for k in ("750ms","1073741824","IOWeight=20")),"Missing resource limits")
        require(full["groups"]["G08"]=="scheduled","G08 should wait for timer")
        require(full["units"]["G02"]==alone["units"]["G02"],"Restarted shared G02")
        cmd("stop","live")
        cmd("tick")
        drained = until(lambda r: r["groups"]["G08"]=="scheduled" and
                        all(c==n==end for _,_,c,n,end in positions(r)))
        require(all(r["status"]=="STABLE" for r in drained["partitions"] if r["branch"]!="G08"),
                "Non-stable group")
        require(drained["ownership"]=={g:True for g in clients.GROUPS},"Invalid V2 partition owner")
        old = positions(drained)
        checksum = history()
        with closing(sqlite3.connect(DB["G08"].as_uri()+"?mode=ro",uri=True)) as db:
            count = db.execute("SELECT count(*) FROM pending").fetchone()[0]
            require(count==sum(n for g,_,n,_,_ in old if g=="G08") and count>=24,"Missing G08 records")
        fault = cmd("status","--no-hive")
        require(not fault["hive"] and fault["groups"]["G07"]=="degraded" and
                fault["forecast_serving"] and fault["live_serving"],"Hive isolation failed")
        stopped = cmd("stop","full")
        require(not any(u["pid"] or u["state"]=="active" for u in stopped["units"].values()),"V2 left running")
        require(positions(stopped)==old, "Offsets changed on stop")
        cmd("start","recovery")
        require(cmd("start","batch")["units"]["M11"]["pid"]==0,"Unexpected M11")
        cmd("stop","recovery")
        cmd("start","full")
        cmd("stop","batch")
        reloaded = until(lambda s: s["ready"]["full"] and positions(s)==old)
        require(history()==checksum, "W1 changed on restart")
        require(probe(PORT,"stream=sim_"+stream)["observed"]["latest"],"V2 API missing W1")
        cmd("stop","full")
        cmd("start","forecast")
        cmd("stop","forecast")
        after = snapshot()
        (evidence/"after.json").write_text(json.dumps(after,indent=2))
        require(before==after,"V1 changed")
        require(not faults and samples, faults)
        result = dict(release=name, stream=stream, g08_pending=count, v1_samples=len(samples), v1_positions=21,
                      v2_positions=old, w1_checksum=checksum, backlog=paused["groups"],
                      restarted=reloaded["groups"], hive_fault=fault["groups"], status="PASS")
        (evidence/"pass.json").write_text(json.dumps(result,indent=2))
    finally:
        stop.set()
        observer.join()
        (evidence/"watch.json").write_text(json.dumps(dict(events=events,samples=samples,faults=faults,
                     observation_ms=stats(s["ms"] for s in samples)),indent=2))
    print("PASS",evidence)


if __name__=="__main__":
    check(Path(sys.argv[1]),sys.argv[2])
