"""Laptop A and B. Separate output and SQLite per invocation. The shared APIs only receive GETs."""
from contextlib import closing
from pathlib import Path
import re
import shutil
import subprocess
import sys
import threading
import time
from .common import OUT,STATE,RUN,base,STREAM,owner,require,save,passed,append
from .review import read,lines
from .short_review import verify


def recovered_services():
    # The host may have restarted since the long trial. Pin the new PIDs, but
    # require the original service roster and persisted data at every boundary.
    original = read(OUT.parent/"p6f/start.json")["services"]
    path = OUT.parent/"shortboot1/recovered.json"
    if not path.exists():
        return original
    report = read(path)
    require(report["ready"] and set(report["services"])==set(original),"Recovered services incomplete")
    return report["services"]


def baseline():
    base.guard()
    base.stack.configure_g01()
    now = base.stack.inspect()
    p = OUT.parent/"p6f"
    require((p/"stop").exists() and (p/"07-audit.json").is_file() and
            now["ready"] and now["services"]==recovered_services(),"Changed baseline")
    pids = {k:s["pid"] for k,s in now["services"].items()}
    for name in ("p6-m17","p2-api","p6f-live","p6f-watch","p6f-monitor"):
        data = subprocess.check_output(["systemctl","show","gomo-v2-"+name,"-p",
                                        "ActiveState,NRestarts,MainPID"],text=True)
        svc = dict(line.split("=",1) for line in data.splitlines())
        if name.startswith("p6f-"):
            require(svc["ActiveState"]=="inactive" and svc["MainPID"]=="0","Old trial active")
        else:
            require(svc["ActiveState"]=="active" and svc["NRestarts"]=="0" and int(svc["MainPID"]),"P2")
            pids[name] = int(svc["MainPID"])
    config = base.sha((STATE.parent/"p2-api/readers.json").read_bytes())
    positions = probe()
    prior = OUT.parent/"p6sb1/before.json"
    if prior.is_file():
        old = read(prior)
        require(old["config"]==config and old["positions"]==positions,"Source or offset drift")
    old = read(p/"before.json")
    status = base.api(8767,"stream="+STREAM+"&forecast_id="+old["forecast"])
    require(status["observed"]["latest"]["checksum"]==old["minute"] and
            status["forecast"]["release"]["id"]==old["forecast"] and
            status["forecast"]["network"]==old["network"],"Restored content mismatch")
    return dict(pids=pids,config=config,positions=positions,minute=old["minute"],forecast=old["forecast"])


def probe():
    result = {}
    for port,n in ((8767,21),(18767,24)):
        m = base.api(port,"stream="+STREAM)["monitor"]
        rows = sorted([x["branch"],x["partition"],x["committed"],x["end"],x["lag"]] for x in m["partitions"])
        require(not m["alerts"] and not m["stale"] and len(rows)==n and len({(g,p) for g,p,*_ in rows})==n
                and all(type(o) is int and 0<=o==e and lag==0 for _,_,o,e,lag in rows),"M17 or lag")
        result[str(port)] = rows
    return result


class Observation:
    def __init__(self,mode,initial):
        self.mode,self.initial = mode,initial
        self.done = threading.Event()
        self.error = None
        self.worker = threading.Thread(target=self.watch,daemon=True)
        self.start_time = None
        self.reference = lines(OUT.parent/"p6/fast.jsonl")

    def check(self):
        require(not self.error,self.error)
        require(not (OUT/"stop").exists() and min(shutil.disk_usage(x).free for x in (STATE,OUT))>12*1024**3,
                "Stop or disk reserve")
        require(int(Path("/proc/meminfo").read_text().split("MemAvailable:")[1].split()[0])>1350000,
                "Memory reserve")

    def sample(self):
        positions = probe()
        require(positions==self.initial["positions"],"Shared offset changed")
        append("monitors",dict(positions=sum(map(len,positions.values())),peak_lag=0))

    def yield_disk(self):
        # Only before a new replay minute, never with a write transaction open.
        start = time.monotonic()
        pressure = Path("/proc/pressure/io")
        while float(pressure.read_text().split("full avg10=")[1].split()[0])>=5:
            self.check()
            require(time.monotonic()-start<180,"Sustained IO pressure")
            time.sleep(2)
        delay = time.monotonic()-start
        if delay>=1:
            append("yield",dict(seconds=delay))

    def watch(self):
        try:
            while not self.done.wait(15):
                self.check()
                self.sample()
        except Exception as exc:
            self.error = repr(exc)

    def start(self):
        self.start_time = time.time()
        save("window",dict(start=self.start_time,preloaded=165,seconds=3600))

    def wait_until(self,offset):
        target = self.start_time+offset
        while True:
            self.check()
            now = time.time()
            if now>=target:
                require(now-target<40,"Missed wall deadline")
                return time.monotonic()-(now-target)
            time.sleep(min(5,target-now))
            require(0<=time.time()-now<40,"Interrupted wall clock")

    def finish(self,rows,n,first,measured):
        end = time.time()
        self.stop()
        self.check()
        self.sample()
        with closing(base.ro(STATE/(self.mode+".sqlite"))) as db:
            require(not db.execute("SELECT count(*) FROM m16_release WHERE done=0").fetchone()[0],"Pending G06")
            actual = dict(db.execute("SELECT id,count(*) FROM forecast_point GROUP BY id"))
            require(actual=={r["fid"]:53268 for r in rows if "fid" in r},"Forecast grid")
        start = self.start_time or self.launched
        result = verify(self.mode,rows,self.reference,lines(OUT/"monitors.jsonl"),start,end,n)
        final = baseline()
        require(self.initial==final,"Shared state changed")
        save("after",final)
        passed("result",**result,start=start,end=end,run=RUN,verified_points=sum(actual.values()))

    def stop(self):
        self.done.set()
        self.worker.join(timeout=20)
        require(not self.worker.is_alive(),"Observer did not finish")


def main(mode):
    from .traffic import run
    require(mode in ("day","hour") and re.fullmatch("p6s[ab][0-9]{1,4}",RUN)
            and RUN[3]==("a" if mode=="day" else "b") and not (OUT/"before.json").exists(),"Fresh scope")
    with owner("short-"+mode):
        initial = baseline()
        save("before",initial)
        observer = Observation(mode,initial)
        observer.launched = time.time()
        observer.sample()
        observer.worker.start()
        try:
            run(mode,observer)
        except Exception as exc:
            save("failure",dict(status="HOLD",reason=repr(exc),promote=False))
            raise
        finally:
            observer.stop()


if __name__=="__main__":
    main(sys.argv[1])
