"""Sample both read paths during the 1x test. Preserve failures, even across a restart."""
from contextlib import closing,ExitStack
import json
import os
from pathlib import Path
import shutil
import subprocess
import time
from .common import base,STATE,OUT,RUN,owner,require,append,save


def sample(pids):
    record = dict(free=shutil.disk_usage(OUT).free,processes={},monitors={})
    for name,pid in pids.items():
        proc = Path("/proc",str(pid))
        fields = (proc/"stat").read_text().rsplit(")",1)[1].split()
        io = {k:int(v) for k,v in (row.split(":") for row in (proc/"io").read_text().splitlines())}
        record["processes"][name] = dict(cpu=(int(fields[11])+int(fields[12]))/os.sysconf("SC_CLK_TCK"),
             rss=int(fields[21])*os.sysconf("SC_PAGE_SIZE"),read=io["read_bytes"],written=io["write_bytes"])
    for port,n in [(8767,21),(18767,24)]:
        start = time.monotonic()
        report = base.api(port,"stream="+base.OLD)["monitor"]
        positions = [[p["branch"],p["partition"],p["committed"],p["end"],p["lag"]] for p in report["partitions"]]
        record["monitors"][port] = dict(positions=positions,alerts=report["alerts"],stale=report["stale"],
                                        ms=(time.monotonic()-start)*1000)
        require(len(positions)==n and not report["stale"],"Stale M17 "+str(port))
    start = time.monotonic()
    with closing(base.ro(STATE/"live.sqlite")) as db:
        n,t = db.execute("SELECT count(*),max(t) FROM outbox").fetchone()
        pending = db.execute("SELECT count(*) FROM m16_release WHERE done=0").fetchone()[0]
    record.update(minutes=n,latest=t,pending=pending,db_read_ms=(time.monotonic()-start)*1000,
                  db_bytes=sum(p.stat().st_size for p in STATE.glob("live.sqlite*")))
    return record


def sample_pilot(counters):
    from .tune import query,PORT,QUERY
    from lambda2.p2.verify import stable,difference
    ms,data = query(PORT,QUERY)
    control_ms,expected = query(18767,QUERY)
    difference(stable(data),stable(expected),"Continuous V2 comparison")
    stats = counters()
    require(stats["pilot"] and stats["generation"]==2,"Pilot snapshot changed")
    return dict(ms=ms,control_ms=control_ms,stats=stats)


def run(stack):
    start = json.loads((OUT/"start.json").read_bytes())
    require(start["ready"],"Baseline")
    pids = {k:v["pid"] for k,v in start["services"].items()}
    live_unit = "gomo-v2-"+RUN+"-live"
    for name in (live_unit,"gomo-v2-p2-api","gomo-v2-p6-m17"):
        pid = int(subprocess.check_output(["systemctl","show",name,"-p","MainPID","--value"]))
        require(pid>0,"Missing "+name)
        pids[name]=pid
    counters = None
    if RUN in ("p6c","p6e","p6f"):
        from .tune import candidate
        counters = stack.enter_context(candidate(pilot=True))
    while not (OUT/"live.json").exists():
        try:
            record = sample(pids)
            if counters:
                record["pilot"] = sample_pilot(counters)
            append("resources",record)
            save("progress",record)
        except Exception as exc:
            if not (OUT/"live.json").exists():
                append("resources",dict(error=str(exc)))
        if (OUT/"stop").exists() or not Path("/proc",str(pids[live_unit])).exists():
            break
        time.sleep(30)
    if not (OUT/"live.json").exists():
        save("interrupted",dict(at=time.time(),reason="Live process ended before completion"))
    (OUT/"finish").touch()
    for _ in range(60):
        if (OUT/"final.json").exists():
            break
        time.sleep(1)
    from .audit import finalize
    finalize()


if __name__=="__main__":
    with owner("monitor"),ExitStack() as stack:
        run(stack)
