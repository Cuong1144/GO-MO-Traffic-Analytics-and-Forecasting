"""T07 interleaved HTTP: original services stay on their own ports with unchanged routes."""
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing,contextmanager
import json
from pathlib import Path
import select
import subprocess
import sys
import time
from urllib.parse import urlencode

from lambda2.p2.verify import stable,difference
from .candidate import PORT,serve
from .pilot import Pilot
from .common import OUT,RUN,STREAM,base,owner,p4,passed,require,save
from .profile import stats
from .proxy import fetch
from .verify import QUERY,status,proof

PORTS = (8767,18767,PORT)


@contextmanager
def candidate(pilot=False):
    def line():
        require(select.select([proc.stdout],[],[],35)[0],"Child timeout")
        return proc.stdout.readline().strip()

    def counters():
        print("stats",file=proc.stdin,flush=True)
        return json.loads(line())

    args = ["pilot"] if pilot else []
    with subprocess.Popen([sys.executable,"-B","-u","-m","lambda2.p6.candidate",*args],
                          stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True) as proc:
        try:
            require(line()=="ready","Candidate failed to bind")
            yield counters
        finally:
            proc.stdin.close()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.terminate()
                proc.wait(timeout=5)
        require(proc.returncode==0,"Reader exit")


def query(port,path):
    start = time.perf_counter()
    data = status(port,path)
    m = data["monitor"]
    require(not m["stale"] and not m["alerts"] and len(m["partitions"])==(21 if port==8767 else 24),
            "Monitor unhealthy")
    return (time.perf_counter()-start)*1000,data


def parity():
    with closing(base.ro(p4.p3.REF)) as db:
        streams = [r[0] for r in db.execute("SELECT DISTINCT stream FROM minute_batch")]
        releases = list(db.execute("SELECT id,stream FROM forecast_alias"))
        sensors = [r[0] for r in db.execute("SELECT DISTINCT sid FROM observation WHERE stream=? ORDER BY sid LIMIT 33",
                                           (STREAM,)) if r[0]!=1001][:32]
    require((len(streams),len(releases),len(sensors))==(17,9,32),"Reference drift")
    for path,code in [("/",200),("/api/status?sensor=-1",400),("/api/status?forecast_sensor=2147483648",400),
                      ("/api/status?forecast_id=bad",400),("/absent",404)]:
        expected = fetch(18767,path)
        require(expected[0]==code and expected[:3]==fetch(PORT,path)[:3],path)
    cases = ["","stream=missing&sensor=1","forecast_stream=missing","forecast_id="+"0"*64,
             "stream="+STREAM+"&sensor=2147483647","stream="+STREAM+"&forecast_sensor=1&sensor=1001"]
    cases += [urlencode(dict(stream=s)) for s in streams]
    cases += [urlencode(dict(forecast_id=f,forecast_stream=s,forecast_sensor=1001)) for f,s in releases]
    for q in cases:
        path = "/api/status?"+q
        _,expected = query(18767,path)
        for _ in range(2):
            _,actual = query(PORT,path)
            difference(expected["raw_preview"],actual["raw_preview"],"M13")
            difference(stable(expected.copy()),stable(actual),path)
    return sensors,len(cases)*2


def compare(data):
    for obj in data.values():
        stable(obj)
    difference(data[18767],data[PORT],"V2")
    for obj in (data[8767],data[PORT]):
        obj["observed"].pop("streams")
        obj["forecast"].pop("releases")
    difference(data[8767],data[PORT],"V1")


def measure(sensors):
    samples = defaultdict(list)
    def collect(pool,level,paths,label):
        for i,path in enumerate(paths):
            results = {}
            offset = i%3
            for p in PORTS[offset:]+PORTS[:offset]:
                results[p] = list(pool.map(query,[p]*level,[path]*level))
                samples[f"{label}/{p}/{level}"].extend(ms for ms,_ in results[p])
            for j in range(level):
                compare({p:results[p][j][1] for p in PORTS})
            time.sleep(.05)
    with ThreadPoolExecutor(4) as pool:
        for level in (1,2):
            collect(pool,level,[QUERY]*60,"repeat")
        paths = [QUERY.replace("1001",str(s)) for s in sensors]
        collect(pool,1,paths,"new_sensor")
        collect(pool,2,paths,"rotate")
    save("http-ms",samples)
    results = {k:stats(v) for k,v in samples.items()}
    failed = [key for key in results if f"/{PORT}/" in key and
              results[key]["p95"]>results[key.replace(str(PORT),"8767")]["p99"]]
    return results,failed


def run():
    require(RUN.startswith("p6perf"),"Use a dedicated p6perf trial")
    require(not (OUT/"t07.json").exists(),"Use a new trial")
    require(json.loads(serve.CONFIG.read_bytes())==dict.fromkeys(serve.FEATURES,"mysql"),"Unexpected routes")
    base.stack.configure_g01()
    before = base.stack.inspect()
    require(before["ready"],"Stack unavailable")
    shared = proof()
    started = time.monotonic()
    pilot = sys.argv[1:]==["pilot"]
    with candidate(pilot) as counters:
        ms,first = query(PORT,QUERY)
        ready = time.monotonic()-started
        age = first["forecast"]["release"]["age_seconds"]
        stamp = first["monitor"]["at_ms"]
        if pilot:
            check = counters()["pilot"]
            with closing(base.ro(p4.p3.REF)) as db:
                reference = Pilot(db,STREAM,check["fid"],check["day"],check["end"],mysql=False)
                require(reference.checks==check and check["daily"]["n"]==4439
                        and check["points"]["n"]==53268,"Pilot row mismatch")
                del reference
        sensors,n = parity()
        passed("parity",streams=17,releases=9,responses=n,html=True,errors=[400,404],
               first_query_ms=ms,ready_s=ready)
        pre = counters()
        results,failed = measure(sensors)
        post = counters()
        if pilot:
            require(post["pilot_hits"]-pre["pilot_hits"]==276*4,"Pilot lookup missed")
        last = query(PORT,QUERY)[1]
        require(last["forecast"]["release"]["age_seconds"]>age,"Frozen release age")
        require(last["monitor"]["at_ms"]>stamp,"Frozen monitor")
        require(post["generation"]==pre["generation"]==p4.p3.reference["generation"]
                and post["requests"]-pre["requests"]==276 and post["hits"]>pre["hits"],"Cache bypass or drift")
    after = base.stack.inspect()
    require(after["ready"] and before["services"]==after["services"] and proof()==shared,"V1 drift")
    base.guard()
    save("services",dict(before=before["services"],after=after["services"],shared=shared))
    report = dict(status="HOLD" if failed else "PASS",at=time.time(),authority="V1",port=PORT,
                  above_v1_p99=failed,milliseconds=results,before=pre,after=post,
                  refreshed_monitor=True,refreshed_age=True,services_unchanged=True,
                  source={p.name:base.sha(p.read_bytes()) for p in
                          map(Path,(__file__,serve.__file__,Path(__file__).with_name("candidate.py"),
                                    Path(__file__).with_name("pilot.py")))})
    save("t07",report)
    print(report["status"],failed)


if __name__=="__main__":
    with owner("tune"):
        run()
