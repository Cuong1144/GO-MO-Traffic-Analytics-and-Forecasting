"""Bounded, read-only HTTP comparison on GO-MO-P0 while p6f and p7e are running."""
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager,closing
from hashlib import sha256
import json
from pathlib import Path
import select
import subprocess
import sys
import time
from urllib.parse import urlencode

from . import serve
from .common import STATE,OUT,OLD,guard,require
from .fast import PORT
from .verify import stable,difference
from lambda2.p6.proxy import fetch
from lambda2.p6.profile import stats
from lambda2.p6.verify import QUERY

BASE = OUT.parent
P6,P7 = BASE/"p6f",BASE/"p7e"
DEST = BASE/"p6http"
V1,CONTROL = 8767,18767


def read(path):
    return json.loads(path.read_bytes())


def tail(path):
    with path.open("rb") as f:
        f.seek(max(0,f.seek(0,2)-4096))
        return json.loads(f.read().split(b"\n")[-2])


def units():
    names = ["gomo-v2-"+s for s in ("p6f-live","p6f-monitor","p6f-watch","p7e-wall","p2-api","p6-m17")]
    names.extend(read(P6/"start.json")["services"])
    text = subprocess.check_output(["systemctl","show",*names,"-p","Id,MainPID,ActiveState,NRestarts"],text=True)
    data = [dict(line.split("=",1) for line in group.splitlines()) for group in text.strip().split("\n\n")]
    require(len(data)==len(names) and all(row["ActiveState"]=="active" and int(row["MainPID"]) and
            row["NRestarts"]=="0" for row in data),"Unstable service")
    return {row["Id"]:row["MainPID"] for row in data}


def pace():
    deadline = time.monotonic()+150
    while True:
        now = time.time()
        p = read(P7/"progress.json")
        q = read(P6/"progress.json")
        w = tail(P6/"watch.jsonl")
        require(not any((s/"stop").exists() for s in (P6,P7,DEST)) and "error" not in w and
                not p["errors"] and not q["pending"] and now-w["t"]<30 and
                now-p["at"]<100 and now-(P6/"progress.json").stat().st_mtime<95 and
                all(not m["alerts"] and not m["stale"] and all(x[-1]==0 for x in m["positions"])
                    for m in q["monitors"].values()),"Stop on monitor issue")
        pressure = float(Path("/proc/pressure/io").read_text().split("full avg10=")[1].split()[0])
        elapsed = now-p["started"]
        if (pressure<5 and 10<=elapsed%60<=48 and int(elapsed//60)+1==p["minutes"] and
                p["seconds"]<5 and p["minutes"]<60):
            return
        require(time.monotonic()<deadline and p["minutes"]<60,"Yield to active trials")
        time.sleep(2)


@contextmanager
def endpoint():
    started = time.monotonic()
    with subprocess.Popen([sys.executable,"-B","-u","-m","lambda2.p2.fast","check"],
                          stdin=subprocess.PIPE,stdout=subprocess.PIPE,text=True) as proc:
        try:
            def receive():
                require(select.select([proc.stdout],[],[],60)[0],"Reader timeout")
                return proc.stdout.readline().strip()
            require(receive()=="ready","Reader startup")
            def counters():
                print("stats",file=proc.stdin,flush=True)
                return json.loads(receive())
            yield counters,time.monotonic()-started
        finally:
            proc.stdin.close()
            proc.wait(timeout=20)
        require(proc.returncode==0,"Isolated API exit")


def query(port,path):
    t = time.perf_counter()
    code,_,body,_ = fetch(port,path)
    require(code==200,(port,path,code))
    data = json.loads(body)
    monitor = data["monitor"]
    require(not monitor["stale"] and not monitor["alerts"] and
            len(monitor["partitions"])==(21 if port==V1 else 24),"Unhealthy API")
    return (time.perf_counter()-t)*1000,data


def same(a,b,v1=False):
    if not v1:
        difference(a["raw_preview"],b["raw_preview"],"M13")
    stable(a)
    stable(b)
    if v1:
        for data in (a,b):
            data["observed"].pop("streams")
            data["forecast"].pop("releases")
    difference(a,b,"M11")


def parity(ref):
    with closing(ref) as db:
        streams = [r[0] for r in db.execute("SELECT DISTINCT stream FROM minute_batch")]
        releases = list(db.execute("SELECT id,stream FROM forecast_alias"))
        sensors = [r[0] for r in db.execute("SELECT DISTINCT sid FROM observation WHERE stream=? AND sid!=1001 ORDER BY sid LIMIT 64",(OLD,))]
    require((len(streams),len(releases),len(sensors))==(17,9,64),"Control changed")
    for path,code in [("/",200),("/absent",404),("/api/status?sensor=-1",400),
                      ("/api/status?forecast_sensor=2147483648",400),("/api/status?forecast_id=bad",400)]:
        result = fetch(CONTROL,path)[:3]
        require(result[0]==code and result==fetch(PORT,path)[:3],"Response contract")
    urls = ["","stream=missing&sensor=1","forecast_stream=missing","forecast_id="+"0"*64,
            "stream="+OLD+"&sensor=2147483647","stream="+OLD+"&forecast_sensor=1001&sensor=1001"]
    urls.extend(urlencode(dict(stream=s)) for s in streams)
    urls.extend(urlencode(dict(forecast_stream=s,forecast_id=f,forecast_sensor=1001)) for f,s in releases)
    for url in urls:
        pace()
        path = "/api/status?"+url
        _,a = query(CONTROL,path)
        for _ in range(2):
            _,b = query(PORT,path)
            same(dict(a,forecast=json.loads(json.dumps(a["forecast"]))),b)
        time.sleep(.1)
    return sensors,len(urls)*2


def measure(sensors):
    raw = defaultdict(list)
    urls = [QUERY.replace("1001",str(s)) for s in sensors]
    with ThreadPoolExecutor(2) as pool:
        for mode,level,paths in (("repeat",1,[QUERY]*60),("repeat",2,[QUERY]*60),
                                 ("new_sensor",1,urls),("rotate",2,urls)):
            print("testing",mode,level,flush=True)
            for i,path in enumerate(paths):
                pace()
                # The read role is capped at four connections. Never send two in parallel
                # to the control API while T06 and the extra reader both own sessions.
                ports = [V1,PORT,CONTROL] if level==1 else [V1,PORT]
                offset = i%len(ports)
                results = {}
                for port in ports[offset:]+ports[:offset]:
                    results[port] = list(pool.map(query,[port]*level,[path]*level))
                    raw[f"{mode}/{port}/{level}"].extend(x for x,_ in results[port])
                if level==1:
                    same(results[CONTROL][0][1],json.loads(json.dumps(results[PORT][0][1])))
                for j in range(level):
                    same(results[V1][j][1],results[PORT][j][1],True)
                time.sleep(.16)
    results = {k:stats(v) for k,v in raw.items()}
    failed = [key for key in results if f"/{PORT}/" in key and
              results[key]["p95"]>results[key.replace(str(PORT),str(V1))]["p99"]]
    return dict(ms=results,above_v1_p99=failed,raw=raw)


def run():
    from .common import ro
    guard()
    before = units()
    config = serve.CONFIG.read_bytes()
    require(json.loads(config)==dict.fromkeys(serve.FEATURES,"mysql"),"Unexpected routes")
    require(DEST.resolve()==DEST and DEST.is_dir(),"Isolated output")
    sync = read(OUT/"04-sync.json")
    ref = STATE/sync["reference"]
    require(sync["status"]=="PASS" and ref.resolve().parent==STATE,"Reference")
    expected = read(BASE/"p6perf3/t07.json")["after"]["pilot"]
    stamp = str(time.time_ns())
    def save(label,doc):
        with (DEST/(stamp+"-"+label+".json")).open("x") as f:
            json.dump(doc,f,indent=2,allow_nan=False)
    print("trial",stamp,flush=True)
    try:
        pace()
        with endpoint() as (counters,ready):
            require(counters()["pilot"]==expected,"Warm data mismatch")
            _,first = query(PORT,QUERY)
            start_age = first["forecast"]["release"]["age_seconds"]
            start_monitor = first["monitor"]["at_ms"]
            ids,matched = parity(ro(ref))
            save("parity",dict(ready_s=ready,responses=matched,streams=17,ids=9,other=5))
            print("parity",matched,flush=True)
            for i in range(2):
                result = measure(ids[i*32:(i+1)*32])
                _,last = query(PORT,QUERY)
                require(last["forecast"]["release"]["age_seconds"]>start_age and
                        last["monitor"]["at_ms"]>start_monitor,"Stale data")
                counter = counters()
                require(counter["generation"]==2 and counter["connections"]==1 and counter["pilot"]==expected,
                        "Changed publication")
                result.update(stats=counter,status="HOLD" if result["above_v1_p99"] else "PASS",
                              candidate=PORT,authority="V1",control_changed=False,promote=False)
                save("run"+str(i+1),result)
                print("run",i+1,result["status"],result["above_v1_p99"],flush=True)
    finally:
        after = units()
        require(before==after and serve.CONFIG.read_bytes()==config,"Service or route changed")
        save("isolation",dict(before=before,after=after,config_sha=sha256(config).hexdigest(),
                              source={p.name:sha256(p.read_bytes()).hexdigest() for p in
                                  (Path(__file__),Path(__file__).with_name("fast.py"),Path(serve.__file__))}))


if __name__=="__main__":
    run()
