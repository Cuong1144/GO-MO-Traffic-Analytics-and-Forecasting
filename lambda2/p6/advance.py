"""Move only private loopback clients. The T06 monitor, ports and P2 pointer stay untouched."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing,contextmanager,ExitStack
import json
import os
import pwd
import select
import subprocess
import sys
import threading
import time
from datetime import datetime

from M11 import store,realtime
from lambda2.p2 import serve as api,schema
from lambda2.p2.verify import stable,difference
from .common import base,STATE,OUT,STREAM,owner,require,passed,previous,save,append
from .candidate import Snapshot
from .pilot import Pilot
from . import trial_store as trial,proxy
from .profile import stats
from .switch import cut,send_minute,transfer,QUERY
from .verify import status

GATE,LEGACY,MYSQL = 28871,28872,28873
clock = time.monotonic
V1,V2 = STATE/"v1.sqlite",STATE/"v2.sqlite"


def child():
    base.guard()
    password = (STATE/"read.secret").read_text()
    account = pwd.getpwnam("gomo")
    os.setgroups([])
    os.setgid(account.pw_gid)
    os.setuid(account.pw_uid)
    reader = Snapshot()
    def render(cfg,*args):
        require(cfg==dict.fromkeys(api.FEATURES,"mysql"),"Not a MySQL-only reader")
        return reader(cfg,*args)
    try:
        with proxy.serve(MYSQL,api.handler(None,password,0,renderer=render)):
            print("ready",flush=True)
            for line in sys.stdin:
                if line.strip()=="stats":
                    print(json.dumps(reader.stats()),flush=True)
                    continue
                gen,fid = json.loads(line)
                start = clock()
                with schema.connect("read",password) as db,db.cursor() as c:
                    c.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")
                    c.execute("SELECT gen FROM publication WHERE slot=1")
                    require(c.fetchone()==(gen,),"Read-ahead drift")
                    c.execute("SELECT day,event FROM minute_batch WHERE stream=%s ORDER BY event DESC LIMIT 1",(STREAM,))
                    day,end = c.fetchone()
                    pilot = Pilot(db,STREAM,fid,day,end,mysql=True)
                    db.rollback()
                    with reader.lock:
                        c.execute("SELECT gen FROM publication WHERE slot=1")
                        require(c.fetchone()==(gen,),"Late refresh")
                        reader.rows.bind(gen,None)
                        reader.rows.pilot = pilot
                print(json.dumps(dict(checks=pilot.checks,seconds=clock()-start)),flush=True)
    finally:
        reader.close()


@contextmanager
def candidate():
    def receive():
        require(select.select([proc.stdout],[],[],80)[0],"Reader timeout")
        return proc.stdout.readline().strip()

    def rpc(command):
        print(command,file=proc.stdin,flush=True)
        return json.loads(receive())

    with subprocess.Popen([sys.executable,"-B","-u","-m",__spec__.name,"api"],text=True,
                          stdin=subprocess.PIPE,stdout=subprocess.PIPE) as proc:
        try:
            require(receive()=="ready","No trial API")
            yield rpc
        finally:
            proc.stdin.close()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.terminate()
                proc.wait(timeout=5)
        require(proc.returncode==0,"Child failed")


def refresh(rpc,db,gen):
    fid = trial.new if gen==5 else trial.old
    result = rpc(json.dumps([gen,fid]))
    day,end = db.execute("SELECT day,event FROM minute_batch ORDER BY event DESC LIMIT 1").fetchone()
    ref = Pilot(db,STREAM,fid,day,end,mysql=False)
    require(ref.checks==result["checks"] and ref.checks["recent"]["n"]==60*4439
            and ref.checks["points"]["n"]==53268,"Invalid preload")
    append("refresh",dict(gen=gen,**result))


def parity(port,path,query=QUERY):
    data = status(port,query)
    require(not data["monitor"]["stale"] and not data["monitor"]["alerts"],"Monitor not ready")
    args = dict(stream=STREAM,sensor=1001,forecast_sensor=1001,forecast_stream=STREAM)
    if "&forecast_id=" in query:
        args["forecast_id"] = query.split("&forecast_id=")[1]
    expected = realtime.status(path,**args)
    difference(stable(expected),stable(data),query)
    if "forecast_id" in args:
        require(data["forecast"]["release"]["id"]==args["forecast_id"] and len(data["forecast"]["network"])==12,
                "History lost")


def history(port,path):
    for fid in (trial.old,trial.new):
        parity(port,path,QUERY+"&forecast_id="+fid)


def published(path):
    with closing(base.ro(path)) as db:
        return json.loads(db.execute("SELECT summary FROM minute_batch ORDER BY revision DESC LIMIT 1")
                          .fetchone()[0])["published_utc"]


def comparable(doc,stamp):
    # M11 assigns its own wall clock at each independent SQLite commit.
    # Check this field against the exact backing record before comparing the replay payloads.
    latest = doc["observed"]["latest"]
    if latest:
        require(latest.pop("published_utc")==stamp and datetime.fromisoformat(stamp).tzinfo,
                "Incorrect local publication time")
    return stable(doc)


def api_checks(path_on_gate):
    for path,code in [("/",200),("/absent",404),("/api/status?forecast_id=x",400),
                      ("/api/status?sensor=-1",400),("/api/status?forecast_sensor=2147483648",400)]:
        require(proxy.fetch(GATE,path)[0]==code,path)
    require(proxy.fetch(GATE,"/")[2]==proxy.fetch(LEGACY,"/")[2],"HTML")
    require(not status(GATE,QUERY+"&forecast_id="+"0"*64)["forecast"]["release"],"Unknown id")
    for path in ["/api/status",QUERY.replace("1001","1002"),"/api/status?stream=missing",
                 "/api/status?forecast_stream=missing"]:
        a,b = status(GATE,path),status(LEGACY,path)
        difference(comparable(a,published(path_on_gate)),comparable(b,published(V1)),path)


def read_loop(stop,seen):
    while not stop.is_set():
        t = clock()
        code,_,body,generation = proxy.fetch(GATE,QUERY)
        require(code==200,"HTTP failure")
        data = json.loads(body)
        obs = data["observed"]
        n = obs["revision"]
        require(176<=n<=180 and obs["latest"]["checksum"]==trial.rows[n-1]["sha"],"Stale minute")
        ids = {r["id"] for r in data["forecast"]["releases"]}
        require(ids==({trial.old,trial.new} if n==180 else {trial.old}),"Torn publication")
        require(not data["monitor"]["stale"] and not data["monitor"]["alerts"],"Stale M17")
        seen.append((int(generation),n,(clock()-t)*1000))
        stop.wait(.1)


def measure(rpc):
    results = {}
    samples = {}
    stamps = {LEGACY:published(V1),MYSQL:published(V2)}
    def request(port):
        start = clock()
        data = status(port,QUERY)
        elapsed = (clock()-start)*1000
        require(not data["monitor"]["stale"] and not data["monitor"]["alerts"],"M17")
        return elapsed,comparable(data,stamps[port])
    before = rpc("stats")
    with ThreadPoolExecutor(2) as pool:
        for level in (1,2):
            timings = {LEGACY:[],MYSQL:[]}
            for i in range(60):
                docs = []
                for port in ((LEGACY,MYSQL) if i%2 else (MYSQL,LEGACY)):
                    for ms,doc in pool.map(request,[port]*level):
                        timings[port].append(ms)
                        docs.append(doc)
                for doc in docs[1:]:
                    difference(docs[0],doc,"Latency test parity")
                time.sleep(.05)
            samples[level] = timings
            results[level] = {k:stats(v) for k,v in timings.items()}
    after = rpc("stats")
    require(after["generation"]==5 and after["pilot_hits"]-before["pilot_hits"]>=720,"Cold route")
    save("latency-samples",samples)
    failed = [k for k,v in results.items() if v[MYSQL]["p95"]>v[LEGACY]["p99"]]
    save("latency",dict(status="HOLD" if failed else "PASS",above_v1_p99=failed,
                        milliseconds=results,reader=after))
    print("Performance",results,failed)


def serve_pair(stack):
    api_dir = base.STATE.parent
    stack.enter_context(proxy.serve(LEGACY,realtime.handler(V1,monitor=api_dir/"m17/status.json",
                                                           raw_preview=api_dir/"m13/preview.json")))
    return stack.enter_context(candidate())


def drill():
    previous("init")
    require(not (proxy.STATE/"pointer.json").exists(),"New cut required")
    proxy.STATE.mkdir(exist_ok=True)
    route = proxy.Route()
    with ExitStack() as stack:
        src,legacy,shadow = [stack.enter_context(closing(x)) for x in
                             (base.ro(base.STATE.parent/"p6/fast.sqlite"),store.connect(V1),store.connect(V2))]
        rpc = serve_pair(stack)
        refresh(rpc,shadow,1)
        stack.enter_context(proxy.serve(GATE,proxy.handler(route)))
        parity(GATE,V1)
        parity(MYSQL,V2)
        a,b = cut(legacy,trial.rows),cut(shadow,trial.rows)
        require(a==b==previous("gen-1")["barrier"],"Initial cut")
        api_checks(V1)
        stop = threading.Event()
        seen = []
        pool = stack.enter_context(ThreadPoolExecutor(2))
        client = pool.submit(read_loop,stop,seen)
        def wait_for(g,n):
            until = clock()+8
            while clock()<until:
                if client.done():
                    client.result()
                if seen and seen[-1][:2]==(g,n):
                    return
                time.sleep(.02)
            raise TimeoutError((g,n))
        try:
            wait_for(0,176)
            for key,value in (("snapshot",None),("checkpoint",None),("positions",dict(b["positions"],**{"1":0}))):
                require(not route.change(("v1",0),"v2",a,dict(b,**{key:value})),"Invalid barrier")
            from http.client import HTTPConnection
            def drain():
                with closing(HTTPConnection("127.0.0.1",GATE,timeout=10)) as conn:
                    conn.request("GET",QUERY,headers={"X-P6-Drain":"1"})
                    r = conn.getresponse()
                    require(r.status==200 and json.loads(r.read())["observed"]["revision"]==176 and
                            r.getheader("X-Generation")=="0","In-flight read lost")
            pending = pool.submit(drain)
            require(route.entered.wait(5) and route.change(("v1",0),"v2",a,b),"Switch failed")
            route.resume.set()
            pending.result()
            wait_for(1,176)
            api_checks(V2)
            for i in range(176,180):
                send_minute(src,shadow,i,True)
                if i==179:
                    transfer(shadow,src,trial.new)
                latest = trial.publish(shadow,i-175,i+1,trial.new if i==179 else None)
                wait_for(1,i+1)
                parity(GATE,V2)
                refresh(rpc,shadow,i-174)
                parity(GATE,V2)
            history(GATE,V2)
            start = clock()
            require(not route.change(("v2",1),"v1",latest,a),"Minute rollback")
            for i in range(176,180):
                send_minute(src,legacy,i,False)
            require(not route.change(("v2",1),"v1",latest,cut(legacy,trial.rows)),"Missing new release")
            transfer(legacy,src,trial.new)
            history(LEGACY,V1)
            require(route.change(("v2",1),"v1",latest,cut(legacy,trial.rows)),"Rollback")
            wait_for(2,180)
            history(GATE,V1)
            elapsed = clock()-start
        finally:
            route.resume.set()
            stop.set()
            client.result()
        save("continuous",seen)
        require(all(g<=h and n<=m<=n+1 for (g,n,_),(h,m,_) in zip(seen,seen[1:])) and
                {g for g,_,_ in seen}=={0,1,2},"Routing regression")
        passed("switch",requests=len(seen),sequence=["v1","v2","v1"],rollback_s=elapsed,errors=0,
               ids=[trial.old,trial.new],drained=True,minutes=sorted({n for _,n,_ in seen}),
               ms=stats([r[2] for r in seen]),reader=rpc("stats"))
        measure(rpc)


def restart():
    previous("switch")
    with ExitStack() as stack:
        proofs = {}
        for name,path in (("v1",V1),("v2",V2)):
            with closing(base.ro(path)) as db:
                proofs[name] = cut(db,trial.rows)
        require(proofs["v1"]==proofs["v2"]==previous("gen-5")["barrier"],"Drift")
        route = proxy.Route.recover(proofs)
        require(route.current==("v1",2),"Pointer drift")
        try:
            proxy.Route.recover(dict(v1={},v2={}))
        except ValueError:
            pass
        else:
            raise ValueError("Missing proof allowed")
        rpc = serve_pair(stack)
        stack.enter_context(proxy.serve(GATE,proxy.handler(route)))
        history(GATE,V1)
        history(MYSQL,V2)
        with closing(base.ro(V2)) as db:
            refresh(rpc,db,5)
        history(MYSQL,V2)
        passed("restart",generation=2,ids=[trial.old,trial.new],minutes=180,denied_missing=True)


if __name__=="__main__":
    trial.select_trial()
    proxy.STATE = STATE/"rehearsal"
    proxy.append = lambda name,event: append("rehearsal-"+name,event)
    proxy.BACKENDS = dict(v1=(LEGACY,LEGACY),v2=(MYSQL,MYSQL))
    if sys.argv[1:]==["api"]:
        child()
    else:
        with owner("advance"):
            {"drill":drill,"restart":restart}[sys.argv[1]]()
