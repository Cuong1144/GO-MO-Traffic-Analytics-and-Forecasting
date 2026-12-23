"""Temporary endpoints: frozen V1, verified V2 and a separate canary gateway."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from urllib.request import urlopen
from time import monotonic, sleep
import hashlib, json, sqlite3, threading
from M11 import realtime, store
from lambda2.p2 import http_drill as hd, serve, schema, sync
from lambda2.p6.proxy import serve as listen
from ..e2e.common import require
from . import gateway

V1,V2,EDGE,RESIDENT=28884,28885,28883,28880

def tagged(handler,port):
    class Tagged(handler):
        def end_headers(self):
            self.send_header("X-P8-Reader",str(port))
            super().end_headers()
    return Tagged

def fetch(port):
    with urlopen(f"http://127.0.0.1:{port}/api/status?sensor=1001&forecast_sensor=1001",timeout=6) as f:
        d=json.load(f)
    fc=d["forecast"]
    release=fc["release"]
    require(release["rows"]==53268 and len(fc["network"])==len(fc["sensor"]["points"])==12,"Incomplete forecast")
    data=(release["id"],release["stream_id"],fc["sensor"]["points"],fc["network"],d["observed"].get("stream"))
    if port==EDGE:
        return data,int(f.headers.get("X-P8-Reader",RESIDENT))
    return data

def load_test(fid,points):
    old=fetch(RESIDENT)
    new=fetch(V2)
    require(new==fetch(V1) and new[:3]==(fid,"history_p8jan09",points) and old[0]!=fid and old[2]!=points,"Parity")
    for port in (V1,V2,RESIDENT):
        gateway.users[port]=0
    gateway.active=V1
    stop=threading.Event()
    readings=[]
    def sample():
        while not stop.is_set():
            t=monotonic()
            r,origin=fetch(EDGE)
            require(origin in (V1,V2,RESIDENT) and r==(old if origin==RESIDENT else new),"Mixed payload")
            readings.append((t,monotonic()-t,r[0],origin))
            sleep(.06)
    stages=[]
    with listen(EDGE,gateway.Gateway), ThreadPoolExecutor(max_workers=2) as pool:
        jobs=[pool.submit(sample) for _ in range(2)]
        try:
            for port in (V1,V2,RESIDENT,V2,V1):
                target=old if port==RESIDENT else new
                require(fetch(port)==target,"Preflight")
                with gateway.lock:
                    gateway.active=port
                start=monotonic()
                sleep(1.6)
                batch=[x for x in readings if x[0]>=start]
                require(len(batch)>=5 and all(x[2]==target[0] and x[3]==port for x in batch),"Route")
                stages.append(dict(port=port,reads=len(batch),fid=target[0]))
        finally:
            stop.set()
            for job in jobs:
                job.result()
    require(fetch(RESIDENT)==old and fetch(V1)==new,"Rollback")
    latency=sorted(x[1]*1000 for x in readings)
    return dict(stages=stages,reads=len(latency),p95_ms=latency[int(len(latency)*.95)],max_ms=max(latency),
                rollback="V1 clone",production="HOLD")

def exercise(cache):
    proof=json.loads((cache/"proof.json").read_bytes())
    path=cache/"forecast.sqlite"
    require(hashlib.sha256(path.read_bytes()).hexdigest()==proof["sha"],"Forecast drift")
    copy=Path("/tmp/control.sqlite")
    copy.write_bytes(path.read_bytes())
    hd.trial.STATE=hd.a.STATE=hd.WORK/"stores"
    hd.trial.select_trial()
    schema.SOCKET=hd.SOCKET
    serve.CONFIG,serve.STATE=hd.a.STATE/"readers.json",hd.a.STATE
    with hd.mysql(),closing(store.connect(copy)) as db:
        hd.setup()
        serve.routes(["mysql"]*3)
        with schema.connect("load") as writer,writer.cursor() as c:
            c.execute("INSERT INTO generations(cut,stage) VALUES (%s,'loading')",(json.dumps(sync.cut(db)),))
            gen=c.lastrowid
            sync.sql_load(db,writer,gen)
            tables=sync.compare(db,writer,gen)
            require(tables["forecast_point"]["n"]==53268 and len(tables)==14,"Tables")
            c.execute("UPDATE generations SET stage='verified' WHERE gen=%s",(gen,))
            sync.promote(writer,gen,0)
        points=list(map(dict,db.execute("SELECT horizon,target,flow,occupancy FROM forecast_point WHERE id=? AND sid=1001 ORDER BY horizon",(proof["fid"],))))
        handler=serve.handler(None,(hd.a.STATE/"read.secret").read_text(),gen)
        with listen(V1,tagged(realtime.handler(copy),V1)), listen(V2,tagged(handler,V2)):
            result=load_test(proof["fid"],points)
            print("SWITCH",json.dumps(result),flush=True)
            print("BROWSER",proof["fid"],flush=True)
            sleep(45)
