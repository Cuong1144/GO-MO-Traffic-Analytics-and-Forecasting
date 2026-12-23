"""T05/T08. Serve the real M11 pair and a private, advancing replay pair on one gateway."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack,closing
from http.client import HTTPConnection
import json
import threading
import time
from M11 import store,realtime
from M13.events import encode
from M09.common import MADRID
from M14.windows import timestamp
from lambda2.p3.ring import unpack
from .common import base,p4,STREAM,STATE,OUT,require,previous,passed,owner,digest,encoded,append
from .proxy import PORT,Route,fetch,handler,serve
from .verify import QUERY,status,proof

TRIAL = "/trial"+QUERY
clock = time.monotonic


def send_minute(source,db,i,v2):
    t = p4.frames[0]["t"]+i
    event = timestamp(t).isoformat()
    meta = json.loads(source.execute("SELECT summary FROM minute_batch WHERE event=?",(event,)).fetchone()[0])
    if v2:
        head,array = unpack(source.execute("SELECT body FROM outbox WHERE t=?",(t,)).fetchone()[0])
        rows = [(sid,*[int(row[k]) if row[k+1] else None for k in (1,3,5)])
                for sid,row in zip(head["ids"],array[0,:-1],strict=True)]
    else:
        rows = list(map(tuple,source.execute("SELECT sid,flow,occupancy,speed FROM observation WHERE event=? ORDER BY sid",
                                             (event,))))
    require(len(rows)==4439 and meta["checksum"]==digest(encode(rows)),
            "Corrupt minute")
    meta["time_madrid"]=timestamp(t).astimezone(MADRID).isoformat()
    require(store.apply_minute(db,meta,rows)==i+1,"Replay gap")
    require(store.apply_minute(db,meta,rows) is None,"Duplicate accepted")


def transfer(db,source,fid):
    with db:
        db.execute("BEGIN IMMEDIATE")
        for name in ("forecast_stream","forecast_point","forecast_horizon","forecast_release"):
            rows = list(source.execute("SELECT * FROM "+name+" WHERE id=?",(fid,)))
            require(len(rows)=={"forecast_point":53268,"forecast_horizon":12}.get(name,1),"Incomplete "+name)
            db.executemany("INSERT INTO "+name+" VALUES("+",".join("?"*len(rows[0]))+")",rows)
        require(point_hash(db,fid)==point_hash(source,fid),"Changed forecast")


def point_hash(db,fid):
    return digest(encoded(list(map(tuple,db.execute("SELECT * FROM forecast_point WHERE id=? ORDER BY sid,horizon",(fid,))))))


def cut(db,rows):
    batches = list(map(tuple,db.execute("SELECT event,checksum FROM minute_batch ORDER BY event")))
    n = len(batches)
    require(n and all(mark==rows[i]["sha"] and event==timestamp(rows[i]["t"]).isoformat()
                      for i,(event,mark) in enumerate(batches)),"Invalid cut")
    snapshot = json.loads((OUT.parent/"p2/02-catalog.json").read_bytes())["versions"]["sqoop_daa556f2647ede7977bd2b0c"]
    return dict(stream=STREAM,minutes=n,version=digest(encoded(batches)),snapshot=snapshot["id"],
                checkpoint=p4.CHECKPOINT,positions=rows[n-1]["positions"],
                totals=digest(encoded(list(map(tuple,db.execute("SELECT * FROM observed_total ORDER BY day,sid"))))),
                forecasts={fid:point_hash(db,fid) for fid, in db.execute("SELECT id FROM forecast_release")})


def drain():
    c = HTTPConnection("127.0.0.1",PORT,timeout=12)
    try:
        c.request("GET",QUERY,headers={"X-P6-Drain":"1"})
        r = c.getresponse()
        require(r.status==200 and json.loads(r.read())["observed"]["latest"],"Lost in-flight request")
        return r.getheader("X-Generation")
    finally:
        c.close()


def reader(path,stop,seen):
    while not stop.is_set():
        begin = clock()
        code,_,body,gen = fetch(PORT,path)
        require(code==200,"Routing error "+str(code))
        doc = json.loads(body)
        obs = doc["observed"]
        seen.append((int(gen),obs["revision"],obs["latest"]["checksum"],(clock()-begin)*1000))
        stop.wait(.05)


def run():
    previous("fast")
    previous("01-api")
    rows = [json.loads(line) for line in (OUT/"fast.jsonl").read_text().splitlines()]
    fid = rows[-1]["fid"]
    old = json.loads((OUT.parent/"p4/01-resume.json").read_bytes())["forecast_id"]
    require(fid!=old,"Need distinct release IDs")
    route = Route()
    with ExitStack() as stack:
        source = stack.enter_context(closing(base.ro(STATE/"fast.sqlite")))
        paths = []
        for port in (28768,28769):
            path = STATE/(str(time.time_ns())+".sqlite")
            store.initialize(path)
            paths.append(path)
            stack.enter_context(serve(port,realtime.handler(path,demo={"batches":180,"interval_seconds":60})))
        old_db,new_db = [stack.enter_context(closing(store.connect(p))) for p in paths]
        for db in (old_db,new_db):
            db.execute("PRAGMA cache_size=-98304")
            db.execute("PRAGMA wal_autocheckpoint=16384")
        for i in range(176):
            send_minute(source,old_db,i,False)
            send_minute(source,new_db,i,True)
        stack.enter_context(serve(PORT,handler(route)))
        stop = threading.Event()
        pool = stack.enter_context(ThreadPoolExecutor(3))
        series = [[],[]]
        clients = [pool.submit(reader,path,stop,log) for path,log in zip((QUERY,TRIAL),series)]
        try:
            require(status(PORT,TRIAL)["demo"]["batches"]==180,"Demo")
            shared = proof()
            require(shared==previous("01-api")["shared"],"Changed upstream")
            a,b = cut(old_db,rows),cut(new_db,rows)
            require(a==b,"Not at same barrier")
            require(not route.change(("v1",0),"v2",a,dict(b,snapshot=None)),"Missing snapshot")
            delayed = dict(b["positions"])
            delayed["1"]-=1
            require(not route.change(("v1",0),"v2",a,dict(b,positions=delayed)),"Behind partition")
            inflight = pool.submit(drain)
            require(route.entered.wait(5),"No pinned request")
            require(route.change(("v1",0),"v2",a,b),"Switch failed")
            route.resume.set()
            require(inflight.result()=="0","Changed active request")
            for i in range(176,180):
                send_minute(source,new_db,i,True)
                time.sleep(.25)
            transfer(new_db,source,fid)
            def history():
                for path,release in [(QUERY,old),(TRIAL,fid)]:
                    fc = status(PORT,path+"&forecast_id="+release)["forecast"]
                    require(fc["release"]["id"]==release and len(fc["network"])==12,"Release missing")
            history()
            latest = cut(new_db,rows)
            start = clock()
            require(not route.change(("v2",1),"v1",latest,cut(old_db,rows)),"Regressed minute")
            for i in range(176,180):
                send_minute(source,old_db,i,False)
            require(not route.change(("v2",1),"v1",latest,cut(old_db,rows)),"Lost published ID")
            transfer(old_db,source,fid)
            require(proof()==shared and route.change(("v2",1),"v1",latest,cut(old_db,rows)),"Rollback failed")
            history()
            elapsed = clock()-start
            time.sleep(.5)
        finally:
            stop.set()
            route.resume.set()
            for client in clients:
                client.result()
        for idx,log in enumerate(series):
            require(sorted(set(g for g,*_ in log))==[0,1,2],"Missing generation")
            require(all(g<=h and n<=m for (g,n,*_),(h,m,*_) in zip(log,log[1:])),"Read regression")
            if idx:
                require({n for _,n,*_ in log}==set(range(176,181)) and
                        all(sha==rows[n-1]["sha"] for _,n,sha,_ in log),"Minute gap")
        passed("02-routing",requests=list(map(len,series)),errors=0,sequence=["v1","v2","v1"],
               rollback_s=elapsed,minutes=180,added=4,blocked=["snapshot","partition","minutes","forecast"],
               ids=[old,fid],drained=True,duplicates=0,databases=[p.name for p in paths])


if __name__=="__main__":
    with owner("gateway"):
        run()
