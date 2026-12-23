"""One verified publication in a mount-private MySQL, served on loopback only."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
import os
from pathlib import Path
import secrets
import shutil
import time
from urllib.error import HTTPError
from urllib.request import urlopen

from M11 import store,realtime
from M17 import monitor,state
from lambda2.p2 import http_drill as hd,history,schema,serve,sync
from lambda2.p2.fast import PublishedReader
from lambda2.p6.proxy import serve as listen
from lambda2.p6.switch import transfer,point_hash
from .display import build
from .common import WORK,OUT,STREAM,N,prior,check,done,require,base,digest,encoded,percentile,read,guard

PORT = 28879
LIVE = (OUT/"m03.json").exists()
URL = f"http://127.0.0.1:{PORT}/"


def reconcile(fid):
    # The short transport is bounded. Reconcile against both durable inboxes before
    # acknowledging the outbox, including recovery after a stopped UI rehearsal.
    sent,archive = prior("05-sinks"),prior("06-g07")
    require(fid==sent["fid"]==archive["fid"] and
            base.get(archive["marker"]).strip().decode()==archive["sha"]==
            digest(base.get(archive["marker"].rsplit("/",1)[0]+"/manifest.json")),"Missing G07 proof")
    with closing(store.connect(WORK/"sinks.sqlite")) as db, db:
        require(dict(db.execute("SELECT branch,done FROM m16_release WHERE id=?",(fid,)))==
                {"G06":1,"G07":1},"Missing sink")
        pieces = [sorted(r[0] for r in db.execute("SELECT hash FROM m16_piece WHERE branch=? AND id=?",
                                                 (g,fid))) for g in ("G06","G07")]
        pending = sorted(digest(encoded(json.loads(r[0]))) for r in
                         db.execute("SELECT payload FROM g05_out WHERE k=?",(fid,)))
        require(pieces[0]==pieces[1] and len(set(pieces[0]))==sum(sent["forecast_offsets"])==28,"Parts")
        if pending:
            require(pending==pieces[0],"Unconfirmed outbox")
            for name in ("w3_progress","g05_run"):
                db.execute(f"UPDATE {name} SET summary=json_set(summary,'$.state','published') "
                           "WHERE json_extract(summary,'$.forecast_id')=?",(fid,))
            db.execute("DELETE FROM g05_out WHERE k=?",(fid,))
        progress = json.loads(db.execute("SELECT summary FROM w3_progress WHERE stream=?",(STREAM,)).fetchone()[0])
        require(progress["forecast_id"]==fid and progress["state"]=="published","Pending W3")
        stamp, = db.execute("SELECT stamp FROM m17_sink WHERE branch='G06' AND id=? AND finished IS NOT NULL",
                            (fid,)).fetchone()
        db.execute("UPDATE m17_sink SET stream=?,stamp=?,finished=? WHERE branch='G07' AND id=? AND started<=? AND finished IS NULL",
                   (STREAM,stamp,int(archive["at"]*1000),fid,int(archive["at"]*1000)))
    _,report = monitor.local([WORK/"speed.sqlite",WORK/"sinks.sqlite",WORK/"raw.sqlite"])
    require(not report["unavailable"] and not report["faults"] and
            {s["branch"] for s in report["sinks"] if s["finished"] and s["id"]==fid and
             s["stream"]==STREAM}=={"G06","G07"},"Local telemetry")
    report.update(at_ms=state.now(),interval_ms=10000,partitions=[],
                  alerts=["E2E · Ảnh chụp cục bộ sau xử lý, Kafka thử đã đóng."])
    (hd.WORK/"m17").mkdir()
    if LIVE:
        prior("schedule")
        (hd.WORK/"m17/status.json").symlink_to(WORK/"status.json")
        page = build(realtime.WEB.read_bytes())
        realtime.WEB = hd.WORK/"dashboard.html"
        realtime.WEB.write_bytes(page)
    else:
        (hd.WORK/"m17/status.json").write_bytes(encoded(report))


def load(db,fid):
    with closing(base.ro(WORK/"sinks.sqlite")) as src:
        if not db.execute("SELECT 1 FROM forecast_release").fetchone():
            transfer(db,src,fid)
        require(point_hash(db,fid)==point_hash(src,fid),"Drift in G06")
        with db:
            for table in ("m16_release","w3_progress"):
                rows = list(src.execute("SELECT * FROM "+table))
                require(rows,"Empty "+table)
                db.executemany("INSERT OR REPLACE INTO "+table+" VALUES("+",".join("?"*len(rows[0]))+")",rows)
        require(dict(db.execute("SELECT branch,done FROM m16_release WHERE id=?",(fid,)))=={"G06":1,"G07":1},
                "Unfinished forecast")
    history.aliases(db)
    with schema.connect("load") as writer,writer.cursor() as c:
        require(sync.active(c)==0,"Not an empty trial")
        c.execute("INSERT INTO generations(cut,stage) VALUES (%s,'loading')",(json.dumps(sync.cut(db)),))
        gen = c.lastrowid
        sync.sql_load(db,writer,gen)
        report = sync.compare(db,writer,gen)
        for table,n in dict(observation=N*180,minute_batch=180,forecast_point=N*12,
                            forecast_release=1,verified_hour=3,forecast_horizon=12,w3_progress=1).items():
            require(report[table]["n"]==n,table)
        c.execute("UPDATE generations SET stage='verified' WHERE gen=%s AND stage='loading'",(gen,))
        sync.promote(writer,gen,0)
        require(sync.active(c)==gen,"Publication")
    return gen,report


def probe(db,fid,reader,web):
    trace = prior("04-speed")["trace"]
    query = f"stream={STREAM}&forecast_stream={STREAM}&forecast_id={fid}&sensor=1001&forecast_sensor=1001"
    with urlopen(URL,timeout=5) as response:
        page = response.read()
    require(page==realtime.WEB.read_bytes(),"Different HTML")
    data = base.api(PORT,query)
    if LIVE:
        m = data["monitor"]
        require(m["stream"]==STREAM and m["m07"]["state"]=="verified" and not m["stale"]
                and not m["alerts"] and not m["unavailable"] and len(m["partitions"])==24
                and all(r["lag"]==0 and r["committed"]==r["end"] for r in m["partitions"]),"M17 status")
    (web/"status.json").write_text(json.dumps(data,ensure_ascii=False,indent=2))
    obs,fc = data["observed"],data["forecast"]
    require(obs["streams"]==[STREAM] and obs["revision"]==180 and obs["day_metrics"]["samples"]==N*180
            and obs["latest"]["checksum"]==trace["checksum"] and obs["latest"]["coverage"]==1,"Observation")
    latest = obs["sensor"]["latest"]
    require([latest[k] for k in ("sid","flow","occupancy","speed")]==trace["w1"] and
            latest["event"]==trace["raw"]["event_time"],"Trace")
    expected = list(map(dict,db.execute("SELECT horizon,target,flow,occupancy FROM forecast_point "
                                        "WHERE id=? AND sid=1001 ORDER BY horizon",(fid,))))
    require(fc["release"]["id"]==fid and fc["release"]["stream_id"]==STREAM and fc["release"]["rows"]==N*12
            and len(fc["network"])==len(expected)==12 and fc["sensor"]["points"]==expected and
            not data["forecast_pending"] and data["w3"][0]["slots"]==12 and
            data["w3"][0]["state"]=="published" and any(s["branch"]=="G07" and s["id"]==fid
            and s["finished"] for s in data["monitor"]["sinks"]),"Forecast")
    require(data["raw_preview"]==read(WORK/"preview.json") and
            data["raw_preview"]["acknowledged"]==N*180,"Preview")
    require(len(data["comparisons"])==3 and all(x["state"]=="match" and x["delta"]==0
            and x["direct"]["minutes"]==60 for x in data["comparisons"]),"Batch")
    try:
        base.api(PORT,"sensor=-1")
        raise ValueError("Invalid sensor accepted")
    except HTTPError as e:
        require(e.code==400,"Bad status")
    require(base.api(PORT,query.replace(fid,"0"*64))["forecast"]["release"] is None,"Wrong release leaked")
    alt = db.execute("SELECT MIN(sid) FROM forecast_point WHERE sid>1001").fetchone()[0]
    def request(i):
        sid = alt if i%2 else 1001
        start = time.monotonic()
        d = base.api(PORT,query.replace("=1001","="+str(sid)))
        ms = (time.monotonic()-start)*1000
        require(d["observed"]["sensor"]["id"]==d["forecast"]["sensor"]["id"]==sid and
                d["forecast"]["release"]["id"]==fid and d["comparisons"]==data["comparisons"],"Cross-read")
        return ms
    with ThreadPoolExecutor(max_workers=3) as pool:
        times = list(pool.map(request,range(30)))
    return dict(fid=fid,latest=latest,html=digest(page),reads=len(times),p95_ms=percentile(times),
                stats=reader.stats(),sensor400=True,unknown_hidden=True,port=PORT)


def run():
    check()
    prior("08-batch")
    fid = prior("06-g07")["fid"]
    require(os.path.ismount("/tmp") and not Path("/run/mysqld/mysqld.sock").exists() and
            hd.WORK.resolve()==hd.WORK and not (OUT/"11-ui.json").exists(),"Private mount required")
    hd.trial.STATE = hd.a.STATE = hd.WORK/"stores"
    hd.trial.select_trial()
    schema.SOCKET = hd.SOCKET
    serve.CONFIG,serve.STATE = hd.a.STATE/"readers.json",hd.a.STATE
    web = OUT/("web-"+secrets.token_hex(4))
    web.mkdir()
    print("Trial",web.name)
    with hd.mysql(),closing(store.connect(WORK/"speed.sqlite")) as db:
        hd.setup()
        serve.routes(["mysql"]*3)
        (hd.WORK/"m13").mkdir()
        shutil.copyfile(WORK/"preview.json",hd.WORK/"m13/preview.json")
        reconcile(fid)
        gen,report = load(db,fid)
        (web/"sql.json").write_text(json.dumps(report,indent=2))
        print("Verified SQL",gen)
        check()
        with closing(PublishedReader()) as reader:
            handler = serve.handler(None,(hd.a.STATE/"read.secret").read_text(),gen,renderer=reader)
            with listen(PORT,handler):
                api = probe(db,fid,reader,web)
                (web/"api.json").write_text(json.dumps(api,indent=2))
                print("Verified HTTP",web.name,api["p95_ms"])
                deadline = time.monotonic()+300
                while not (web/"browser.json").exists():
                    guard()
                    require(time.monotonic()<deadline,"Browser timeout")
                    time.sleep(1)
                ui = read(web/"browser.json")
                require(ui["stream"]==STREAM and ui["fid"]==fid and ui["passed"] is True and
                        ui["sha256"]==digest((web/"dashboard.png").read_bytes()),"Browser")
    done("09-sql",tables=report,gen=gen,web=web.name)
    done("10-api",web=web.name,**api)
    done("11-ui",web=web.name,receipt=ui,closed=True)


if __name__=="__main__":
    run()
