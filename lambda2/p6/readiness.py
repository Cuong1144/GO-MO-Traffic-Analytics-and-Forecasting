"""Three fresh process groups on the already running P0 infrastructure, never a stack reboot."""
from contextlib import closing
import json
import resource
import subprocess
import sys
import time
from .common import OUT,STATE,STREAM,RUN,base,require,owner,p4,passed,save


def w1(path):
    from M11.inputs import madrid_minute
    from .traffic import decode,START,FIELDS,ring,store,encode,digest,timestamp
    at = madrid_minute(timestamp(START).isoformat())
    with closing(base.ro(base.STATE/"raw.sqlite")) as src:
        # Only the first minute is required for readiness. Avoid sorting 180 minutes of Raw payloads.
        group = list(src.execute("""SELECT hour,minute,p,off,raw FROM journal
                      WHERE stream=? AND hour=? AND minute=? AND archived=1 ORDER BY sid,off""",
                      (STREAM,at.strftime("%Y-%m-%dT%H"),at.minute)))
    positions = dict.fromkeys(range(3),0)
    items = decode(group,START,0,positions)
    ids = [r["sensor_id"] for r in items]
    with (OUT.parent/"p6/fast.jsonl").open() as reference:
        expected = json.loads(reference.readline())
    samples = [(r["sensor_id"],*[r[k] for k in FIELDS]) for r in items]
    require(len(group)==expected["raw"] and len(ids)==4439 and digest(encode(samples))==expected["sha"],
            "Input mismatch")
    require(not path.exists(),"Use a clean readiness DB")
    store.initialize(path)
    with closing(store.connect(path)) as db:
        ring.init(db)
        reader = ring.Ring(db,STREAM,ids)
        with db:
            db.execute("BEGIN IMMEDIATE")
            reader.advance(db,START,ring.frame(ids,items),positions)
    with closing(base.ro(path)) as db,closing(base.ro(base.STATE.parent/"p6/fast.sqlite")) as ref:
        sql = "SELECT version,body FROM outbox WHERE stream=? AND t=?"
        args = (STREAM,START)
        version,body = db.execute(sql,args).fetchone()
        require((version,body)==tuple(ref.execute(sql,args).fetchone()),"W1 mismatch")
    return dict(version=version,keys=len(ids),disk_bytes=sum(f.stat().st_size for f in STATE.glob(path.name+"*")))


def batch():
    from M10 import inputs,batch as m10
    from M09.common import digest,encoded
    from lambda2.p4.archive import reader
    sessions = json.loads((OUT.parent/"p4_p6/05-batch.json").read_bytes())["sessions"]
    session, = [r for r in sessions if r["slots"]==12]
    fid = session["id"]
    parent = "/gomo/forecast/forecast_id="+fid
    manifest = reader.read(parent+"/manifest.json")
    doc = json.loads(manifest)
    ident = doc["identity"]
    require(reader.read(parent+"/"+m10.READY).strip()==digest(manifest).encode()
            and digest(encoded(ident))==fid==doc["forecast_id"]
            and ident["checkpoint_sha256"]==p4.CHECKPOINT,"Batch identity")
    pred = p4.predictor()
    window = inputs.prepare(ident["sources"][-1]["marker"],inputs.CATALOG,pred.sensor_ids,
                            pred.history,pred.horizon,reader)
    require(not window.missing_hours and window.sources==ident["sources"] and
            window.snapshot==ident["sensor_snapshot_id"],"Batch source")
    table = m10.arrow_table(window.origin,pred.sensor_ids,pred.predict_at(window.values,window.origin))
    content = reader.read(parent+"/data/"+m10.FILE)
    require(m10.checked_orc(content,ident,pred.sensor_ids)==doc["file"]
            and table.num_rows==53268 and table.equals(m10.forecast_table(content,ident,pred.sensor_ids)),
            "Batch output")
    return dict(id=fid,points=table.num_rows,orc_bytes=len(content),changed=0)


def child(mode):
    start = time.monotonic()
    result = dict(w1=w1(STATE/(mode+"-ready.sqlite")))
    result["first_w1_s"] = time.monotonic()-start
    if mode=="batch":
        result["batch"] = batch()
    r = resource.getrusage(resource.RUSAGE_SELF)
    result.update(peak_kib=r.ru_maxrss,cpu_s=r.ru_utime+r.ru_stime,read_blocks=r.ru_inblock,
                  write_blocks=r.ru_oublock)
    save("worker-"+mode,result)


def run():
    from .tune import candidate,query,PORT,QUERY
    base.stack.configure_g01()
    before = base.stack.inspect()
    require(before["ready"],"Not ready")
    require(not (OUT/"ready-view.json").exists(),"Use a new run")
    results = {}
    for mode in ("view","live","batch"):
        start = time.monotonic()
        with candidate(pilot=True) as counters:
            _,data = query(PORT,QUERY)
            obs = data["observed"]["latest"]["checksum"]
            fid = data["forecast"]["release"]["id"]
            require((obs,fid)==(base.api(8767,QUERY.split("?")[1])["observed"]["latest"]["checksum"],
                               counters()["pilot"]["fid"]),"Wrong startup response")
            http_s = time.monotonic()-start
            worker = None
            if mode!="view":
                subprocess.run([sys.executable,"-B","-u","-m","lambda2.p6.readiness",mode],
                               check=True,timeout=120)
                worker = json.loads((OUT/("worker-"+mode+".json")).read_bytes())
            _,again = query(PORT,QUERY)
            require(again["observed"]["latest"]["checksum"]==obs and
                    again["forecast"]["release"]["id"]==fid,"Startup drift")
            ready_s = time.monotonic()-start
            api = counters()
            results[mode] = dict(http_s=http_s,ready_s=ready_s,api=api,worker=worker,
                                 cpu_s=api["cpu_s"]+(worker or {}).get("cpu_s",0),
                                 peak_upper_kib=api["peak_kib"]+(worker or {}).get("peak_kib",0))
            passed("ready-"+mode,**results[mode])
    after = base.stack.inspect()
    require(after["ready"] and before["services"]==after["services"],"Changed services")
    passed("readiness",modes=results,services_unchanged=True)


if __name__=="__main__":
    require(RUN.startswith("p6perf"),"Use a dedicated trial")
    if sys.argv[1:] in (["live"],["batch"]):
        base.guard()
        child(sys.argv[1])
    else:
        with owner("tune"):
            run()
