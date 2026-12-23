"""Reduced 15-minute historical replay. No minute upsampling or production routes."""
from contextlib import closing
from datetime import datetime, timezone, timedelta
from pathlib import Path
import sys, json, sqlite3, os, hashlib
from M11 import store
from M13.events import history, encode
from M14.clean import clean
from lambda2.p3 import contract
from lambda2.p7.history_check import read_control
from ..e2e import bus
from ..e2e.common import require, services, p4, guard
from ..transport import broker, NewTopic
from lambda2.p2 import history as aliases

state=Path("/var/lib/gomo-p8")
cache=state/"history-p8"
stream="history_p8jan09"

def check():
    guard()
    require(json.loads((state/"progress").read_bytes())["stage"]=="idle","Worker busy")

def replay(source):
    control,_=read_control(source)
    start=datetime(2022,1,9,9,tzinfo=timezone.utc)
    frames=list(range(int(start.timestamp())//60,int(start.timestamp())//60+180,15))
    work=Path("/tmp/p8-history")
    work.mkdir(mode=0o711)
    model=p4.predictor()
    ids=sorted(map(int,model.sensor_ids))
    keys=set(ids)
    path=work/"forecast.sqlite"
    store.initialize(path)
    with closing(store.connect(path)) as db, closing(sqlite3.connect(work/"source.db")) as src:
        with broker(work,check) as (admin,_,token):
            topic="gomo.p8.history.raw"
            admin.create_topics([NewTopic(topic,3,1)])[topic].result(timeout=15)
            rows=history(source/"day.csv","p8jan09",start,start+timedelta(hours=3))
            cuts=bus.send(topic,((r["sensor_id"],encode(dict(r,ingested_at=datetime.now(timezone.utc).isoformat()))) for r in rows))
            require(sum(cuts)==control["sensors"]*12,"Historical source")
            print("Raw",cuts)
            src.execute("CREATE TABLE raw(t,sid,body,PRIMARY KEY(t,sid))")
            src.execute("CREATE TABLE w2(t,sid,body,PRIMARY KEY(t,sid))")
            outside=0
            for msg in bus.receive(topic,"G02",cuts,db,live=False):
                doc=clean(json.loads(msg.value()),msg.key())
                sid=doc["sensor_id"]
                if sid not in keys:
                    outside+=1
                    continue
                src.execute("INSERT INTO raw VALUES(?,?,?)",(contract.slot(doc),sid,encode(doc)))
            missing=0
            for t in frames:
                data=dict(src.execute("SELECT sid,body FROM raw WHERE t=?",(t,)))
                missing+=len(ids)-len(data)
                for sid in ids:
                    samples=[json.loads(data[sid])] if sid in data else []
                    w=contract.build(stream,sid,t,15,samples,bus.CAT["version"])
                    src.execute("INSERT INTO w2 VALUES(?,?,?)",(t,sid,encode(w)))
            require(sum(cuts)-outside+missing==12*len(ids),"Axis")
            print("Grid",missing,outside)
            result=bus.transfer(admin,db,src,model,frames,token,history_stream=stream)
            del admin
        aliases.aliases(db)
        db.commit()
        result.update(raw=cuts,missing=missing,outside=outside,source=control["source"],stream=stream)
        cache.mkdir(mode=0o700,exist_ok=True)
        tmp=cache/"candidate.tmp"
        with closing(sqlite3.connect(tmp)) as dest:
            db.backup(dest)
        result["sha"]=hashlib.sha256(tmp.read_bytes()).hexdigest()
        tmp.replace(cache/"forecast.sqlite")
        (cache/"proof.json").write_text(json.dumps(result))
        print("PASS",json.dumps(result))

def archive(source):
    import pyarrow as pa
    import pyarrow.orc as orc
    from M10 import batch
    from M16 import forecast, raw
    from ..e2e.common import base, digest, encoded
    proof=json.loads((cache/"proof.json").read_bytes())
    path=cache/"forecast.sqlite"
    require(digest(path.read_bytes())==proof["sha"],"SQLite drift")
    fid=proof["fid"]
    ui=json.loads((source.parent/"p8-history-ui.json").read_bytes())
    require(ui["fid"]==fid and ui["stream"]==stream and len(ui["rows"])==12,"Dashboard")
    model=p4.predictor()
    with closing(base.ro(path)) as db:
        doc,table=forecast.assemble(db,"G07",fid,model)
        require(doc["identity"]["stream_id"]==stream and digest(encoded(doc["identity"]))==fid,"G07 identity")
        points={(sid,h):(flow,occ) for sid,h,flow,occ in db.execute(
            "SELECT sid,horizon,flow,occupancy FROM forecast_point WHERE id=?",(fid,))}
    require(len(points)==table.num_rows==53268,"G06 grid")
    root="/gomo/v2/p8history_"+fid[:16]+"/forecast"
    database="gomo_p8history_"+fid[:16]
    parent=root+"/forecast_id="+fid
    loc=parent+"/data"
    buf=pa.BufferOutputStream()
    orc.write_table(table,buf,compression="snappy")
    data=buf.getvalue().to_pybytes()
    name=batch.table_name(database)
    meta=encoded(dict(doc,file=batch.checked_orc(data,doc["identity"],model.sensor_ids),
                      orc_location=loc,hive_table=name))
    check()
    raw.store(loc+"/"+batch.FILE,data)
    raw.store(parent+"/manifest.json",meta)
    require(batch.forecast_table(base.get(loc+"/"+batch.FILE),doc["identity"],model.sensor_ids).equals(table),"ORC readback")
    print("ORC",table.num_rows)
    batch.register(root,database,loc,fid)
    rows=batch.hive(f"SELECT * FROM {name} WHERE forecast_id='{fid}';").splitlines()
    for line in rows:
        _,_,h,sid,flow,occ,part=line.split("\t")
        require(part==fid and points.pop((int(sid),int(h)))==(float(flow),float(occ)),"G06/G07 mismatch")
    require(not points,"Missing Hive rows")
    check()
    marker=parent+"/"+batch.READY
    raw.store(marker,(digest(meta)+"\n").encode())
    require(base.get(marker).strip().decode()==digest(base.get(parent+"/manifest.json")),"Marker")
    return dict(fid=fid,rows=len(rows),table=name,marker=marker,sha=digest(meta),different=0)


if __name__=="__main__":
    require(os.path.ismount("/tmp") and not Path("/run/mysqld/mysqld.sock").exists(),"Private mount")
    check()
    before=services()
    if sys.argv[2]=="replay":
        replay(Path(sys.argv[1]))
    elif sys.argv[2]=="switch":
        from .history_switch import exercise
        exercise(cache)
    elif sys.argv[2]=="archive":
        receipt=archive(Path(sys.argv[1]))
    elif sys.argv[2]=="restore":
        from .restore_trial import trial
        trial()
    elif sys.argv[2]=="readers":
        from .restore_trial import recheck
        recheck(Path(sys.argv[1]))
    else:
        raise ValueError("Unknown mode")
    require(services()==before,"Clone services changed")
    check()
    if sys.argv[2]=="archive":
        print("ARCHIVE",json.dumps(receipt))
