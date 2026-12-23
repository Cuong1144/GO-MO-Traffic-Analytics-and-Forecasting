"""Kafka W2 fan-out to G05 and G08, then forecast fan-out to G06 and G07."""
from contextlib import closing
import json
import time
import sqlite3
from confluent_kafka import Consumer,Producer,TopicPartition
from confluent_kafka.admin import NewTopic
from M11 import store
from M12.clients import TOPICS,QUARTER,FORECAST
from M15.window import Network
from M16 import forecast
from lambda2.p3 import contract
from lambda2.p8.transport import broker,HOST
from .stream import CAT,LIVE
from .live import commit,running
from .common import (STREAM,WORK,TAG,N,prior,guard,check,done,base,require,p4,digest,encoded)

W = "gomo."+TAG+".w2"
F = "gomo."+TAG+".forecast"


def send(topic,rows):
    w = Producer({"bootstrap.servers":HOST,"enable.idempotence":True,"acks":"all","message.timeout.ms":30000})
    counts = [0]*3
    errors = []
    def ack(err,msg):
        if err or msg.offset()!=counts[msg.partition()]:
            errors.append(str(err or "gap"))
        else:
            counts[msg.partition()]+=1
    for key,payload in rows:
        w.poll(0)
        w.produce(topic,key=str(key).encode(),value=payload,on_delivery=ack)
    require(not w.flush(40) and not errors,"Delivery gap")
    return counts


def receive(topic,branch,counts,db,*,live=LIVE):
    c = Consumer({"bootstrap.servers":HOST,"group.id":TAG+"-"+branch,"enable.auto.commit":False,
                  "enable.auto.offset.store":False,"allow.auto.create.topics":False})
    try:
        parts = [TopicPartition(topic,p,0) for p in range(3)]
        require([c.get_watermark_offsets(t,timeout=10) for t in parts]==[(0,n) for n in counts],"Bounds")
        c.assign(parts)
        pos = [0]*3
        while sum(pos)<sum(counts):
            guard()
            batch = c.consume(2000,timeout=2)
            require(batch,"Read stalled")
            for msg in batch:
                p = msg.partition()
                require(not msg.error() and pos[p]==msg.offset(),"Offset")
                pos[p]+=1
                yield msg
        require(pos==counts,"Readback")
        if live:
            db.commit()
            commit(c,branch,pos)
    finally:
        c.close()


def transfer(admin,db,src,model,frames,token,*,history_stream=None):
    stream=history_stream or STREAM
    live=LIVE and not history_stream
    if history_stream:
        require(history_stream.startswith("history_") and db.execute("PRAGMA database_list").fetchone()[2].startswith("/tmp/"),"Private history trial")
    if not live:
        for topic,kind in ((W,QUARTER),(F,FORECAST)):
            admin.create_topics([NewTopic(topic,3,1,config=TOPICS[kind].config())])[topic].result(timeout=15)
    cuts = send(W,src.execute("SELECT sid,body FROM w2 ORDER BY t,sid"))
    require(sum(cuts)==12*N and min(cuts)>0,"W2 count")
    db.execute("CREATE TABLE inbox(branch,t,sid,p,off,ms,body,PRIMARY KEY(branch,t,sid)) WITHOUT ROWID")
    for branch in ("G05","G08"):
        with db:
            for msg in receive(W,branch,cuts,db,live=live):
                body = msg.value()
                doc = contract.decode(body,msg.key(),CAT["version"])
                t = contract.slot(doc)
                allowed=("complete","missing") if history_stream else ("complete",)
                require(t in frames and doc["stream_id"]==stream and doc["status"] in allowed
                        and (not history_stream or doc["source_interval_min"]==15),"W2 scope")
                require(src.execute("SELECT body FROM w2 WHERE t=? AND sid=?",(t,doc["sensor_id"])).fetchone()[0]==body,
                        "W2 mismatch")
                db.execute("INSERT INTO inbox VALUES(?,?,?,?,?,?,?)",(branch,t,doc["sensor_id"],
                           msg.partition(),msg.offset(),msg.timestamp()[1],body))
        print("W2",branch,sum(cuts))
        if live and branch=="G08":
            # M07's trigger is the committed inbox. It has no forecast dependency.
            done("g08-ready",cluster=token,offsets=cuts,frames=frames,catalog=CAT["id"],
                 generation=1,version=digest(encoded([STREAM,CAT["id"],frames,cuts,token])))
    net = Network(db,model,.8)
    forecast.initialize(db)
    for i,t in enumerate(frames):
        with db:
            for sid,p,ms,body in db.execute("SELECT sid,p,ms,body FROM inbox WHERE branch='G05' AND t=? ORDER BY sid",(t,)):
                net.stage(contract.legacy(json.loads(body)),str(sid).encode(),p,ms)
        info, = list(net.advance(stream,0))
        require(info["state"]==("warming" if i<11 else "queued"),"Wrong forecast boundary")
    fid = info["forecast_id"]
    require(info["missing_slots"]==0 and info["coverage"]>=.8,"W3")
    hist = send(F,db.execute("SELECT k,payload FROM g05_out WHERE k=? ORDER BY id",(fid,)))
    require(sum(hist)==28,"Forecast pieces")
    for branch in ("G06","G07"):
        with db:
            for msg in receive(F,branch,hist,db,live=live):
                require(msg.key()==fid.encode(),"Forecast key")
                forecast.stage(db,branch,json.loads(msg.value()))
    left,a = forecast.assemble(db,"G06",fid,model)
    right,b = forecast.assemble(db,"G07",fid,model)
    require(a.equals(b) and left==right and a.num_rows==53268 and left["identity"]["stream_id"]==stream,
            "Sink mismatch")
    forecast.drain(db,"G06",model)
    require(db.execute("SELECT count(*) FROM forecast_point WHERE id=?",(fid,)).fetchone()[0]==53268,
            "Incomplete G06")
    return dict(fid=fid,grid=a.num_rows,frames=frames,inference_ms=info["inference_ms"],coverage=info["coverage"],
                w2_offsets=cuts,forecast_offsets=hist,cluster=token,checkpoint=model.version)


def run():
    check()
    frames = prior("04-speed")["frames"]
    path = WORK/"sinks.sqlite"
    require(not path.exists(),"Fresh sinks required")
    store.initialize(path)
    if LIVE:
        (WORK/"sinks.sqlite.ready").touch()
    loc = WORK/"bus"
    loc.mkdir()
    model = p4.predictor()
    WORK.chmod(0o711)
    try:
        with closing(store.connect(path)) as db,closing(base.ro(WORK/"speed.sqlite")) as src:
            db.execute("PRAGMA cache_size=-98304")
            db.execute("PRAGMA wal_autocheckpoint=8192")
            with (running() if LIVE else broker(loc,guard)) as (admin,_,token):
                result = transfer(admin,db,src,model,frames,token)
                del admin
    finally:
        if not LIVE:
            WORK.chmod(0o700)
    done("05-sinks",**result,broker_closed=not LIVE)


if __name__=="__main__":
    run()
