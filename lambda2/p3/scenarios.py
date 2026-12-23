"""Explicit expectations for changes in policy, independent of V1 calculations."""
from contextlib import closing
from hashlib import sha256
import json
import time
import pymysql

from M09.common import MADRID
from M11 import store
from M13.events import event,instant
from M14.clean import clean
from M14.windows import timestamp
from lambda2.p2.schema import connect
from . import policy as p,ring
from .common import STATE,owner,passed,previous,require

T = 27360540
trial = "sensor_clock"


def add(db,stream,at,sid,part,off,now,flow):
    source,name = stream.split("_",1)
    data = event(source,name,sid,timestamp(at),1,[flow,20,10],"N","0")
    row = clean(dict(data,ingested_at=timestamp(now).isoformat()),str(sid).encode())
    p.accept(db,row,part,off,now)


def denied(fn,*args):
    try:
        fn(*args)
    except ValueError:
        return
    raise AssertionError("Invalid operation succeeded")


def forecast_hash():
    h = sha256()
    with connect("read") as db,db.cursor() as c:
        c.execute("SELECT gen FROM publication WHERE slot=1")
        h.update(repr(c.fetchone()).encode())
        c.execute("SELECT id,summary FROM forecast_release ORDER BY id")
        rows = c.fetchall()
        require(len(rows)==9,"Historical forecasts")
        h.update(repr(rows).encode())
        with db.cursor(pymysql.cursors.SSCursor) as points:
            points.execute("SELECT * FROM forecast_point ORDER BY id,sid,horizon")
            n = 0
            for row in points:
                h.update(repr(row).encode()+b"\n")
                n+=1
            require(n==479412,"Incomplete forecast history")
    return h.hexdigest()


def minute(db,stream,t,sid=-1):
    body = db.execute("SELECT body FROM outbox WHERE stream=? AND t=?",(stream,t)).fetchone()[0]
    return ring.stats(body,sid)


def run():
    previous("04-wire")
    previous("04-history")
    history = forecast_hash()
    path = STATE/("policy-"+str(time.time_ns())+".sqlite")
    store.initialize(path)
    with closing(store.connect(path)) as db:
        p.init(db)
        rules = p.Rules(partition_clock=True,idle_minutes=3,grace=1,gaps=True,coverage=.8)
        p.configure(db,trial,T,T,[1,2,3],rules)
        # A sensor is absent for the entire quarter. Another has only one valid sample.
        for i in range(15):
            if i!=7:
                add(db,trial,T+i,1,0,i,T+i,10)
        add(db,trial,T+12,2,1,0,T+14,30)
        require(p.watermark(db,trial,T+14)==T+11,"Slow partition lost")
        # p2 has never sent a record. p1 is now idle. Live deadline stays disabled.
        add(db,trial,T+16,1,0,15,T+17,40)
        require(p.advance(db,trial,T+17)==T+15,"Idle partition")
        require(p.watermark(db,trial,T+100)==T+15,"Implicit wall clock")
        row = minute(db,trial,T+7)
        require(row["minute"]["samples"]==0 and row["minute"]["flow"]["mean"] is None,"W1 missing")
        original,body = db.execute("SELECT version,body FROM closed WHERE t=?",(T,)).fetchone()
        a,b,c = json.loads(body)["data"]
        require(a["received"]==14 and a["traffic_intensity"]==10 and a["sums"]["traffic_intensity"]==140
                and b["traffic_intensity"] is None and b["valid"]["traffic_intensity"]==1 and
                c["status"]=="missing" and c["sums"]["traffic_intensity"] is None,"Low coverage or missing")
        denied(p.switch,db,trial,T+16,p.Rules())
        p.switch(db,trial,T+15,p.Rules(partition_clock=True,live_delay=2,gaps=True))
        denied(p.watermark,db,trial,T+15,T+60)
        require(p.advance(db,trial,T+62)==T+60,"Live deadline")
        # A late message after the hour cannot move the original version.
        add(db,trial,T+7,1,0,16,T+63,25)
        add(db,trial,T+7,1,0,17,T+64,25)
        denied(add,db,trial,T+7,1,0,18,T+64,26)
        require(db.execute("SELECT count(*) FROM m17_late").fetchone()[0]==2,"Repeated correction")
        evidence = dict(db.execute("SELECT branch,id FROM m17_late"))
        require(set(evidence)=={"G03","G04"},"M17 late evidence")
        reason = "Recovered missing minute"
        child = p.correct(db,evidence["G04"],original,reason)
        require(child==p.correct(db,evidence["G04"],original,reason),"Non-idempotent correction")
        denied(p.correct,db,evidence["G04"],original,"Another replacement")
        revision = json.loads(db.execute("SELECT payload FROM m17_revision WHERE version=?",(child,)).fetchone()[0])
        require(revision["data"][0]["traffic_intensity"]==11 and revision["data"][1]["traffic_intensity"] is None,
                "Did not preserve the original threshold")
        parent = db.execute("SELECT version FROM outbox WHERE t=?",(T+7,)).fetchone()[0]
        updated = p.correct_minute(db,evidence["G03"],parent,reason)
        revised = json.loads(db.execute("SELECT payload FROM m17_revision WHERE version=?",(updated,)).fetchone()[0])
        require(revised["totals"][0][-1][:3]==[1,25,1] and revised["totals"][-1][-1][:3]==[8,95,8],
                "Wrong W1 revision")
        require(db.execute("SELECT body FROM closed WHERE t=?",(T,)).fetchone()[0]==body and
                minute(db,trial,T+7)["minute"]["samples"]==0,"Mutated original")
        add(db,trial,T+60,3,2,0,T+63,55)
        require(p.advance(db,trial,T+77)==T+75,"Next hour blocked")
        missing = json.loads(db.execute("SELECT body FROM closed WHERE t=?",(T+30,)).fetchone()[0])
        require(all(d["status"]=="missing" and d["traffic_intensity"] is None for d in missing["data"])
                and minute(db,trial,T+60)["minute"]["flow"]["sum"]==55,"Empty quarter or recovery")
        p.switch(db,trial,T+75,p.Rules())
        # Replay must never infer the end from the wall clock.
        replay = "sim_end"
        p.configure(db,replay,T,T,[1],p.Rules(live_delay=0,gaps=True))
        add(db,replay,T,1,0,0,T,80)
        require(p.advance(db,replay,T+2000)==T and p.advance(db,replay,T+2000,T+15)==T+15,"Replay end")
        require(minute(db,replay,T+14)["15"]["flow"]["mean"]==80,"Replay coverage")
        # A minute may be late for W1 while still in time for W2.
        split = "sim_split"
        p.configure(db,split,T,T,[1],p.Rules(gaps=True))
        add(db,split,T+1,1,0,20,T+1,40)
        p.advance(db,split,T+1)
        add(db,split,T,1,0,21,T+2,10)
        p.advance(db,split,T+15,T+15)
        block = db.execute("SELECT body FROM closed WHERE stream=? AND t=?",(split,T)).fetchone()[0]
        require(json.loads(block)["data"][0]["traffic_intensity"]==25 and
                minute(db,split,T)["minute"]["samples"]==0 and
                [r[0] for r in db.execute("SELECT branch FROM m17_late WHERE stream=?",(split,))]==["G03"],
                "W1 and W2 closed together")
        # Two UTC instants can share a Madrid wall minute. Day rollover resets only day sums.
        dst = []
        for name,start in (("spring","2022-03-27T00:45Z"),("fall","2022-10-30T00:45Z"),
                           ("midnight","2022-01-01T22:45Z")):
            stream="sim_"+name
            t = int(instant(start).timestamp())//60
            p.configure(db,stream,t,t,[1],p.Rules(gaps=True))
            for i in range(30):
                add(db,stream,t+i,1,0,i,t+i,2)
            p.advance(db,stream,t+30,t+30)
            result = minute(db,stream,t+29)
            require(result["30"]["flow"]["sum"]==60 and result["day"]["samples"]==
                    (15 if name=="midnight" else 30),"Madrid calendar")
            dst.append([timestamp(t+i).astimezone(MADRID).isoformat() for i in (14,15)])
        require(dst[0][1].endswith("03:00:00+02:00") and dst[1][1].endswith("02:00:00+01:00"),"DST offset")
        require(forecast_hash()==history,"Changed forecast history")
        passed("05-policy",db=path.name,idle=True,lagging=True,deadline=True,explicit_end=True,
               empty_quarter=True,next_hour=True,late_dedup=True,separate_clocks=True,
               coverage=.8,w1_revised=updated,w2_original=original,
               w2_revised=child,revised_flow=11,old_flow=10,forecast_rows=479412,
               forecast_release_hash=history,madrid=dst)


if __name__=="__main__":
    with owner("policy"):
        run()
