"""Move G06 at a sealed W3 boundary. Extend the three-hour fixture by one relabelled hour."""
from contextlib import closing
from collections import deque
import json
import sqlite3
import time
import numpy as np
from M09.common import MADRID,SLOT
from M10 import batch
from M11 import store
from M13.events import encode
from M15.window import Network,stamp
from M16 import forecast
from M17 import state
from lambda2.p6.switch import point_hash
from .common import (V1,V2,STATE,START,STREAM,base,p4,require,previous,event,owner,digest,encoded,safety)
from . import gates,serving,timing,catalog
from .common import CLOCK,OUT
from .dashboard import Dashboard
from .budget import yield_to_measurements


def outputs():
    model = p4.predictor()
    window = deque(maxlen=12)
    with closing(sqlite3.connect(":memory:")) as db,closing(base.ro(p4.G05)) as src:
        db.executescript(store.SCHEMA+state.SCHEMA)
        forecast.initialize(db)
        net = Network(db,model)
        for i in range(16):
            safety()
            tick = START//15+i
            frame = np.full((4439,2),np.nan,dtype=np.float32)
            rows = src.execute("SELECT sid,body,ms FROM incoming WHERE tick=? ORDER BY sid",
                               (START//15+i%12,)).fetchall()
            require(len(rows)==4439,"Missing frame")
            with db:
                for sid,body,ms in rows:
                    item = json.loads(body)
                    require(item.pop("event_id")==digest(encode(item)),"Input drift")
                    if i>=12:
                        item.update(event_time=stamp(tick).isoformat(),window_end=(stamp(tick)+SLOT).isoformat())
                        ms += 180*60000
                    item["event_id"] = digest(encode(item))
                    net.stage(item,str(sid).encode(),sid%3,ms)
                    frame[net.index[sid]] = item["traffic_intensity"],item["sensor_occupancy"]
            window.append(frame)
            info, = net.advance(STREAM,0)
            if i<11:
                require(info["state"]=="warming","Warmup")
                continue
            require(info["state"]=="queued" and not info["missing_slots"],"Missed forecast")
            fid = info["forecast_id"]
            parts = db.execute("SELECT payload FROM g05_out WHERE k=? ORDER BY id",(fid,)).fetchall()
            require(len(parts)==28,"Incomplete parts")
            with db:
                for payload, in parts:
                    forecast.stage(db,"G06",json.loads(payload))
            doc,table = forecast.assemble(db,"G06",fid,model)
            origin = stamp(tick).astimezone(MADRID).replace(tzinfo=None)
            legacy = batch.arrow_table(origin,model.sensor_ids,model.predict_at(np.stack(window),origin))
            require(table.equals(legacy) and table.num_rows==53268 and doc["identity"]["stream_id"]==STREAM,
                    "Independent W3 projection")
            if i==15:
                # Retain the producer payloads for a separate G07 assembler and its retry.
                p4.immutable(STATE/"g07-parts.jsonl",b"".join(payload.rstrip(b"\n")+b"\n" for payload, in parts))
            yield tick*15,doc,legacy,table


def run():
    aligned = previous("02-aligned")
    old = aligned["old"]
    book = gates.ledger()
    ids = [old]
    copies = {}
    with closing(store.connect(V1)) as a,closing(store.connect(V2)) as b,closing(serving.connect("write")) as sql, \
         Dashboard(book).opened() as api:
        for index,(t,doc,legacy,table) in enumerate(outputs()):
            fid = doc["forecast_id"]
            require(t==START+165+15*index,"Nonconsecutive forecast")
            if index==0:
                require(fid==old,"W3 baseline changed")
                copies[fid] = catalog.stage(doc,legacy)
                route = api.probe(old,True)[0]
                pair = gates.paired("G06",t+15,t,point_hash(a,old),point_hash(b,old),53268,ids,
                                    aligned["positions"],"P4 matched W3",window=doc["identity"]["window_version"])
                if route["forecast"]=="v1":
                    gen = gates.switch(book,"G06",t+15,pair)
                else:
                    head = book.export()["switches"][-1]
                    require(head["feature"]=="G06" and head["minute"]==t+15 and
                            json.loads(head["proof"])["digest"]==pair[0]["digest"],"Unsafe retry")
                    gen = head["gen"]
                start = time.time()
                continue
            require(fid not in ids and len(ids)<=4,"Duplicate forecast")
            gates.pace(start,len(ids)*900,api.checked)
            yield_to_measurements()
            copies[fid] = catalog.stage(doc,legacy)
            present = [db.execute("SELECT count(*) FROM forecast_release WHERE id=?",(fid,)).fetchone()[0]
                       for db in (a,b)]
            if present==[1,1]:
                require(point_hash(a,fid)==point_hash(b,fid) and api.probe(fid,True)[0]["generation"]==gen,
                        "Incomplete retry")
                api.probe(old,True)
                event("forecasts",t=t,fid=fid,rows=table.num_rows,sha=point_hash(a,fid),rechecked=True)
                ids.append(fid)
                continue
            require(present==[0,0],"Partial commit")
            ready = store.utc_now()
            for db,values in ((a,legacy),(b,table)):
                with db:
                    db.execute("INSERT INTO forecast_stream VALUES(?,?)",(fid,STREAM))
                require(store.apply_forecast(db,"kafka:"+fid,doc,values,ready),"Release failed")
            require(point_hash(a,fid)==point_hash(b,fid),"Standby mismatch")
            serving.publish_forecast(sql,b,fid)
            ids.append(fid)
            require(api.probe(fid,True)[0]["forecast"]=="v2" and api.probe(old,True)[0]["generation"]==gen,
                    "History lost")
            require(not api.errors,"Old release")
            api.probe(None,True,expected_latest=fid)
            event("forecasts",t=t,fid=fid,rows=table.num_rows,sha=point_hash(a,fid))
        require(len(ids)==5,"Four new IDs required")
        p4.immutable(STATE/"legacy.orc",catalog.paths(fid)[1].read_bytes())
        p4.immutable(STATE/"last.json",encoded(doc))
    evidence = {}
    if CLOCK=="wall":
        evidence = timing.forecasts(timing.records(OUT/"forecasts.jsonl"),start,START+180,ids)
    gates.approve(book,gen,"G06","03-forecast",consecutive=4,history=True,ids=ids,records=4*53268,timing=evidence,
                  positions=aligned["positions"],last=t,extended_minutes=60,observed_s=time.time()-start,
                  fallback_archives=copies)


if __name__=="__main__":
    with owner():
        run()
