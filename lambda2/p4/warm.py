"""Rebuild the verified P3 quarters and persist the first eleven without publishing."""
from collections import defaultdict
from contextlib import closing
import json
import os
import subprocess
import sys

from M09.common import digest,encoded
from M11 import store
from M13.events import encode
from M15.window import Network
from M17 import state
from lambda2.p3 import contract as w
from .common import G05,STREAM,owner,base,p3,frames,passed,predictor,require,original


def restore():
    with owner("G05"):
        model = predictor()
        fid,identity = original()
        require(len(frames)==12 and all(f["t"]==frames[0]["t"]+15*i for i,f in enumerate(frames))
                and identity["sensor_metadata_version"]==w.VERSION,"P3 clock or metadata mismatch")
        store.initialize(G05)
        with closing(store.connect(G05)) as db,closing(base.ro(p3.STATE/"archive.sqlite")) as source:
            net = Network(db,model,threshold=.8)
            db.executescript("""
              CREATE TABLE IF NOT EXISTS incoming(tick,sid,body,ms,PRIMARY KEY(tick,sid)) WITHOUT ROWID;
              CREATE TABLE IF NOT EXISTS verified(tick PRIMARY KEY,w2,legacy,axis);
            """)
            axis = digest(encoded(model.sensor_ids.tolist()))
            for i,f in enumerate(frames):
                t = f["t"]
                tick = t//15
                prior = db.execute("SELECT w2,legacy,axis FROM verified WHERE tick=?",(tick,)).fetchone()
                if prior:
                    require(tuple(prior)==(f["v2"],f["v1"],axis),"Changed W2")
                else:
                    by_id = defaultdict(list)
                    for sid,body in source.execute("SELECT sid,body FROM clean WHERE t>=? AND t<? ORDER BY t,sid",
                                                   (t,t+15)):
                        by_id[sid].append(json.loads(body))
                    require(set(by_id)==set(net.index),"W3 sensor set differs")
                    ids,legacy = [],[]
                    # Preserve availability at the original release cut, separate from replay publication time.
                    ms = state.millis(identity["clean_as_of"])
                    with db:
                        for sid,items in sorted(by_id.items()):
                            doc = w.build(STREAM,sid,t,1,items)
                            projected = w.g05(encode(doc),str(sid).encode())
                            ids.append(doc["event_id"])
                            legacy.append(projected["event_id"])
                            db.execute("INSERT INTO incoming VALUES(?,?,?,?)",(tick,sid,encode(projected),ms))
                        require(w.digest(ids)==f["v2"] and w.digest(legacy)==f["v1"],"P3 content mismatch")
                        db.execute("INSERT INTO verified VALUES(?,?,?,?)",(tick,f["v2"],f["v1"],axis))
                if i==11:
                    break
                if db.execute("SELECT 1 FROM g05_frame WHERE stream=? AND tick=?",(STREAM,tick)).fetchone():
                    continue
                stage(db,net,tick)
                info, = list(net.advance(STREAM,0))
                require(info["state"]=="warming" and info["slots"]==i+1,"Premature forecast")
                print("Verified W3",i+1,flush=True)
            require(db.execute("SELECT count(*) FROM g05_frame").fetchone()[0]==11 and
                    not db.execute("SELECT 1 FROM g05_out").fetchone(),"Outbox must be empty")
            os._exit(91)


def stage(db,net,tick):
    with db:
        rows = db.execute("SELECT sid,body,ms FROM incoming WHERE tick=? ORDER BY sid",(tick,)).fetchall()
        require(len(rows)==4439,"Incomplete quarter")
        for sid,body,ms in rows:
            net.stage(json.loads(body),str(sid).encode(),0,ms)


def run():
    result = subprocess.run([sys.executable,"-B","-m","lambda2.p4.warm","stop11"],timeout=520)
    require(result.returncode==91,"G05 did not reach controlled stop")
    with closing(base.ro(G05)) as db:
        require(db.execute("PRAGMA quick_check").fetchone()[0]=="ok","SQLite recovery")
        tick,count = db.execute("SELECT max(tick),count(*) FROM g05_frame").fetchone()
        require(count==11 and not db.execute("SELECT 1 FROM g05_out").fetchone(),"Recovery mismatch")
        passed("01-warm",slots=count,last=tick,parts=0,verified=db.execute("SELECT count(*) FROM verified").fetchone()[0],
               axis=db.execute("SELECT axis FROM verified LIMIT 1").fetchone()[0],exit=result.returncode)


if __name__=="__main__":
    if sys.argv[1:]==["stop11"]:
        restore()
    else:
        with owner("warm"):
            run()
