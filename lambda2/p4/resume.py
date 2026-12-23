"""Continue from the last committed G05 frame. Bind the input and recheck V1 pointwise."""
from contextlib import closing
import json
import time
import numpy as np

from M09.common import MADRID,SLOT,digest,encoded
from M10 import batch
from M13.events import encode
from M11 import store
from M15.window import Network,stamp
from M16 import forecast
from .common import (G05,STREAM,STATE,owner,base,p3,frames,previous,passed,predictor,require,
                     original,immutable,PREPROCESS)
from .warm import stage


def fingerprint(values,ids,origin,version,metadata,preprocess=PREPROCESS):
    data = np.ascontiguousarray(values,dtype="<f4")
    valid = np.isfinite(data).all(axis=-1)
    return dict(tensor=digest(data.tobytes()),shape=list(data.shape),mask=digest(valid.tobytes()),
                ids=digest(encoded([int(s) for s in ids])),model=version,metadata=metadata,
                preprocess=preprocess,labels=[(origin+i*SLOT).isoformat() for i in range(-11,13)])


def run():
    proof = previous("01-warm")
    begin = time.monotonic()
    model = predictor()
    require(digest(encoded(model.sensor_ids.tolist()))==proof["axis"],"Axis mismatch")
    fid,identity = original()
    tick = proof["last"]+1
    origin = stamp(tick).astimezone(MADRID).replace(tzinfo=None)
    with closing(store.connect(G05)) as db:
        net = Network(db,model,.8)
        require(len(frames)==12 and frames[-1]["t"]==15*tick,"Invalid replay grid")
        inputs = np.full((12,len(net.index),2),np.nan,dtype=np.float32)
        versions = []
        for i,f in enumerate(frames):
            label = f["t"]//15
            rows = db.execute("SELECT sid,body FROM incoming WHERE tick=? ORDER BY sid",(label,)).fetchall()
            hashes = []
            for sid,body in rows:
                item = json.loads(body)
                require(item["sensor_id"]==sid and item["sensor_metadata_version"]==identity["sensor_metadata_version"],
                        "Metadata or ID changed")
                hashes.append(item.pop("event_id"))
                require(digest(encode(item))==hashes[-1],"Changed input digest")
                inputs[i,net.index[sid]] = item["traffic_intensity"],item["sensor_occupancy"]
            require(len(hashes)==4439 and digest(encode(hashes))==f["v1"],"Invalid input")
            version = digest(encoded([STREAM,identity["sensor_metadata_version"],label,hashes]))
            versions.append(version)
            if i<11:
                stored = db.execute("SELECT version,matrix FROM g05_frame WHERE stream=? AND tick=?",(STREAM,label)).fetchone()
                if stored is not None:
                    require(stored[0]==version and stored[1]==inputs[i].tobytes(),"Corrupt restored frame")
        require(digest(encoded(versions))==identity["window_version"],"Input version differs from V1")
        if not db.execute("SELECT 1 FROM g05_run WHERE tick=?",(tick,)).fetchone():
            require(db.execute("SELECT count(*) FROM g05_frame").fetchone()[0]==11 and
                    not list(net.advance(STREAM,0)) and not db.execute("SELECT 1 FROM g05_out").fetchone(),
                    "Premature output")
            stage(db,net,tick)
            info, = list(net.advance(STREAM,0))
            require(info["state"]=="queued" and info["forecast_id"]==fid,("Forecast differs",info))
        require(not list(net.advance(STREAM,0)),"Repeated prediction")
        rows = db.execute("SELECT k,payload FROM g05_out ORDER BY id").fetchall()
        require(len(rows)==28 and all(r[0]==fid for r in rows),"Incomplete or duplicate forecast")
        wire = [json.loads(row[1]) for row in rows]
        require(wire[0]["identity"]==identity,"V1 stream identity mismatch")
        with closing(store.connect(":memory:")) as verify:
            verify.executescript(store.SCHEMA+store.state.SCHEMA)
            forecast.initialize(verify)
            for item in wire:
                forecast.stage(verify,"G06",item)
            _,table = forecast.assemble(verify,"G06",fid,model)
        expected = batch.arrow_table(origin,model.sensor_ids,model.predict_at(inputs,origin))
        require(expected.equals(table),"Predictor mismatch")
        with closing(base.ro(p3.REF)) as ref:
            points = ref.execute("SELECT sid,horizon,target,flow,occupancy FROM forecast_point WHERE id=? ORDER BY horizon,sid",
                                 (fid,))
            actual = sorted(((s,h,t.isoformat(sep=" "),f,o) for s,h,t,f,o in zip(
                *(table[k].to_pylist() for k in ("sensor_id","horizon_min","target_time","pred_traffic_intensity","pred_sensor_occupancy")),strict=True)),key=lambda x:(x[1],x[0]))
            require(len(set(x[:2] for x in actual))==53268 and list(map(tuple,points))==actual,
                    "Historical V1 point mismatch")
        fp = fingerprint(inputs,model.sensor_ids,origin,model.version,identity["sensor_metadata_version"])
        immutable(STATE/"stream.f32",inputs.tobytes())
        immutable(STATE/"release.jsonl",b"".join(encoded(item) for item in wire))
        passed("01-resume",forecast_id=fid,legacy_id=fid,origin=identity["forecast_origin"],rows=table.num_rows,
               parts=27,queued=1,coverage=identity["coverage"],threshold=net.threshold,
               fingerprint=fp,different=0,seconds=time.monotonic()-begin)


if __name__=="__main__":
    with owner("G05"):
        run()
