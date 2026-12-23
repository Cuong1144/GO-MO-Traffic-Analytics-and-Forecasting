"""M10 shadow replay. Preserve batch identities, including incomplete historical windows."""
from contextlib import closing
import json

import numpy as np
from M09.common import digest,encoded,slot
from M10 import inputs,batch
from .common import (base,owner,predictor,require,previous,passed,STATE,OUT,
                     CHECKPOINT,PREPROCESS,p3)
from .resume import fingerprint
from . import model,wire,archive


def eligible(left,right,missing):
    return not missing and left==right


def select(window,pred,stream_fp,stream_table,preprocess=PREPROCESS):
    """Return a view of the predictions. Never copy the stream ID over a Batch ID."""
    fp = fingerprint(window.values,pred.sensor_ids,window.origin,pred.version,
                     window.metadata_version,preprocess)
    diff = sorted(k for k in set(fp)|set(stream_fp) if fp.get(k)!=stream_fp.get(k))
    if eligible(fp,stream_fp,window.missing_hours):
        return "reuse",stream_table,diff
    result = pred.predict_at(window.values,window.origin)
    return ("legacy_partial" if window.missing_hours else "batch"),batch.arrow_table(
        window.origin,pred.sensor_ids,result),diff


def run():
    proof = previous("04-sinks")
    stream = previous("01-resume")
    pred = predictor()
    fid = proof["forecast_id"]
    with closing(wire.connect("G07")) as db:
        doc,table = model.assemble(db,"G07",fid,model.load())
    fp = stream["fingerprint"]
    tensor = np.frombuffer((STATE/"stream.f32").read_bytes(),dtype="<f4").reshape(fp["shape"])
    origin = slot(doc["identity"]["forecast_origin"])
    require(fingerprint(tensor,pred.sensor_ids,origin,pred.version,doc["identity"]["sensor_metadata_version"])==fp,
            "Replayed input changed")
    reader = archive.reader
    cut = json.loads((OUT.parent/"p2"/(p3.reference["cut"]+".json")).read_bytes())
    results = []
    for marker in sorted(cut["markers"]):
        if not marker.startswith("/gomo/forecast/"):
            continue
        parent = marker.rsplit("/",1)[0]
        data = reader.read(parent+"/manifest.json")
        record = json.loads(data)
        if record["schema_version"]!=1:
            continue
        ident = record["identity"]
        old = digest(encoded(ident))
        require(reader.read(marker).strip()==digest(data).encode() and old==record["forecast_id"]
                and parent=="/gomo/forecast/forecast_id="+old and record["orc_location"]==parent+"/data"
                and ident["checkpoint_sha256"]==CHECKPOINT,"M10 reference")
        source = ident["sources"][-1]["marker"]
        window = inputs.prepare(source,inputs.CATALOG,pred.sensor_ids,pred.history,pred.horizon,reader)
        require(window.sources==ident["sources"] and window.snapshot==ident["sensor_snapshot_id"]
                and window.metadata_version==ident["sensor_metadata_version"] and
                window.origin==slot(ident["forecast_origin"]) and window.missing_hours==record["missing_hours"]
                and record["clean_as_of"]==window.availability.isoformat(),"Unpinned Clean inputs")
        content = reader.read(parent+"/data/"+batch.FILE)
        require(batch.checked_orc(content,ident,pred.sensor_ids)==record["file"],"Historical ORC drift")
        reference = batch.forecast_table(content,ident,pred.sensor_ids)
        route,actual,diff = select(window,pred,fp,table)
        require(actual.equals(reference),"Different predicted values for "+old)
        if route=="reuse":
            require(table.equals(batch.arrow_table(window.origin,pred.sensor_ids,
                          pred.predict_at(window.values,window.origin))),"Reused result mismatch")
        with closing(base.ro(p3.REF)) as db:
            require(db.execute("SELECT id FROM forecast_alias WHERE legacy_id=?",(old,)).fetchone()[0]==old,
                    "Legacy M10 alias changed")
        valid = np.isfinite(window.values).all(axis=-1)
        results.append(dict(id=old,origin=ident["forecast_origin"],route=route,differences=diff,
                            slots=int(valid.any(axis=1).sum()),rows=actual.num_rows,changed=0,
                            identity_source="M10 Clean markers and snapshot",stream_id=fid if route=="reuse" else None))
        print(old[:10],route,results[-1]["slots"],diff)
    require(len(results)==6 and any(r["slots"]<12 and r["route"]=="legacy_partial" for r in results),
            "Missing historical partial path")
    # One key changed at a time. Check the fallback decision, even for the same hour.
    same = inputs.Window(origin,tensor,[],"probe",fp["metadata"],[],window.availability)
    require(select(same,pred,fp,table)[0]=="reuse","Identical input was rejected")
    guards = []
    for k in ("tensor","mask","ids","labels","model","preprocess","metadata"):
        altered = dict(fp)
        altered[k]="modified"
        require(not eligible(fp,altered,[]),"Unsafe reuse "+k)
        guards.append(k)
    passed("05-batch",sessions=results,total=sum(r["rows"] for r in results),changed=0,
           rejected=guards,stream_id=fid,identity_source="G05 W2 version, stream, coverage, as-of and part checksums",
           reused=sum(r["route"]=="reuse" for r in results))


if __name__=="__main__":
    with owner("batch"):
        run()
