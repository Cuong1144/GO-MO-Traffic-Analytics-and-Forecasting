"""Independent readback of the Hive partition, M17 and serving release after retries."""
from contextlib import closing
from M10 import batch
from M09.common import digest
from M15.window import Network
from . import serving,archive,status,wire,model
from .common import STATE,owner,previous,require,passed,save,DATABASE,STREAM,predictor
import numpy as np
from types import SimpleNamespace


def thresholds():
    # Test both sides of the original 80% threshold. A missing sensor pair masks both inputs.
    source = np.frombuffer((STATE/"stream.f32").read_bytes(),"<f4").reshape(12,4439,2)
    pred = predictor()
    net = SimpleNamespace(index=pred.sensor_ids,threshold=.8,model=pred)
    tick = previous("01-warm")["last"]+1
    cases = []
    for observed in (0,42614,42615):
        values = source.copy()
        values.reshape(-1,2)[observed:,1]=np.nan
        frames = [(tick-11+i,digest(x.tobytes()),x.tobytes(),1797343474230) for i,x in enumerate(values)]
        info = dict(stream=STREAM,metadata=previous("01-resume")["fingerprint"]["metadata"])
        parts = Network.infer(net,info,frames,tick)
        require(info["coverage"]==observed/53268 and len(parts)==(28 if observed==42615 else 0),"Threshold")
        if parts:
            require(parts[0]["identity"]["observed_sensor_slots"]==observed,"Pair mask")
        cases.append(dict(valid=observed,state=info["state"],coverage=info["coverage"]))
    return cases


def run():
    proof = previous("04-sinks")
    fid = proof["forecast_id"]
    report = status.snapshot()
    require(not report["faults"] and not report["unavailable"] and
            all(x["status"]=="done" for x in report["phases"].values()),"M17 status")
    save("m17",report)
    with closing(wire.connect("G06")) as db:
        doc,table = model.assemble(db,"G06",fid,model.load())
    identity = doc["identity"]
    require(serving.visible(fid,identity,serving.rows(table,serving.grid(identity)))==proof["published"],
            "SQL release changed")
    location,manifest,marker = archive.paths(fid)
    data = archive.reader.read(location+"/"+batch.FILE)
    require(archive.reader.read(marker).strip()==digest(archive.reader.read(manifest)).encode() and
            batch.forecast_table(data,identity,model.load().sensor_ids).equals(table),"HDFS readback")
    result = batch.hive(f"""SELECT COUNT(*),MIN(horizon_min),MAX(horizon_min),COUNT(DISTINCT sensor_id)
        FROM {batch.table_name(DATABASE)} WHERE forecast_id='{fid}';""")
    require(result.strip().split()==["53268","15","180","4439"],"Hive grid "+result[:200])
    passed("04-readback",rows=53268,ids=4439,first=15,last=180,sql_equal=True,hive_equal=True,
           thresholds=thresholds())


if __name__=="__main__":
    with owner("verify"):
        run()
