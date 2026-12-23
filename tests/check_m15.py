"""Exercise G05 -> G06/G07 on disposable Kafka topics with verified Clean history."""
from contextlib import closing
from datetime import datetime, timezone
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import numpy as np
import torch

from M00.webhdfs import LOCAL_ENDPOINT
from M09.common import MADRID, SLOT, digest, encoded, slot
from M10.batch import read_forecast
from M10.check_cluster import check_hive
from M10.inference import DEFAULT_CHECKPOINT, Predictor
from M10.inputs import WebReads, read_hour, read_ready, observed
from M11.realtime import status
from M11.store import connect
from M12.admin import connect as kafka, create_topics, check_topics, end_offsets
from M12.clients import FORECAST, QUARTER, DLQ, TOPICS, producer, GROUPS
from M14.windows import quarter
from M15 import worker
from M16 import worker as sinks

STREAM = "history_m15test"
START = datetime(2022,1,1,1)


def history(model):
    reader = WebReads(LOCAL_ENDPOINT)
    indices = {int(s):i for i,s in enumerate(model.sensor_ids)}
    values = np.full((13,len(indices),2),np.nan,dtype=np.float32)
    versions = set()
    markers = []
    for i, job in enumerate(("0000008-261208140524107","0000001-261208202357307","0000012-261208210307021")):
        marker = "/gomo/oozie/m07/runs/"+job+"-oozie-gomo-W/_CLEAN_READY"
        ready = read_ready(marker,reader)
        versions.add(ready["sensor_metadata"]["version"])
        markers.append(marker)
        rows = read_hour(ready,marker,START+4*i*SLOT,indices,reader)
        for (at,col), pair in rows.items():
            if observed(pair):
                values[(at-START)//SLOT,col] = pair
    assert len(versions)==1 and np.isfinite(values[:12]).mean()>0.8
    values[12] = values[11]  # synthetic extension, never represented as an actual Clean publication
    return values, versions.pop(), markers


def check(prefix,admin,folder,state):
    torch.set_num_threads(1)
    model = Predictor.load(DEFAULT_CHECKPOINT,"cpu")
    values, metadata, markers = history(model)
    assert values.shape == (13,4439,2)
    db = state/"m11.sqlite"
    args = worker.options(["--db",str(db),"--once"])
    writer = producer()
    errors = []
    def send(start,end):
        for i in range(start,end):
            minute = int((START+i*SLOT).replace(tzinfo=MADRID).timestamp())//60
            for col,sid in enumerate(model.sensor_ids.tolist()):
                rate,occ = (int(x) if np.isfinite(x) else None for x in values[i,col])
                sample = dict(sid=sid,step=15,flow=rate,occ=occ,speed=None,
                              eid=digest(encoded([minute,sid,rate,occ])))
                item = quarter(STREAM,minute,[sample],0,metadata)
                writer.produce(prefix+QUARTER,key=str(sid),value=encoded(item),
                               on_delivery=lambda err,msg: errors.append(str(err)) if err else None)
                writer.poll(0)
        assert not writer.flush(35) and not errors

    def count(topic):
        return sum(end_offsets(admin,[prefix+topic]).values())

    send(0,11)
    worker.run(args,prefix)
    warm = status(db)["w3"][0]
    assert warm["slots"]==11 and count(FORECAST)==0
    print("PASS restart after 11 labels",flush=True)
    send(11,13)
    worker.run(args,prefix)
    assert count(FORECAST)==56 and count(DLQ)==0
    worker.run(args,prefix)
    assert count(FORECAST)==56
    name = prefix[:-1]
    root = "/gomo/m15_checks/"+name
    results = []
    def sink(group,path):
        sinks.run(sinks.options([group,"--once","--db",str(path),"--database",name,
                                 "--forecast-root",root]),prefix)
    sink("G06",db)
    with closing(connect(db)) as con:
        runs = list(con.execute("SELECT summary FROM g05_run ORDER BY tick"))
        assert len(runs)==13
        for i,run in enumerate(runs[-2:]):
            info = json.loads(run[0])
            fid = info["forecast_id"]
            origin = START+(i+11)*SLOT
            window = values[i:i+12]
            expected = model.predict_at(window,origin)
            release = status(db,forecast_id=fid)["forecast"]["release"]
            assert slot(release["origin_madrid"])==origin and release["rows"]==53268
            assert info["coverage"]==np.isfinite(window).all(axis=2).mean()
            index = {int(s):j for j,s in enumerate(model.sensor_ids)}
            actual = np.full_like(expected,np.nan)
            for sid,h,flow,occ in con.execute("SELECT sid,horizon,flow,occupancy FROM forecast_point WHERE id=?",(fid,)):
                actual[h//15-1,index[sid]] = flow,occ
            np.testing.assert_array_equal(actual,expected)
            results.append(dict(info,max_error=float(np.abs(actual-expected).max()),rows=release["rows"]))
    print("PASS both G06 forecasts equal direct M10",flush=True)
    report = dict(status="G06",markers=markers,synthetic_last_label="2022-01-01 04:00:00",warm=warm,
                  checkpoint=model.version,quarter_rows=count(QUARTER),messages=count(FORECAST),results=results)
    evidence = folder/"acceptance.json"
    evidence.write_text(json.dumps(report,indent=2))
    sink("G07",state/"archive.sqlite")
    for item in results:
        fid = item["forecast_id"]
        marker = root+"/forecast_id="+fid+"/_FORECAST_READY"
        meta,table = read_forecast(marker)
        assert meta["identity"]["window_version"]==item["window_version"] and table.num_rows==53268
        item["marker"] = marker
    check_hive(meta["hive_table"],fid,slot(meta["identity"]["forecast_origin"]),folder)
    report["status"]="PASS"
    evidence.write_text(json.dumps(report,indent=2))
    print("PASS G07",evidence,flush=True)


def main():
    tag = "m15_"+uuid4().hex[:12]
    folder = Path("tests/runtime/m15")/tag
    folder.mkdir(parents=True)
    print(folder,flush=True)
    prefix = tag+"-"
    admin = kafka()
    topics = {prefix+t:TOPICS[t] for t in (QUARTER,FORECAST,DLQ)}
    create_topics(admin,topics)
    try:
        check_topics(admin,topics)
        with TemporaryDirectory() as tmp:
            check(prefix,admin,folder,Path(tmp))
    finally:
        ids = {prefix+GROUPS[g].group_id for g in ("G05","G06","G07")}
        existing = {x.group_id for x in admin.list_consumer_groups().result().valid}
        if ids & existing:
            for f in admin.delete_consumer_groups(list(ids & existing)).values():
                f.result()
        for f in admin.delete_topics(list(topics)).values():
            f.result()


if __name__ == "__main__":
    main()
