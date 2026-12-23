"""Verify a bounded 180-minute M13 simulation against live GO-MO and HDFS."""
import argparse
from contextlib import closing
from datetime import timedelta
import json
from pathlib import Path
import sqlite3
from urllib.parse import urlencode

from M00.stack import DB, read as api
from M02.ingest_traffic import read, partition
from M07.control import ROOT, status
from M07.outcome import report
from M08.sources import resolve
from M09.common import digest, encoded, MADRID
from M10 import batch
from M13.events import instant, DEFAULT_MODEL


def save(path, value):
    path.write_text(json.dumps(value,indent=2,ensure_ascii=False)+"\n",encoding="utf8")


def database(branch):
    return closing(sqlite3.connect("file:"+DB[branch]+"?mode=ro",uri=True,timeout=20))


def forecast(fid, ids, serving=False):
    folder = "/gomo/forecast/forecast_id="+fid
    content = read(folder+"/manifest.json")
    meta = json.loads(content)
    key = meta["identity"]
    assert digest(encoded(key)) == meta["forecast_id"] == fid
    assert read(folder+"/_FORECAST_READY").strip().decode()==digest(content)
    assert key["checkpoint_sha256"]==digest(DEFAULT_MODEL.read_bytes())
    assert meta["status"]=="published" and meta["orc_location"]==folder+"/data"
    data = read(folder+"/data/"+batch.FILE)
    assert batch.checked_orc(data,key,ids)==meta["file"]
    assert meta["file"]["rows"]==53268
    if serving:
        table=batch.forecast_table(data,key,ids)
        columns=("sensor_id","horizon_min","pred_traffic_intensity","pred_sensor_occupancy")
        expected=sorted(zip(*(table[name].to_pylist() for name in columns)))
        with database("G06") as db:
            actual=db.execute("""SELECT sid,horizon,flow,occupancy FROM forecast_point
                                 WHERE id=? ORDER BY sid,horizon""",(fid,)).fetchall()
        assert actual==expected, "G06 points differ from G07 ORC"
    return meta


def checkpoints(out, sample, repeated):
    base = json.loads((out/"before.json").read_bytes())
    fields = lambda r:(r["branch"],r["partition"])
    previous = {fields(r):r for r in base["partitions"]}
    assert len(previous)==len(sample["partitions"])==21 and set(previous)==set(map(fields,sample["partitions"]))
    assert base["ready"] and all(not r["lag"] for r in previous.values())
    assert not any(sample.get(k) for k in ("faults","unavailable","alerts","stale"))
    totals = {}
    for row in sample["partitions"]:
        old = previous[fields(row)]
        start = old["committed"] or 0
        end = row["committed"] or 0
        assert not row["lag"] and row["begin"]<=start<=end==row["end"]
        assert (row.get("local_next") or 0)==end
        for k in ("errors","late"):
            assert (row.get(k) or 0)==(old.get(k) or 0)
        n = (row.get("records") or 0)-(old.get("records") or 0)
        assert n==end-start, row
        g = row["branch"]
        totals[g] = totals.get(g,0)+n
    assert totals["G01"]==totals["G02"]==799020+repeated
    assert totals["G03"]==totals["G04"]==799020
    assert totals["G05"]==53268 and totals["G06"]==totals["G07"]>0
    return totals


def audit_monitor(out, sample, stream, latency):
    def stats(values):
        values=sorted(values)
        assert values and values[0]>=0
        return dict(samples=len(values),min_ms=values[0],max_ms=values[-1],
                    mean_ms=round(sum(values)/len(values),2))
    # G02 exposes the last ingest time per partition. G05 uses G04's send time.
    rows=[r for r in sample["windows"] if r["stream"]==stream and r["branch"]=="G05"]
    assert len(rows)==12
    summary=dict(G01=stats(r[1] for r in latency["G01"]),
                 G02=stats(latency["G02"]),G03=stats(r[3] for r in latency["G03"]),
                 G04=stats(r[3] for r in latency["G04"]),G05=stats(r["latency_ms"] for r in rows))
    for sink in latency["sinks"]:
        summary[sink["branch"]]=stats([sink["latency_ms"]])
    observations=0
    warnings=set()
    high={}
    with (out/"monitor.jsonl").open() as f:
        for line in f:
            if not line.endswith("\n"):
                continue
            item=json.loads(line)
            if item["at"]>sample["at_ms"]:
                continue
            observations+=1
            warnings.update(item["alerts"])
            for row in item["partitions"]:
                assert not set(row["alerts"]) & {"retention_gap","offset_ahead","state_behind"}
                key=(row["branch"],row["partition"])
                pos=row["committed"] or 0
                assert row["begin"]<=pos<=row["end"] and pos>=high.get(key,0)
                high[key]=pos
    assert observations and len(high)==21
    save(out/"m17-summary.json",dict(latency=summary,samples=observations,
         transient_alerts=sorted(warnings),final_lag=sum(r["lag"] for r in sample["partitions"]),
         partitions=sample["partitions"]))


def direct(out, phase, stream, ids, start, data):
    repeated = 0 if phase=="live" else len(ids)
    if repeated:
        dup = json.loads((out/"replay.json").read_bytes())
        assert dup["stream_id"]==stream and dup["acknowledged"]==repeated
        assert instant(dup["first"])==instant(dup["last"])==start
    sample = data["monitor"]
    totals = checkpoints(out,sample,repeated)
    obs = data["observed"]
    assert obs["stream"]==stream and obs["day_metrics"]["samples"]==799020
    assert all(w["coverage"]==1 for w in obs["sensor"]["windows"].values())
    assert instant(obs["latest"]["event"])==start+timedelta(minutes=179)
    w, = data["w3"]
    assert w["state"]=="published" and w["slots"]==12 and w["coverage"]==1
    assert w["received"]==w["expected"]==4439 and not w["outside"]
    fid = w["forecast_id"]
    release = data["forecast"]["release"]
    assert release["stream_id"]==stream and release["source"]=="kafka"
    assert release["id"]==fid and release["rows"]==53268
    assert [r["id"] for r in data["forecast"]["releases"] if r["stream_id"]==stream]==[fid]
    meta = forecast(fid,ids,serving=True)
    assert meta["identity"]["stream_id"]==stream and meta["identity"]["window_version"]==w["window_version"]
    assert meta["identity"]["observed_sensor_slots"]==53268
    sinks = [r for r in sample["sinks"] if r["stream"]==stream]
    assert sorted(r["branch"] for r in sinks)==["G06","G07"]
    assert all(r["id"]==fid and r["finished"] for r in sinks)
    minutes = int(start.timestamp())//60
    coverage = {}
    latency = {}
    for branch, size, windows in (("G03",1,180),("G04",15,12),("G05",15,12)):
        with database(branch) as db:
            rows = db.execute("""SELECT stamp,coverage,finished-started,finished-sent FROM m17_span
                WHERE stream=? AND branch=? AND finished IS NOT NULL ORDER BY stamp""",(stream,branch)).fetchall()
            assert [r[0] for r in rows]==[(minutes+i*size)*60 for i in range(windows)]
            latency[branch]=rows
            if branch=="G05":
                runs=[json.loads(r[0]) for r in db.execute("SELECT summary FROM g05_run WHERE stream=? ORDER BY tick",(stream,))]
                assert [r["slots"] for r in runs]==list(range(1,13))
                assert all(r["received"]==len(ids) and not r["outside"] for r in runs)
                assert [r["forecast_id"] for r in runs if r.get("forecast_id")]==[fid]
                save(out/"w3.json",runs)
                continue
            assert all(r[1]==1 for r in rows)
            per_id=db.execute("""SELECT sid,count(*),min(minute),max(minute) FROM m14_sample
                WHERE branch=? AND stream=? AND step=1 GROUP BY sid ORDER BY sid""",(branch,stream)).fetchall()
            assert per_id==[(sid,180,minutes,minutes+179) for sid in sorted(ids)]
            coverage[branch]=sum(r[1] for r in per_id)
    with database("G03") as db:
        assert db.execute("SELECT count(*) FROM observation WHERE stream=?",(stream,)).fetchone()[0]==799020
        checks=db.execute("SELECT event,checksum FROM minute_batch WHERE stream=? ORDER BY event",(stream,)).fetchall()
        assert len(checks)==180
    with database("G01") as db:
        hours=db.execute("SELECT hour,checksum FROM handed WHERE stream=? ORDER BY hour",(stream,)).fetchall()
        assert len(hours)==3
        count, archived = db.execute("SELECT count(*),sum(archived) FROM journal WHERE stream=?",(stream,)).fetchone()
        assert count==archived==799020+repeated
        for hour,_ in hours:
            keys=db.execute("""SELECT sid,count(*),min(minute),max(minute) FROM
                (SELECT sid,minute FROM journal WHERE stream=? AND hour=? GROUP BY sid,minute
                 HAVING min(eid)=max(eid))
                GROUP BY sid ORDER BY sid""",(stream,hour)).fetchall()
            assert keys==[(sid,60,0,59) for sid in sorted(ids)]
        latency["G01"]=db.execute("SELECT records,finished-sent FROM m17_archive WHERE stream=?",(stream,)).fetchall()
        assert sum(r[0] for r in latency["G01"])==count
    latency["G02"]=[r["ingest_latency_ms"] for r in sample["partitions"] if r["branch"]=="G02"]
    latency["sinks"]=sinks
    if phase=="final":
        audit_monitor(out,sample,stream,latency)
    result=dict(stream=stream,minute_keys=coverage,day=obs["day_metrics"],w1=digest(encoded(checks)),
                forecast_id=fid,window=w["window_version"],hours=dict(hours))
    if repeated:
        assert result==json.loads((out/"live.json").read_bytes()),"Replay changed committed outputs"
    save(out/(phase+"-api.json"),data)
    save(out/(phase+"-latency.json"),latency)
    save(out/"m15.json",meta)
    save(out/(phase+".json"),result)
    print("PASS",phase,totals,fid,flush=True)
    return result


def archive(out, live, ids, data):
    coordinator=(out/"coord.log").read_text().split()[-1]
    parent=status(coordinator)
    assert parent["status"]=="SUCCEEDED" and parent["total"]==3
    comparisons={r["hour_madrid"][:13]:r for r in data["comparisons"]}
    chain=[]
    for i,(hour,sha) in enumerate(live["hours"].items(),1):
        tick=status(f"{coordinator}@{i}")
        job=tick["externalId"]
        action=status(job)
        assert tick["status"]==action["status"]=="SUCCEEDED" and action["parentId"]==tick["id"]
        steps={a["name"]:a["status"] for a in action["actions"]}
        assert all(steps[k]=="OK" for k in ("verify-clean","forecast-m10","hive-analytics","pig-analytics","verify-and-archive"))
        work=f"{ROOT}/runs/{job}"
        checked=report(job)
        folder=checked["archive"]
        manifest=json.loads(read(folder+"/manifest.json"))
        links=resolve(folder,manifest)
        link=links[hour[-2:]]
        assert link["stream_id"]==live["stream"] and link["hour"]==hour and link["source_version"]==sha
        assert link["sensor_count"]==len(ids) and link["interval_min"]==1
        raw="/gomo/raw/traffic/"+partition(hour)
        receipt=read(link["receipt"])
        assert receipt==read(link["receipt"].replace("_M02_READY","_W2.json"))
        assert all(n==15 for slots in json.loads(receipt)["valid_per_sensor"].values() for slot in slots for n in slot)
        utc=instant(hour+":00").strftime("%Y-%m-%dT%H")
        ready=ROOT+"/ready/"+partition(utc)+"/_READY"
        assert read(ready).decode().strip()==raw
        record=json.loads(read(work+"/forecast.json"))
        assert record["clean_version"]==link["clean_version"] and record["clean_ready"]==work+"/_CLEAN_READY"
        pred=forecast(record["forecast_id"],ids)
        source=pred["identity"]["sources"][-1]
        assert source["marker"]==record["clean_ready"] and source["clean_version"]==record["clean_version"]
        row=comparisons[hour]
        assert row["source"]==link and row["state"]=="match" and row["delta"]==0 and row["direct"]["minutes"]==60
        chain.append(dict(stream=live["stream"],hour=hour,ready=ready,raw=raw,source=link,tick=tick["id"],
                          workflow=job,steps=steps,m08=checked,m10=record,m15=live["forecast_id"],
                          m11_run=row["run"],direct=row["direct"]["passages"],
                          verified=row["verified"]["traffic_intensity"]["passages"],delta=row["delta"]))
        save(out/f"m10-{i}.json",pred)
    assert len(set(row["workflow"] for row in chain))==3
    assert [r["clean_version"] for r in pred["identity"]["sources"]]==[r["m10"]["clean_version"] for r in chain]
    online=json.loads((out/"m15.json").read_bytes())
    assert pred["identity"]["forecast_origin"]==online["identity"]["forecast_origin"]
    save(out/"same-origin.json",dict(origin=record["origin"],m10=record["forecast_id"],
        m15=live["forecast_id"],batch=pred["file"],streaming=online["file"],
        same_orc=pred["file"]==online["file"]))
    save(out/"lineage.json",chain)
    print("PASS",coordinator,[r["workflow"] for r in chain])


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("folder",type=Path)
    p.add_argument("phase",choices=["live","repeat","final"])
    args=p.parse_args()
    out=args.folder
    ids=json.loads((out/"ids.json").read_bytes())
    sent=json.loads((out/"publish.json").read_bytes())
    stream=sent["stream_id"]
    start=instant(sent["first"])
    if not __debug__:
        p.error("Checks require Python assertions")
    assert len(set(ids))==len(ids)==4439 and sent["acknowledged"]==799020
    assert start.astimezone(MADRID).minute==0 and instant(sent["last"])==start+timedelta(minutes=179)
    data=api("8767/api/status?"+urlencode(dict(stream=stream,forecast_stream=stream)))
    result=direct(out,args.phase,stream,ids,start,data)
    if args.phase=="final":
        archive(out,result,ids,data)

