"""Build an immutable SQLite reference cut. All HDFS calls run in the importer only."""
from contextlib import closing
from datetime import datetime, timezone
import json
import re
import sqlite3
from urllib.error import HTTPError

from M08 import sources
from M09.common import digest, encoded
from M11 import store, inputs, comparison
from .common import get, files, require, ro, sha


def inventory():
    manifest = {}
    for top,leaf in (("/gomo/simulation","minute-ready"),("/gomo/forecast","")):
        for folder in files(top):
            if folder["type"]!="DIRECTORY" or folder["pathSuffix"].startswith((".","_")):
                continue
            path = top+"/"+folder["pathSuffix"]+("/"+leaf if leaf else "")
            try:
                items = files(path)
            except HTTPError as exc:
                if leaf and exc.code==404:
                    continue
                raise
            for f in items:
                name = path+"/"+f["pathSuffix"]
                if (leaf and inputs.MINUTE_MARKER.search(name)) or (not leaf and inputs.FORECAST_MARKER.search(name)):
                    manifest[name] = f["modificationTime"]
    return manifest


def forecast(marker):
    from M10 import batch
    from M16.protocol import validate
    parent = marker.rsplit("/",1)[0]
    data = get(parent+"/manifest.json")
    meta = json.loads(data)
    identity = meta["identity"]
    fid = digest(encoded(identity))
    path = parent+"/data"
    require(meta["status"]=="published" and meta["schema_version"] in (1,2)
            and meta["forecast_id"]==fid==inputs.FORECAST_MARKER.search(marker)["ident"]
            and meta["orc_location"]==path and re.fullmatch("[0-9a-f]{64}",identity["checkpoint_sha256"])
            and get(marker).strip()==sha(data).encode(),"Forecast manifest "+marker)
    if meta["schema_version"]==2:
        validate(identity)
        require(meta["clean_as_of"]==identity["clean_as_of"] and
                meta["sensors_with_history"]==identity["sensors_with_history"],"Stream metadata")
    content = get(path+"/"+batch.FILE)
    require(meta["file"]==dict(sha256=sha(content),bytes=len(content),rows=identity["sensors"]*identity["horizon"]),
            "Forecast file "+marker)
    return meta,batch.forecast_table(content,identity)


def claim(db,stream,kind,owner):
    db.execute("INSERT OR IGNORE INTO stream_owner VALUES(?,?,?)",(stream,kind,owner))
    row = db.execute("SELECT source FROM stream_owner WHERE stream=? AND kind=?",(stream,kind)).fetchone()
    require(row[0]==owner,("Conflicting stream ownership",stream,kind))


def aliases(db):
    with db:
        db.executescript("""
        CREATE TABLE IF NOT EXISTS forecast_alias(legacy_id PRIMARY KEY,id UNIQUE,stream,source);
        CREATE TABLE IF NOT EXISTS stream_owner(stream,kind,source,PRIMARY KEY(stream,kind));
        """)
        for stream,owner in db.execute("SELECT DISTINCT stream,coalesce(json_extract(summary,'$.source'),'hdfs') FROM minute_batch"):
            claim(db,stream,"minute",owner)
        for fid,summary in db.execute("SELECT id,summary FROM forecast_release"):
            doc = json.loads(summary)
            stream,owner = doc.get("stream_id","M10"),doc.get("source","hdfs")
            claim(db,stream,"forecast",owner)
            db.execute("INSERT OR IGNORE INTO forecast_alias VALUES(?,?,?,?)",(fid,fid,stream,owner))


def load_hdfs(db,known):
    events = []
    duplicate = []
    owners = {r[0]:r[1] for r in db.execute("SELECT stream,source FROM stream_owner WHERE kind='minute'")}
    for marker,mtime in sorted(known.items(),key=lambda x:(x[1],x[0])):
        if inputs.MINUTE_MARKER.search(marker):
            path = marker.replace("/minute-ready/","/minute/").removesuffix(".json")+".csv"
            meta,rows = inputs.decode_minute(marker,get(marker),get(path))
            if owners.get(meta["stream"])=="kafka":
                saved = db.execute("SELECT sid,flow,occupancy,speed FROM observation WHERE stream=? AND event=? ORDER BY sid",
                                   (meta["stream"],meta["event"])).fetchall()
                require(list(map(tuple,saved))==sorted(rows),"Cross-source minute mismatch")
                duplicate.append(marker)
                continue
            require(store.accepts(db,meta["stream"],"hdfs"),"Routing conflict")
            store.apply_minute(db,meta,rows)
        else:
            meta,table = forecast(marker)
            fid = meta["forecast_id"]
            if db.execute("SELECT 1 FROM forecast_release WHERE id=?",(fid,)).fetchone():
                cols = [table[k].to_pylist() for k in ("sensor_id","horizon_min","target_time",
                                                       "pred_traffic_intensity","pred_sensor_occupancy")]
                expected = sorted((sid,h,t.isoformat(sep=" "),a,b) for sid,h,t,a,b in zip(*cols,strict=True))
                points = db.execute("SELECT sid,horizon,target,flow,occupancy FROM forecast_point WHERE id=? ORDER BY sid,horizon",(fid,))
                require(list(map(tuple,points))==expected,"Cross-source forecast mismatch "+fid)
                duplicate.append(fid)
                continue
            ready = datetime.fromtimestamp(mtime/1000,timezone.utc).isoformat()
            require(store.apply_forecast(db,marker,meta,table,ready),"Rejected HDFS forecast")
        events.append(marker)
    aliases(db)
    return dict(loaded=events,matched=duplicate)


def enrich(db):
    # Only the verified M08 hours linked to a G01 receipt can enter this serving dataset.
    reports = {}
    for day, in db.execute("SELECT DISTINCT day FROM minute_batch").fetchall():
        for modified,folder in sources.directories(day):
            meta = json.loads(get(folder+"/manifest.json"))
            if meta.get("schema_version")!=3 or meta["date_madrid"]!=day:
                continue
            links = sources.resolve(folder,meta)
            if links:
                data = get(folder+"/report/"+comparison.REPORT)
                comparison.save(db,comparison.parse(meta,data,links=links,published=modified))
                reports[folder] = dict(modified=modified,version=meta["analytics_input_version"],sha256=sha(data))
    comparison.refresh(db)
    return reports


def copy_db(source,path):
    require(not path.exists(),"Never overwrite a serving cut")
    with closing(ro(source)) as src, closing(sqlite3.connect(path)) as dest:
        src.backup(dest,pages=2048)
        require(dest.execute("PRAGMA quick_check").fetchall()==[("ok",)],"SQLite backup check")


def append_minutes(db,src,stream):
    # Same-stream retries compare the previous minute checksum before adding any rows.
    original = db.execute("SELECT count(*) FROM minute_batch WHERE stream=?",(stream,)).fetchone()[0]
    rows = src.execute("SELECT stream,event,day,checksum,marker,summary FROM minute_batch WHERE stream=? ORDER BY revision",
                       (stream,)).fetchall()
    with db:
        for row in rows:
            prior = db.execute("SELECT checksum,summary FROM minute_batch WHERE stream=? AND event=?",row[:2]).fetchone()
            if prior:
                require(tuple(prior)==tuple(row[3:4])+tuple(row[5:]),"Diverged immutable batch")
                continue
            claim(db,stream,"minute",json.loads(row[5])["source"])
            db.execute("INSERT INTO minute_batch(stream,event,day,checksum,marker,summary) VALUES(?,?,?,?,?,?)",tuple(row))
            db.executemany("INSERT INTO observation VALUES(?,?,?,?,?,?)",src.execute(
                "SELECT * FROM observation WHERE stream=? AND event=?",row[:2]))
            db.execute("UPDATE verified_hour SET direct=NULL WHERE stream=? AND start=?",
                       (stream,datetime.fromisoformat(row[1]).replace(minute=0).isoformat()))
        require(len(rows)==db.execute("SELECT count(*) FROM minute_batch WHERE stream=?",(stream,)).fetchone()[0],
                "Source moved behind the reference")
        if len(rows)>original:
            db.execute("DELETE FROM observed_total WHERE stream=?",(stream,))
            db.executemany("INSERT INTO observed_total VALUES(?,?,?,?,?,?,?,?,?,?)",
                           src.execute("SELECT * FROM observed_total WHERE stream=?",(stream,)))
    return len(rows)-original
