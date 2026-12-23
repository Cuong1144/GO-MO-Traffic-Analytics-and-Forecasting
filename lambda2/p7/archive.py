"""Private G07 registry. A partition is selectable only after Hive and marker readback."""
from contextlib import closing
import json
import sqlite3
import pyarrow as pa
from pyarrow import orc
from M10 import batch
from M11 import store as m11
from M16 import forecast
from M17 import state
from M16.raw import store
from lambda2.p4.model import load
from . import gates,catalog
from .common import (ROOT,NAME,STATE,STREAM,base,read,require,owner,previous,digest,encoded,safety)
from .dashboard import Dashboard
from .budget import yield_to_measurements


def independent_archive(doc,parts,reader):
    fid = doc["forecast_id"]
    require(len(parts)==28,"G07 piece count")
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript(m11.SCHEMA+state.SCHEMA)
        forecast.initialize(db)
        # Simulate reordered delivery and a duplicate part, independent of G06.
        with db:
            for raw in [*reversed(parts),parts[1]]:
                item = json.loads(raw)
                require(item["forecast_id"]==fid,"Foreign release")
                forecast.stage(db,"G07",item)
        row = db.execute("SELECT manifest,total,received FROM m16_release WHERE branch='G07' AND id=?",
                         (fid,)).fetchone()
        require(row==(1,27,27),"G07 incomplete or duplicate")
        manifest,table = forecast.assemble(db,"G07",fid,reader)
        require(manifest==doc and table.num_rows==53268,"G07 identity or grid")
        sink = pa.BufferOutputStream()
        orc.write_table(table,sink,compression="snappy")
        return sink.getvalue().to_pybytes()


def register(book,api):
    before = previous("03-forecast")
    doc = read(STATE/"last.json")
    fid = doc["forecast_id"]
    require(fid==before["ids"][-1] and digest(encoded(doc["identity"]))==fid,"Unregistered ID")
    with closing(book.connect()) as db:
        evidence = db.execute("SELECT evidence FROM accepted WHERE feature='G06'").fetchone()
        require(evidence and fid in json.loads(evidence[0])["ids"],"Missing release")
    reader = load()
    ids = reader.sensor_ids
    root = ROOT+"/forecast"
    parent = root+"/forecast_id="+fid
    location = parent+"/data"
    target = location+"/"+batch.FILE
    manifest = parent+"/manifest.json"
    marker = parent+"/"+batch.READY
    content = independent_archive(doc,(STATE/"g07-parts.jsonl").read_bytes().splitlines(),reader)
    require(content==(STATE/"legacy.orc").read_bytes(),"Independent G07 output differs from V1")
    info = batch.checked_orc(content,doc["identity"],ids)
    meta = encoded(dict(doc,file=info,orc_location=location,hive_table=batch.table_name(NAME)))
    ready = (digest(meta)+"\n").encode()
    store(target,content)
    store(manifest,meta)
    def validated():
        data = base.get(target)
        require(base.get(manifest)==meta and base.get(marker)==ready and
                batch.checked_orc(data,doc["identity"],ids)==info,"G07 mismatch")
        return data
    def selected():
        if book.read()[1]["G07"]=="v1":
            return (STATE/"legacy.orc").read_bytes()
        return validated()
    def attempt():
        safety()
        yield_to_measurements()
        api.checked()
        batch.register(root,NAME,location,fid)
        require(base.get(target)==content and base.get(manifest)==meta,"Incomplete storage")
        store(marker,ready)
        return base.get(marker,"GETFILESTATUS")["FileStatus"]["modificationTime"]
    first = attempt()
    index = catalog.build(before["ids"],before["fallback_archives"])
    book.checkpoint(book.read()[0],"G07",index)
    catalog.check_http(api,before["ids"],index,"v1")
    t = before["last"]+15
    pair = gates.paired("G07",t,t-15,digest(selected()),digest(validated()),53268,before["ids"],
                        before["positions"],manifest,forecast_id=fid)
    gen = gates.switch(book,"G07",t,pair)
    catalog.check_http(api,before["ids"],index,"v2")
    require(first==attempt() and selected()==content,"Retry changed G07")
    result = batch.hive(f"""SELECT COUNT(*),MIN(horizon_min),MAX(horizon_min),COUNT(DISTINCT sensor_id)
             FROM {batch.table_name(NAME)} WHERE forecast_id='{fid}';""")
    require(result.strip().split()==["53268","15","180","4439"],"Hive grid "+result[:200])
    require(api.probe(fid,True)[0]["generation"]==gen and not api.errors,"G06 changed")
    return gen,dict(hive=True,retry=True,assembled_parts=27,duplicate_replay=True,
                    catalog_sha=digest(encoded(index)),retained_ids=len(index["v1"]),
                    marker=marker,mtime=first,sha=digest(content),
                    manifest=digest(meta),forecast_id=fid,ids=before["ids"],positions=before["positions"],
                    grid=result.strip().split(),end=t)


if __name__=="__main__":
    with owner():
        book = gates.ledger()
        with Dashboard(book).opened() as api:
            gen,results = register(book,api)
        gates.approve(book,gen,"G07","04-archive",**results)
