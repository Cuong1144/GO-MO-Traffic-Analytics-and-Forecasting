"""Bind the verified M08 report to the real M11 comparisons reader of each private replica."""
from contextlib import closing
from datetime import datetime
from decimal import Decimal
import json
import sqlite3

from M08 import sources
from M11 import comparison,store
from . import serving
from .common import (BASE,V1,V2,START,STREAM,base,read,require,digest,encoded,safety)

QUERY = "SELECT stream,start,version,summary,direct FROM verified_hour WHERE stream=? ORDER BY start"


def archive():
    receipt = read(BASE/"p5/03-reconcile.json")
    folder = receipt["archive"]
    require(receipt["status"]=="PASS" and folder.startswith("/gomo/results/archive/") and
            ".." not in folder,"M08 archive scope")
    meta = json.loads(base.get(folder+"/manifest.json"))
    links = sources.resolve(folder,meta)
    require(len(links)==3 and all(x["stream_id"]==STREAM for x in links.values()),"M08 lineage")
    path = folder+"/report/"+comparison.REPORT
    content = base.get(path)
    published = base.get(path,"GETFILESTATUS")["FileStatus"]["modificationTime"]
    records = comparison.parse(meta,content,stream=STREAM,links=links,published=published)
    require(len(records)==3 and sorted(int(datetime.fromisoformat(start).timestamp()//60)
            for _,start,_,_ in records)==list(range(START,START+180,60)),"Missing report period")
    return records,meta["analytics_input_version"],digest(content)


def project(path,records):
    # M11 calculates each hour outside the serving database. Waiting rows cannot leak.
    with closing(sqlite3.connect(":memory:",uri=True)) as db:
        db.execute("ATTACH DATABASE ? AS src",(path.as_uri()+"?mode=ro",))
        schema = db.execute("SELECT sql FROM src.sqlite_master WHERE type='table' AND name='verified_hour'").fetchone()
        require(schema,"Missing comparison schema")
        db.execute(schema[0])
        comparison.save(db,records)
        comparison.refresh(db)
        return db.execute(QUERY,(STREAM,)).fetchall(),comparison.comparisons(db,STREAM)


def validate(values,src,index):
    require(len(values)==len(src)==3,"M11 empty comparisons")
    for row,versions in zip(reversed(values),src,strict=True):
        item = versions[index]
        direct = row["direct"]
        require(row["state"]=="match" and row["delta"]==0 and row["stream"]==STREAM and
                direct["minutes"]==60 and direct["slots"]==17756 and
                direct["coverage_hash"]==item["coverage"] and
                int(datetime.fromisoformat(row["hour_madrid"]).timestamp()//60)==item["source"],
                "M11 source, time or coverage mismatch")
        for field,metrics in item["metrics"].items():
            measured = row["verified"][field]
            counts = [measured[k] for k in ("original","interpolated","recovered","missing")]
            require(counts==list(map(int,metrics[1:5])) and sum(counts)==int(metrics[0]) and
                    row["original_slot_delta"][field]==0,"M08 counts")
            if field=="traffic_intensity":
                require(Decimal(str(measured["passages"]))*4==Decimal(metrics[5]),"Passage mismatch")
    return digest(encoded(values))


def publish_sql(rows):
    query = QUERY.replace("?","%s")
    with closing(serving.connect("write")) as db:
        def fetch(cursor):
            cursor.execute(query,(STREAM,))
            return list(cursor.fetchall())
        with db.cursor() as c:
            existing = fetch(c)
        if existing:
            require(existing==rows,"Existing SQL comparison conflict")
            return
        def check(cursor):
            require(fetch(cursor)==rows,"SQL comparison readback")
        serving.commit(db,[("verified_hour",rows)],check)


def publish_sqlite(path,rows):
    with closing(store.connect(path)) as db,db:
        db.execute("BEGIN IMMEDIATE")
        existing = list(map(tuple,db.execute(QUERY,(STREAM,))))
        require(not existing or existing==rows,"Existing SQLite comparison conflict")
        if not existing:
            db.executemany("INSERT INTO verified_hour(stream,start,version,summary,direct) VALUES(?,?,?,?,?)",rows)
        require(list(map(tuple,db.execute(QUERY,(STREAM,))))==rows,"SQLite comparison readback")


def install(src):
    safety()
    records,version,checksum = archive()
    a,va = project(V1,records)
    safety()
    b,vb = project(V2,records)
    signature = validate(va,src,0)
    require(signature==validate(vb,src,1) and a==b,"Replica drift")
    # Before handoff, comparisons still come from V1. Commit the standby first.
    publish_sql(b)
    publish_sqlite(V2,b)
    publish_sqlite(V1,a)
    return dict(version=version,report=checksum,sha=signature,hours=3,slots=53268,
                periods=[x["hour_madrid"] for x in reversed(va)],
                delta=[x["delta"] for x in reversed(va)])


def check_http(api,proof,owner):
    route,n = api.probe(None,True)
    require(n==180 and route["comparisons"]==owner and route["comparison_sha"]==proof["sha"],
            "Wrong M08 reference or reader")
    return route
