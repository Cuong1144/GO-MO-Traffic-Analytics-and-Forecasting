"""M05 shadow join and Hive read-back before publishing any Clean marker."""
import json
from datetime import datetime
import pyarrow as pa
from M03.import_sensors import FIELDS as META
from M05.clean import hive
from M13.events import FIELDS
from lambda2.p2 import catalog
from lambda2.p3 import contract as w
from .common import STREAM, ROOT, HOURS, DATABASE, owner, require, previous, passed, digest, encoded
from .storage import CAT, SNAP, local, utc, folder, write_orc, publish, read

COLS = dict(zip(["sensor_id","t","entry_date",*FIELDS,"read_error","is_interpolated","sensor_matched",
                 "sensor_snapshot_id",*META[1:]],
                "int bigint string int int int string string boolean string string int string string double double double double int int string".split(),strict=True))
SCHEMA = pa.schema([(k,dict(int=pa.int32(),bigint=pa.int64(),string=pa.string(),boolean=pa.bool_(),
                            double=pa.float64())[v]) for k,v in COLS.items()])


def metadata(row):
    _,kind,district,code,name,x,y,lon,lat,lanes,speed,osm = [s.strip() or None for s in row]
    def bounded(v,lo,hi,cast=float):
        return cast(v) if v and lo<=cast(v)<=hi else None
    lon,lat = bounded(lon,-180,180),bounded(lat,-90,90)
    if lon is None or lat is None:
        lon = lat = None
    return [dict(URB="URB",M30="M30",OTHER="other").get((kind or "").upper()),
            bounded(district,1,21,int),code,name,bounded(x,100000,900000),bounded(y,0,10000000),lon,lat,
            bounded(lanes,1,2147483647,int),bounded(speed,1,2147483647,int),osm]


def project(h,snapshot):
    doc,table = read("g08",h,"_G08_RECEIPT")
    receipt = digest(encoded(doc))
    require(receipt==previous("01-g08")["hours"][str(h)]["receipt"] and doc["snapshot"]==SNAP
            and doc["catalog"]==CAT["id"] and doc["version"]==2,"Wrong receipt")
    rows,counts,keys = [],{},set()
    for row in table.to_pylist():
        sid,t = row["sid"],row["t"]
        d = json.loads(row["w2"])
        require(h<=t<h+60 and t%15==0 and (sid,t) not in keys and sid==d["sensor_id"] and w.slot(d)==t
                and d["status"]=="complete" and d["stream_id"]==STREAM,"Duplicate, incomplete or invalid W2")
        keys.add((sid,t))
        meta = catalog.lookup(snapshot,sid,utc(t))
        require(meta and int(meta[0])==sid,"No effective snapshot")
        counts.setdefault(str(sid),[]).append([d["valid"][k] for k in FIELDS])
        error,bits = ("N","0") if d["source_interval_min"]==1 else d["samples"][0]["flags"]
        values = [sid,t,local(t).isoformat(),*[d[k] for k in FIELDS],error,bits,True,SNAP,*metadata(meta)]
        rows.append(dict(zip(COLS,values,strict=True)))
    require(len(rows)==doc["rows"]==17756 and doc["coverage"]==w.digest(counts)
            and doc["sensors"]==w.digest(sorted(map(int,counts))) and len(counts)==4439,"Coverage")
    path = folder("clean",h)+"/data/part.orc"
    sha = write_orc(path,pa.Table.from_pylist(rows,schema=SCHEMA))
    return dict(stream=STREAM,utc=[h,h+60],madrid=local(h).isoformat(),file=path,sha256=sha,
                receipt=receipt,catalog=CAT["id"],rows=len(rows),coverage=doc["coverage"],status="qualified"),rows


def run():
    previous("01-g08")
    snapshot = catalog.read(CAT["id"])
    fall = int(datetime.fromisoformat("2022-10-30T00:00:00+00:00").timestamp())//60
    require(local(fall).hour==local(fall+60).hour and local(fall).isoformat()!=local(fall+60).isoformat(),
            "Fold collision")
    sample = {"rows":{"1":["1"]},"operating":{"records":[dict(sensor_id=1,effective_from=utc(fall).isoformat(),
              effective_until=utc(fall+60).isoformat(),schedule=None)]}}
    require(catalog.lookup(sample,1,utc(fall)) and not catalog.lookup(sample,1,utc(fall+60)),"Effective boundary")
    names = ",".join(f"`{k}` {v}" for k,v in COLS.items())
    table = DATABASE+".clean"
    ddl = f"""CREATE DATABASE IF NOT EXISTS {DATABASE};
    CREATE EXTERNAL TABLE IF NOT EXISTS {table} ({names}) PARTITIONED BY (utc_hour bigint)
    STORED AS ORC LOCATION '{ROOT}/clean';\n"""
    expected,docs = set(),{}
    cols = ["sensor_id","t","entry_date",*FIELDS,"read_error","is_interpolated","sensor_matched","sensor_snapshot_id"]
    for h in reversed(HOURS):
        doc,rows = project(h,snapshot)
        docs[h] = doc
        ddl+=f"ALTER TABLE {table} ADD IF NOT EXISTS PARTITION(utc_hour={h}) LOCATION '{folder('clean',h)}/data';\n"
        expected.update(tuple(["true" if r[k] is True else "NULL" if r[k] is None else str(r[k]) for k in cols]+[str(h)]) for r in rows)
    lines = hive(ddl+f"SELECT {','.join(cols)},utc_hour FROM {table};").splitlines()
    actual = {tuple(line.split("\t")) for line in lines}
    require(len(lines)==len(expected)==53268 and actual==expected,
            f"Hive readback {len(lines)} {next(iter(actual-expected),None)} {next(iter(expected-actual),None)}")
    releases = {h:publish("clean",h,doc,"_CLEAN_READY") for h,doc in docs.items()}
    passed("02-clean",hours=releases,rows=len(lines),matched=len(lines),table=table,
           fold=[local(fall).isoformat(),local(fall+60).isoformat()],effective_boundary=True)


if __name__=="__main__":
    with owner("m05"):
        run()
