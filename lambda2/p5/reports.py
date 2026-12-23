"""Hive execution and parity against archived Pig, plus controlled coverage cases."""
from collections import defaultdict
import json
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from uuid import uuid4
from M05.clean import hive
from M06.shared import TEZ_SMALL
from M08.shared_checks import verify_pig, amount, ORIGINS, total
from M09.common import MADRID, wall
from M13.events import FIELDS
import pyarrow as pa
from .common import (HOURS, DATABASE, ROOT, STATE, owner, previous, require, passed, base, digest, encoded)
from .storage import local, read, write_orc, put
from .recovery import fixture,select


def archive_rows():
    rows = []
    for h in reversed(HOURS):
        doc,data = read("clean",h,"_CLEAN_READY")
        require(digest(encoded(doc))==previous("02-clean")["hours"][str(h)],"Clean changed")
        for r in data.to_pylist():
            rows.append(dict(scope_id="archive",sensor_id=r["sensor_id"],t=r["t"],
                 stamp=wall(local(r["t"]).replace(tzinfo=None)),flow=r[FIELDS[0]],occ=r[FIELDS[1]],
                 speed=r[FIELDS[2]],lim=r["max_speed"],err=r["read_error"],bits=r["is_interpolated"],
                 matched=r["sensor_matched"],model_rate=None,model_occ=None))
    return rows


def prepare():
    rows = archive_rows()
    grid = fixture()
    reason,records = select(grid,True,90)
    require(reason=="success" and len(records)==48,"M09 fixture failed")
    fills = {(sid,stamp,name):Decimal(x) for sid,stamp,name,x,*_ in records}
    for r in grid:
        sid,stamp = r["sensor_id"],r["stamp"]
        t = int(datetime.fromisoformat(stamp).replace(tzinfo=MADRID).timestamp())//60
        rows.append(dict(scope_id="fixture",sensor_id=sid,t=t,stamp=stamp,flow=r[FIELDS[0]],occ=r[FIELDS[1]],
             speed=r[FIELDS[2]],lim=r["max_speed"],err="N",bits="0",matched=True,
             model_rate=fills.get((sid,stamp,FIELDS[0])),model_occ=fills.get((sid,stamp,FIELDS[1]))))
    rows[-1].update(flow=None,occ=None,speed=None)
    rows[-2].update(bits="111",flow=4100)
    rows[-3].update(err="S")
    rows[-4].update(err="E")
    rows[-5].update(flow=0)
    return rows,digest(encoded(records))


def execute(rows):
    sql = Path(__file__).with_suffix(".hql").read_text()
    key = digest(encoded([digest(sql.encode()),digest(str(rows).encode())]))
    cache = STATE/(key+".tsv")
    if not cache.exists():
        tag = "r"+uuid4().hex
        path = ROOT+"/work/"+tag
        types = dict(int=pa.int32(),bigint=pa.int64(),string=pa.string(),boolean=pa.bool_(),d=pa.decimal128(18,6))
        schema = pa.schema([(k,types[v]) for k,v in zip(rows[0],
            "string int bigint string int int int int string string boolean d d".split(),strict=True)])
        write_orc(path+"/input/part.orc",pa.Table.from_pylist(rows,schema=schema))
        prefix = DATABASE+"."+tag
        statement = TEZ_SMALL+sql.format(src=prefix+"_src",dst=prefix+"_samples",path=path)
        (STATE/(tag+".hql")).write_text(statement)
        result = hive(statement)
        tmp = cache.with_suffix(".tmp")
        tmp.write_text(result)
        tmp.replace(cache)
    return cache.read_text()


def expected(rows):
    data,groups = {},defaultdict(list)
    for r in rows:
        key = str(r["sensor_id"]),r["stamp"]
        require(key not in data,"Ambiguous Pig label")
        raw = [r["flow"],r["occ"],r["speed"]]
        base_row = [*raw,r["err"],r["bits"],str(r["matched"]),None,None,None,None,None,r["lim"]]
        values,origins = [],[]
        for i,fill in enumerate((r["model_rate"],r["model_occ"],None)):
            x = fill if fill is not None else None if r["err"]=="S" else raw[i]
            origin = ("model_recovered" if fill is not None else "missing" if x is None else
                      "source_interpolated" if r["bits"] and len(r["bits"])==3 and r["bits"][i]=="1" else "original")
            values.append(amount(x))
            origins.append(origin)
            for period in (str(r["t"]//60),"DAY"):
                groups[period,FIELDS[i]].append((amount(x),origin))
        data[key] = tuple(values),tuple(origins),base_row
    cover = {}
    for key,entries in groups.items():
        value = total(x for x,_ in entries)
        model = None if value is None else sum(x for x,o in entries if o=="model_recovered")
        cover[key] = (len(entries),*[sum(o==a for _,o in entries) for a in ORIGINS],value,model)
    return data,cover


DETAIL = ("traffic_variation","traffic_levels","congestion","anomalies","sensor_groups")


def compare(rows,output,model_sha):
    archive = previous("03-reconcile")["archive"]
    meta = json.loads(base.get(archive+"/manifest.json"))
    def pig(name):
        path = archive+"/pig/"+name
        return [line.split("\t") for f in base.files(path) if f["pathSuffix"].startswith("part-")
                for line in base.get(path+"/"+f["pathSuffix"]).decode().splitlines()]
    old = {name:pig(name) for name in DETAIL}
    actual = {k:{name:[] for name in (*DETAIL,"coverage")} for k in {r["scope_id"] for r in rows}}
    for line in output.splitlines():
        name,scope,*cols = ["" if s=="NULL" else s for s in line.split("\t")]
        if name=="congestion":
            cols[2] = wall(local(int(cols[2])).replace(tzinfo=None))
        actual[scope][name].append(cols)
    summary = {}
    for scope,tables in actual.items():
        data,totals = expected([r for r in rows if r["scope_id"]==scope])
        verify_pig(tables,data)
        got = {(period,metric):tuple(map(amount,values)) for period,metric,*values in tables["coverage"]}
        require(len(got)==len(tables["coverage"]) and got==totals,"Coverage "+str(list(set(totals.items())-set(got.items()))[:1]))
        if scope=="archive":
            verify_pig(old,data)
            hourly = pig("hourly_traffic")
            require(len(hourly)==len(HOURS) and len({r[0] for r in hourly})==len(HOURS),"Hourly keys")
            for hh,day,version,*values in hourly:
                h, = [x for x in HOURS if local(x).strftime("%H")==hh]
                require(day==meta["date_madrid"] and version==meta["analytics_input_version"] and
                        tuple(map(amount,values))==got[str(h//60),FIELDS[0]],"Pig totals")
        summary[scope] = dict(tables={name:len(items) for name,items in tables.items()},
                              totals=sorted(tables["coverage"]),differences=0)
    actual["archive"]["hourly_traffic"] = [
        [local(int(period)*60).strftime("%H"),meta["date_madrid"],meta["analytics_input_version"],*vals]
        for period,metric,*vals in actual["archive"]["coverage"]
        if period!="DAY" and metric==FIELDS[0]]
    artifacts = {}
    for name,items in actual["archive"].items():
        payload = encoded(sorted(items))
        path = ROOT+"/m06/staging/"+digest(payload)+".json"
        put(path,payload)
        artifacts[name] = dict(path=path,sha=digest(payload))
    return dict(scopes=summary,model_sha=model_sha,artifacts=artifacts,
                archive=archive,methods=["Hive","archived Pig","M08 independent"])


if __name__=="__main__":
    with owner("sql"):
        previous("03-reconcile")
        rows,model_sha = prepare()
        output = execute(rows)
        passed("04-reports",**compare(rows,output,model_sha))
