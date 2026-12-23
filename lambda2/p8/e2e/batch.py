"""G08 -> P5 Hive SQL -> M08 verification -> M11-compatible report and scoped M07 receipts."""
from collections import defaultdict
from contextlib import closing
import csv
import io
import json
import sqlite3
from decimal import Decimal
import time
import pyarrow as pa
from M08 import sources
from M08.shared_checks import amount,verify_pig as validate_details
from M09.common import wall
from M11 import comparison,store
from M13.events import FIELDS
from lambda2.p2 import catalog
from lambda2.p8.branch import Metadata,record
from .archive import DATABASE,put
from .common import (WORK,ROOT,OUT,N,STREAM,START,prior,check,guard,done,require,base,digest,encoded)
from .stream import CAT,SNAP,current_catalog
# P5 initialization validates pinned P3/P4 receipts. Direct every P5 write to this run.
base.OUT = OUT.parent/"p3"
from lambda2.p5 import reports,storage,clean
from lambda2.p5.storage import local,utc
reports.ROOT = storage.ROOT = ROOT
reports.DATABASE = DATABASE
reports.STATE = WORK
HOURS = list(range(START,START+180,60))


def prepare():
    index = Metadata(current_catalog(),catalog.lookup,clean.metadata)
    links,src,parts = {},[],{}
    with closing(base.ro(WORK/"sinks.sqlite")) as db:
        for h in HOURS:
            guard()
            hh = local(h).strftime("%H")
            seen,counts,all_rows,strings = set(),defaultdict(list),[],[]
            rows = db.execute("SELECT t,sid,p,off,body FROM inbox WHERE branch='G08' AND t>=? AND t<? ORDER BY sid,t",
                              (h,h+60))
            raw = []
            for t,sid,p,n,body in rows:
                d = json.loads(body)
                require(d["stream_id"]==STREAM and d["sensor_id"]==sid and d["status"]=="complete"
                        and d["source_interval_min"]==1 and d["sensor_metadata_version"]==CAT["version"]
                        and (sid,t) not in seen and t%15==0,"G08 row")
                seen.add((sid,t))
                raw.append(dict(t=t,sid=sid,p=p,off=n,w2=body))
                counts[str(sid)].append([d["valid"][k] for k in FIELDS])
                vals = [d[k] for k in FIELDS]
                stamp = wall(local(t).replace(tzinfo=None))
                value = [sid,t,local(t).isoformat(),*vals,"N","0",True,SNAP,*index.get(sid,utc(t))]
                r = dict(zip(clean.COLS,value,strict=True))
                all_rows.append(r)
                strings.append(f"{sid},{stamp},"+",".join("" if x is None else str(x) for x in vals)+",N,0\n")
            require(len(counts)==N and len(seen)==4*N and all(len(v)==4 for v in counts.values()),"Incomplete G08")
            folder = ROOT+"/g08/"+str(h)
            raw_sha = storage.write_orc(folder+"/data/w2.orc",pa.Table.from_pylist(raw))
            links[hh] = dict(stream_id=STREAM,hour=local(h).isoformat()[:13],interval_min=1,
                             coverage_hash=sources.coverage_hash(counts),source_version=digest("".join(strings).encode()),
                             policy=sources.POLICY,unit="vehicles")
            proof = encoded(dict(source=links[hh],raw=raw_sha,keys=len(raw),catalog=CAT["id"],utc=[h,h+60]))
            put(folder+"/manifest.json",proof)
            put(folder+"/_G08_RECEIPT",digest(proof).encode())
            dest = ROOT+"/clean/"+str(h)
            path = dest+"/data/part.orc"
            table = pa.Table.from_pylist(all_rows,schema=clean.SCHEMA)
            clean_sha = storage.write_orc(path,table)
            meta = encoded(dict(receipt=digest(proof),file=path,sha=clean_sha,rows=table.num_rows,stream=STREAM))
            put(dest+"/manifest.json",meta)
            put(dest+"/_CLEAN_READY",digest(meta).encode())
            parts[hh] = digest(meta)
            for r in storage.read_orc(path,clean_sha).to_pylist():
                src.append(dict(scope_id="e2e",sensor_id=r["sensor_id"],t=r["t"],stamp=wall(local(r["t"]).replace(tzinfo=None)),
                    flow=r[FIELDS[0]],occ=r[FIELDS[1]],speed=r[FIELDS[2]],lim=r["max_speed"],err=r["read_error"],
                    bits=r["is_interpolated"],matched=r["sensor_matched"],model_rate=None,model_occ=None))
            del raw
            print("G08",hh,len(all_rows))
    return src,links,parts


def analyze(rows,output):
    tables = {n:[] for n in (*reports.DETAIL,"coverage")}
    for row in output.splitlines():
        name,scope,*cols = ["" if s=="NULL" else s for s in row.split("\t")]
        require(scope=="e2e","Wrong Hive scope")
        if name=="congestion":
            cols[2] = wall(local(int(cols[2])).replace(tzinfo=None))
        tables[name].append(cols)
    data,totals = reports.expected(rows)
    validate_details(tables,data)
    got = {(p,m):tuple(map(amount,v)) for p,m,*v in tables["coverage"]}
    require(got==totals and len(got)==len(tables["coverage"])==12,"Hive totals")
    return tables


def publish(links,parts,tables,on_commit=None):
    day = local(START).date().isoformat()
    labels = sorted(links)
    version = digest(encoded(dict(clean=parts,stream=STREAM,totals=sorted(tables["coverage"]))))
    tables["hourly_traffic"] = [[local(int(k)*60).strftime("%H"),day,version,*v]
                               for k,m,*v in tables["coverage"] if k!="DAY" and m==FIELDS[0]]
    require(len(tables["hourly_traffic"])==3,"Hourly output")
    proofs = {}
    for name,rows in tables.items():
        data = encoded(sorted(rows))
        put(ROOT+"/m06/"+name+".json",data)
        proofs[name] = digest(data)
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow("manifest_version date_madrid included_hours clock_hour metric row_keys original_slots source_interpolated_slots model_slots missing_slots estimated_passages".split())
    for k,m,n,orig,interp,model,missing,total,_ in sorted(tables["coverage"]):
        label = "DAY" if k=="DAY" else local(int(k)*60).strftime("%H")
        passages = str(Decimal(total)/4) if m==FIELDS[0] and total else ""
        w.writerow([version,day,",".join(labels),label,m,n,orig,interp,model,missing,passages])
    content = buf.getvalue().encode()
    meta = dict(schema_version=3,status="verified",stream_id=STREAM,included_hours=labels,date_madrid=day,
                analytics_input_version=version,archive_run_id=STREAM,links=links,artifacts=proofs,
                report_sha256={comparison.REPORT:digest(content)})
    folder = ROOT+"/m08"
    put(folder+"/report/"+comparison.REPORT,content)
    put(folder+"/manifest.json",encoded(meta))
    published = base.get(folder+"/manifest.json","GETFILESTATUS")["FileStatus"]["modificationTime"]
    records = comparison.parse(json.loads(base.get(folder+"/manifest.json")),
                               base.get(folder+"/report/"+comparison.REPORT),STREAM,links,published)
    with closing(store.connect(WORK/"speed.sqlite")) as db:
        comparison.save(db,records)
        comparison.refresh(db)
        matches = comparison.comparisons(db,STREAM)
        require(len(matches)==3 and all(x["state"]=="match" and x["delta"]==0 and
                 x["direct"]["minutes"]==60 and x["direct"]["slots"]==N*4 for x in matches),
                 "Comparison "+str([x["state"] for x in matches]))
    marks = {}
    for k in [str(h) for h in HOURS]+["DAY"]:
        period = "DAY" if k=="DAY" else str(int(k)//60)
        entries = sorted(r for r in tables["coverage"] if r[0]==period)
        require(len(entries)==3,"Coverage period")
        body = encoded(dict(version=version,period=k,totals=entries,m08=digest(encoded(meta)),stream=STREAM))
        root = ROOT+"/m07/"+k
        put(root+"/manifest.json",body)
        put(root+"/_M06_READY",digest(body).encode())
        require(base.get(root+"/_M06_READY").decode()==digest(base.get(root+"/manifest.json")),"Marker")
        marks[k] = digest(body)
        if on_commit:
            on_commit(k,marks[k],root)
    with closing(sqlite3.connect(WORK/"jobs.sqlite")) as db:
        first = record(db,STREAM,version,1,marks)
        require(first in (0,4) and record(db,STREAM,version,1,marks)==0,"Non-idempotent scan")
    return dict(version=version,markers=marks,tables={k:len(v) for k,v in tables.items()},
                comparisons=[dict(hour=x["hour_madrid"],state=x["state"],delta=x["delta"],
                                  passages=x["direct"]["passages"]) for x in matches])


def run(on_commit=None):
    check()
    if on_commit:
        from M05.clean import hive
        require(prior("g08-ready")["catalog"]==CAT["id"],"Wrong G08 snapshot")
        hive("CREATE DATABASE IF NOT EXISTS "+DATABASE+";")
    else:
        prior("06-g07")
    rows,links,parts = prepare()
    require(len(rows)==N*12,"Clean keys")
    if not (OUT/"07-clean.json").exists():
        done("07-clean",parts=parts,keys=len(rows),links=links)
    require(prior("07-clean")["parts"]==parts,"Changed Clean")
    print("Hive SQL started")
    output = reports.execute(rows)
    print("Hive returned",len(output))
    tables = analyze(rows,output)
    done("08-batch",**publish(links,parts,tables,on_commit),sql=digest(output.encode()),hive=DATABASE)


if __name__=="__main__":
    run()
