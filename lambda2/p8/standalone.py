"""Bounded, read-only HDFS rehearsal for an existing V2 release. No shared writers."""
from contextlib import closing
from collections import Counter
import json
import os
from pathlib import Path
import resource
import sqlite3
import sys
from time import monotonic, process_time

from M08.shared_checks import amount,verify_pig as verify_tables
from M09.common import wall
from M13.events import FIELDS
from lambda2.p2 import catalog
from lambda2.p5 import clean, reports, jobs
from lambda2.p5.common import HOURS, STREAM, ROOT, base, previous, digest, encoded, require
from lambda2.p5.storage import read, utc, local, CAT, SNAP
from .branch import Metadata,record,verified_json
from .legacy_scope import scope,save,fixture


def restrict(event,args):
    if event in ("os.system","subprocess.Popen","os.exec","os.posix_spawn"):
        raise ValueError("External job not allowed")
    if event=="socket.connect":
        target = args[1]
        require(isinstance(target,tuple) and target[0]=="127.0.0.1" and target[1] in (19870,19864),
                "Only WebHDFS ports allowed: "+str(target))


def load_hour(h,snapshot):
    src,table = read("g08",h,"_G08_RECEIPT")
    doc,expected = read("clean",h,"_CLEAN_READY")
    receipt = digest(encoded(src))
    require(receipt==previous("01-g08")["hours"][str(h)]["receipt"]==doc["receipt"]
            and digest(encoded(doc))==previous("02-clean")["hours"][str(h)] and
            src["source"]=="G08" and src["version"]==2 and src["snapshot"]==SNAP
            and src["catalog"]==doc["catalog"]==CAT["id"] and src["metadata"]==CAT["version"]
            and src["coverage"]==doc["coverage"] and doc["status"]=="qualified","Wrong lineage")
    raw,seen,counts = [],set(),{}
    for row in table.to_pylist():
        sid,t = row["sid"],row["t"]
        d = json.loads(row["w2"])
        require(h<=t<h+60 and t%15==0 and (sid,t) not in seen and sid==d["sensor_id"] and
                clean.w.slot(d)==t and d["status"]=="complete" and d["stream_id"]==STREAM
                and d["sensor_metadata_version"]==CAT["version"],"Invalid quarter")
        seen.add((sid,t))
        counts.setdefault(str(sid),[]).append([d["valid"][k] for k in FIELDS])
        flags = ("N","0") if d["source_interval_min"]==1 else d["samples"][0]["flags"]
        raw.append((sid,utc(t),[sid,t,local(t).isoformat(),*[d[k] for k in FIELDS],*flags,True,SNAP]))
    require(len(raw)==src["rows"]==doc["rows"]==expected.num_rows==17756 and
            len(counts)==4439 and clean.w.digest(counts)==src["coverage"],"Coverage")
    return raw,expected


def project(raw,snapshot,cached):
    m = Metadata(snapshot,catalog.lookup,clean.metadata)
    rows = []
    for sid,at,prefix in raw:
        if cached:
            meta = m.get(sid,at)
        else:
            item = catalog.lookup(snapshot,sid,at)
            require(item and int(item[0])==sid,"Invalid metadata")
            meta = clean.metadata(item)
        rows.append(dict(zip(clean.COLS,prefix+meta,strict=True)))
    return rows


def bench(raw,snapshot,expected,stop):
    trials = []
    for cached in (False,True,False,True,False):
        stop()
        t,cpu = monotonic(),process_time()
        rows = project(raw,snapshot,cached)
        trials.append(dict(cached=cached,seconds=monotonic()-t,cpu=process_time()-cpu))
        require(clean.pa.Table.from_pylist(rows,schema=clean.SCHEMA).equals(expected),"Clean differs")
    return trials,project(raw,snapshot,True)


def verify_reports(rows,artifacts):
    require(set(artifacts)==set(reports.DETAIL)|{"coverage","hourly_traffic"},"Incomplete outputs")
    for a in artifacts.values():
        require(a["path"]==ROOT+"/m06/staging/"+a["sha"]+".json","Unexpected report path")
    tables = {k:verified_json(base.get,a) for k,a in artifacts.items()}
    samples = [dict(sensor_id=r["sensor_id"],t=r["t"],stamp=wall(local(r["t"]).replace(tzinfo=None)),
               flow=r[FIELDS[0]],occ=r[FIELDS[1]],speed=r[FIELDS[2]],lim=r["max_speed"],
               err=r["read_error"],bits=r["is_interpolated"],matched=r["sensor_matched"],
               model_rate=None,model_occ=None) for r in rows]
    values,totals = reports.expected(samples)
    # Pure M08 arithmetic check against V2 tables. No archived Pig input or executable.
    verify_tables(tables,values)
    actual = {(h,k):tuple(map(amount,v)) for h,k,*v in tables["coverage"]}
    require(actual==totals and len(actual)==len(tables["coverage"])==12,"Totals or origins")
    hourly = tables["hourly_traffic"]
    require(len(hourly)==len(HOURS)==len({r[0] for r in hourly}),"Repeated hour")
    for hh,day,version,*v in hourly:
        h, = [t for t in HOURS if local(t).strftime("%H")==hh]
        require(day==local(h).date().isoformat() and version and
                tuple(map(amount,v))==totals[str(h//60),FIELDS[0]],"Hour mismatch")
    return {k:len(v) for k,v in tables.items()}


def documents(info,cached):
    artifact = info["artifacts"]["coverage"]
    totals = verified_json(base.get,artifact) if cached else None
    result = {}
    for p in jobs.PERIODS:
        if not cached:
            result[p] = jobs.document(info,p)
            continue
        key = "DAY" if p=="DAY" else str(int(p)//60)
        values = [r for r in totals if r[0]==key]
        require(len(values)==3 and {r[1] for r in values}==set(FIELDS),"Partial coverage")
        result[p] = encoded(dict(plan=info,period=p,totals=values,m09="disabled",
            madrid=local(HOURS[0]).date().isoformat() if p=="DAY" else local(int(p)).isoformat()))
    return result


def replay(work,stop):
    info = jobs.plan()
    version = digest(encoded(info))
    scan = previous("06-scan")
    require(version==scan["version"],"Plan changed")
    timings = []
    reference = documents(info,False)
    for cached in (False,True,False,True,False,True,False):
        stop()
        start = monotonic()
        docs = documents(info,cached)
        timings.append(dict(cached=cached,seconds=monotonic()-start))
        require(reference==docs,"M07 bytes changed")
    outputs = documents(info,True)
    marks = {p:jobs.validate(jobs.location(version,p),payload) for p,payload in outputs.items()}
    require(marks==scan["markers"],"M07 marker drift")
    proofs = {p:digest(v) for p,v in outputs.items()}
    inserted = []
    for _ in range(2):
        with closing(sqlite3.connect(work/"verified.sqlite")) as db:
            inserted.append(record(db,STREAM,version,jobs.GEN,proofs))
    require(inserted==[4,0],"Not idempotent")
    return dict(timings=timings,markers=marks,version=version,proofs=proofs,inserted=inserted)


def main(run):
    out = scope(run)
    prior = json.loads((out/"01-scope.json").read_bytes())
    require(prior["fixture"]==fixture() and prior["historical"]=={"outside_fixture":22},"Review history")
    require(os.getenv("WSL_DISTRO_NAME")=="GO-MO-P0" and Path.cwd()==out.parent/"v1","Clone only")
    work = Path("/var/lib/gomo/v2")/run
    require(work.resolve()==work,"Redirected trial")
    work.mkdir(mode=0o700)
    sys.addaudithook(restrict)
    calls = Counter()
    def observe(event,args):
        if event=="urllib.Request":
            url = args[0]
            require(args[3]=="GET" and "/webhdfs/v1/gomo/v2/" in url and ".." not in url,"Unexpected HDFS path")
            calls["GET"]+=1
    sys.addaudithook(observe)
    def stop():
        require(not (out/"stop").exists() and int(Path("/proc/meminfo").read_text().split(
            "MemAvailable:")[1].split()[0])>1800000,"Stop or memory")
    stop()
    snapshot = catalog.read(CAT["id"])
    require(len(snapshot["rows"])==CAT["n"],"Snapshot")
    timings,cleaned = [],[]
    for h in HOURS:
        raw,expected = load_hour(h,snapshot)
        trials,rows = bench(raw,snapshot,expected,stop)
        timings.append(dict(hour=h,rows=len(rows),trials=trials))
        cleaned.extend(rows)
        print("Clean",h,len(rows))
    save(out,"02-clean",dict(status="PASS",catalog=CAT["id"],sensors=len(snapshot["rows"]),
                              timing=timings,keys=len(cleaned),differences=0))
    stop()
    checked = verify_reports(cleaned,previous("04-reports")["artifacts"])
    save(out,"03-tables",dict(status="PASS",tables=checked,differences=0))
    print("M08",checked)
    del cleaned
    proof = replay(work,stop)
    stop()
    save(out,"04-scan",dict(status="PASS",**proof,http=dict(calls),peak_kib=resource.getrusage(
        resource.RUSAGE_SELF).ru_maxrss,publication=False,retire=False))
    print("M07",proof["inserted"])


if __name__=="__main__":
    main(sys.argv[1])
