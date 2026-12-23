"""Recheck the pinned three-hour V2 publication without the old coordinator or a new publication."""
from collections import Counter
from contextlib import closing
import os
from pathlib import Path
import sqlite3
import sys
from time import monotonic
from urllib.parse import urlsplit,parse_qs

from .legacy_scope import scope,save
from .standalone import (HOURS,STREAM,FIELDS,CAT,require,restrict,load_hour,project,catalog,clean,
                         jobs,previous,verify_reports,documents,encoded,digest)


def serve_reads_only(event,args,calls):
    restrict(event,args)
    if event=="urllib.Request":
        u = urlsplit(args[0])
        require(args[3]=="GET" and ".." not in u.path and parse_qs(u.query).get("op") in
                (["GETFILESTATUS"],["OPEN"]) and u.path.startswith(
                ("/webhdfs/v1/gomo/v2/p5/","/webhdfs/v1/gomo/v2/p2/sensors/")),"Not a V2 read")
        calls[u.path.split("/")[5]]+=1


def check(run):
    out = scope(run)
    ledger = Path("/var/lib/gomo/v2")/run/"verified.sqlite"
    require(os.environ.get("WSL_DISTRO_NAME")=="GO-MO-P0" and Path.cwd()==out.parent/"v1"
            and ledger.resolve()==ledger and ledger.is_file(),"Expected isolated ledger")
    calls = Counter()
    start = monotonic()
    sys.addaudithook(lambda event,args:serve_reads_only(event,args,calls))
    snapshot = catalog.read(CAT["id"])
    rows = []
    for h in HOURS:
        require(not (out/"stop").exists(),"Stop")
        raw,reference = load_hour(h,snapshot)
        frame = project(raw,snapshot,True)
        require(clean.pa.Table.from_pylist(frame,schema=clean.SCHEMA).equals(reference),"Changed Clean")
        rows.extend(frame)
    plan = jobs.plan()
    version = digest(encoded(plan))
    checked = verify_reports(rows,plan["artifacts"])
    docs = documents(plan,True)
    marks = {p:jobs.validate(jobs.location(version,p),v) for p,v in docs.items()}
    require(marks==previous("06-scan")["markers"],"Changed marker")
    with closing(sqlite3.connect(ledger.as_uri()+"?mode=ro",uri=True)) as db:
        saved = dict(db.execute("SELECT period,sha FROM verified WHERE stream=? AND version=? AND generation=?",
                               (STREAM,version,jobs.GEN)))
    require(saved=={p:digest(v) for p,v in docs.items()} and len(saved)==4 and
            set(calls)=={"p2","p5"} and not (out/"stop").exists(),"Different release")
    return dict(status="PASS",hours=HOURS,version=version,keys=len(rows),tables=checked,
                get=dict(calls),markers=marks,proofs=saved,seconds=monotonic()-start,publish=False)


if __name__=="__main__":
    run, = sys.argv[1:]
    doc = check(run)
    save(scope(run),"06-v2",doc)
    print(doc["status"],doc["keys"],doc["get"],round(doc["seconds"],3))
