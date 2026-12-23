"""Second process: reconcile restored M07 ledger and archived Raw with the P8 candidate."""
from contextlib import closing
from collections import Counter
import json
import os
from pathlib import Path
import sqlite3
import sys
from time import monotonic
from urllib.parse import parse_qs,urlsplit

from lambda2.p5 import jobs
from lambda2.p5.reconcile import independent
from lambda2.p5.storage import fingerprint
from .legacy_scope import scope,save
from .standalone import (load_hour,project,documents,restrict,read,catalog,CAT,FIELDS,HOURS,
                         STREAM,require,previous,digest,encoded)


def check(run):
    out = scope(run)
    home = Path("/var/lib/gomo/v2")/run/"verified.sqlite"
    require(os.environ.get("WSL_DISTRO_NAME")=="GO-MO-P0" and Path.cwd()==out.parent/"v1"
            and home.resolve()==home and home.is_file(),"Wrong environment")
    prev = json.loads((out/"04-scan.json").read_bytes())
    require(prev["status"]=="PASS" and prev["inserted"]==[4,0],"Incomplete scanner")
    sys.addaudithook(restrict)
    calls = Counter()
    def only_v2(event,args):
        if event=="urllib.Request":
            req = urlsplit(args[0])
            require(req.path.startswith("/webhdfs/v1/gomo/v2/") and ".." not in req.path and args[3]=="GET"
                    and parse_qs(req.query).get("op") in (["OPEN"],["GETFILESTATUS"]),"Outside read boundary")
            calls[req.path.split("/")[5]]+=1
    sys.addaudithook(only_v2)
    start = monotonic()
    snapshot = catalog.read(CAT["id"])
    hours = []
    for h in HOURS:
        require(not (out/"stop").exists(),"Stopped")
        raw,expected = load_hour(h,snapshot)
        rows = project(raw,snapshot,True)
        doc,_ = read("g08",h,"_G08_RECEIPT")
        require(doc["raw"]==fingerprint(h),"Source offset fingerprint")
        ref = previous("03-reconcile")["hours"][str(h)]
        quarters,coverage,n = independent(h)
        require(n==ref["raw"] and len(quarters)==len(rows)==ref["keys"]==expected.num_rows
                and coverage==ref["coverage"]==doc["coverage"],"Source coverage")
        for row in rows:
            require(quarters.pop((row["sensor_id"],row["t"]))==tuple(row[k] for k in FIELDS),
                    "Different quarter")
        require(not quarters,"Missing keys")
        hours.append(dict(hour=h,raw=n,keys=len(rows),coverage=coverage))
        print(h,n,len(rows),flush=True)
    plan = jobs.plan()
    version = digest(encoded(plan))
    require(version==prev["version"] and sum(h["raw"] for h in hours)==803459,"Plan or source drift")
    with closing(sqlite3.connect(home.as_uri()+"?mode=ro",uri=True)) as db:
        require(db.execute("PRAGMA quick_check").fetchall()==[("ok",)],"Ledger integrity")
        proof = dict(db.execute("SELECT period,sha FROM verified WHERE stream=? AND version=? AND generation=?",
                                 (STREAM,version,jobs.GEN)))
    docs = documents(plan,True)
    require(proof==prev["proofs"]=={p:digest(v) for p,v in docs.items()} and
            prev["markers"]=={p:jobs.validate(jobs.location(version,p),v) for p,v in docs.items()},
            "Changed markers or ledger")
    save(out,"05-independent",dict(status="PASS",hours=hours,proofs=proof,get=dict(calls),
          seconds=monotonic()-start,stream=STREAM,differences=0,publication=False))
    print("PASS independent Raw, 4 M07 releases")


if __name__=="__main__":
    check(sys.argv[1])
