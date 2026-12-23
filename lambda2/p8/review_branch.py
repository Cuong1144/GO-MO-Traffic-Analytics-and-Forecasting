"""Host checks for the P8 V2-only branch. No migration or cleanup commands."""
from argparse import ArgumentParser
from hashlib import sha256
from statistics import median
from math import isfinite

from .legacy_scope import BASE,fixture,scope,read,save,disposition
from .certify import certify
from .limits import require


def paired(groups,order):
    controls,changes = [],[]
    for group in groups:
        require([row["cached"] for row in group]==order,"Missing control")
        for row in group:
            t = row["seconds"]
            require(isfinite(t) and t>0,"Invalid measurement")
            (changes if row["cached"] else controls).append(t)
    a,b = median(controls),median(changes)
    return dict(control_ms=a*1000,candidate_ms=b*1000,reduction_pct=100*(1-b/a),
                controls=len(controls),changes=len(changes))


def optimized(result,scan,tables,ind):
    require(result["status"]=="PASS" and result["publish"] is False and result["keys"]==53268
            and result["hours"]==[r["hour"] for r in ind["hours"]] and result["tables"]==tables["tables"]
            and result["version"]==scan["version"] and result["proofs"]==scan["proofs"]
            and result["markers"]==scan["markers"] and set(result["get"])=={"p2","p5"}
            and all(n>0 for n in result["get"].values()) and 0<result["seconds"]<240,
            "Optimized reading changed output or scope")


def check(run):
    out = scope(run)
    prior = certify("p8s2")
    names = ["00-base","01-scope","02-clean","03-tables","04-scan","05-independent"]
    hashes = {}
    def get(key):
        p = out/(key+".json")
        require(p.resolve()==p,"Unexpected input")
        hashes[key] = sha256(p.read_bytes()).hexdigest()
        return read(p)
    base,hist,clean,tables,scan,ind = map(get,names)
    require(not (out/"stop").exists() and base["original"]==prior["original"] and base["run"]==run
            and base["production"]=="HOLD" and base["prior"]=="p8s2","Stale host input")
    doc = fixture()
    require(hist["fixture"]==doc and hist["historical"]=={"outside_fixture":22}
            and hist["backfill"] is False and hist["retire"] is False,"Historical scope")
    slots = hist["slots"]
    old = read(BASE/"p8s2/markers.json")["actions"]
    mapping = {x["action"]:(x["marker"],x["raw"]) for x in old}
    require(len(slots)>=23 and slots[0]["actions"]==[1,2] and
            [n for s in slots[:23] for n in s["actions"]]==list(range(1,91)),"Missing hours")
    for s in slots:
        require(s["decision"]==disposition(s,doc,s["has_marker"],s["has_raw"])!="manual_review"
                and len(s["states"])==len(s["actions"]) and all(n>90 or mapping[n]==(s["marker"],s["raw"])
                for n in s["actions"]),"New input or drift")
    require(all(r["status"]=="PASS" for r in (clean,tables,scan,ind)) and
            all(r["differences"]==0 for r in (clean,tables,ind)),"Differences")
    ref = read(BASE/"p5/03-reconcile.json")["hours"]
    require([r["hour"] for r in clean["timing"]]==[r["hour"] for r in ind["hours"]]==sorted(map(int,ref))
            and clean["keys"]==53268 and clean["sensors"]==5258 and all(t["rows"]==17756 for t in clean["timing"])
            and clean["catalog"]==read(BASE/"p2/02-catalog.json")["versions"]["sqoop_daa556f2647ede7977bd2b0c"]["id"],
            "Incomplete catalog or hourly input")
    for r in ind["hours"]:
        require(all(r[k]==ref[str(r["hour"])][k] for k in ("raw","keys","coverage")),"Raw mismatch")
    expected = read(BASE/"p5/04-reports.json")["scopes"]["archive"]["tables"]
    require(tables["tables"]==dict(expected,hourly_traffic=3),"M08 output")
    old_scan = read(BASE/"p5/06-scan.json")
    require(scan["version"]==old_scan["version"] and scan["markers"]==old_scan["markers"] and
            scan["proofs"]==ind["proofs"] and set(scan["proofs"])==set(scan["markers"]) and
            scan["inserted"]==[4,0] and not scan["publication"] and not ind["publication"] and
            set(ind["get"])=={"p2","p5"} and set(scan["http"])=={"GET"},"Changed release or access")
    optimized(read(out/"06-v2.json"),scan,tables,ind)
    return dict(run=run,short="PASS",production="HOLD",promote=False,retire=False,backfill=False,
                fixture_hours=1,excluded_hours=22,historical_job=doc["job"],raw=sum(r["raw"] for r in ind["hours"]),
                clean=clean["keys"],tables=tables["tables"],m07=scan["inserted"],
                join=paired([r["trials"] for r in clean["timing"]],[False,True,False,True,False]),
                scan=paired([scan["timings"]],[False,True,False,True,False,True,False]),
                sha256=hashes,original=prior["original"])


if __name__=="__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("run")
    parser.add_argument("--begin",action="store_true")
    parser.add_argument("--save",action="store_true")
    args = parser.parse_args()
    out = scope(args.run)
    if args.begin:
        require(not args.save,"Choose one action")
        prior = certify("p8s2")
        out.mkdir()
        save(out,"00-base",dict(original=prior["original"],run=args.run,prior="p8s2",production="HOLD"))
        print("PASS prerequisites")
    else:
        result = check(args.run)
        if (out/"audit.json").exists():
            require(read(out/"audit.json")==result,"Changed evidence")
        if args.save:
            save(out,"audit",result)
        print(result["short"],result["production"],result["join"],result["scan"])
