"""Read immutable rehearsal artifacts and replay the exact ledger decisions on a local temporary copy."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from .ledger import Ledger,STEPS
from .history_check import compare_hour,read_control
from .timing import check
from .status import BASE


def verify_receipts(jobs,t,receipts):
    check(len(receipts)==4 and len(set(jobs["timers"]))==4,"Missing timer receipts")
    seen = set()
    for i,(event,n) in enumerate(zip(receipts,(1,2,3,3),strict=True)):
        check(event["invocation"]==jobs["timers"][i] and event["gen"]==jobs["generation"]==7
              and event["index"]==i and event["start"]==t and event["token"] not in seen,
              "Reused or out-of-order timer")
        seen.add(event["token"])
        check(event["markers"]=={str(h):jobs["markers"][str(h)] for h in range(t,t+60*n,60)},
              "Marker changed after replay")


def replay(folder):
    def read(label):
        return json.loads((folder/(label+".json")).read_bytes())
    original,returned = read("ledger"),read("return")
    check(original["clock"]==returned["clock"]=="replay" and
          original["run"]==returned["run"]==folder.name,"Wrong rehearsal")
    check(returned["switches"][:7]==original["switches"] and len(returned["switches"])==14 and
          len(original["accepted"])==7 and not original["frozen"],"Incomplete switch history")
    ordered = [*STEPS,*reversed(STEPS)]
    awards = {row["gen"]:row for row in original["accepted"]}
    with TemporaryDirectory() as tmp:
        log = Ledger(Path(tmp)/"publish.sqlite",original["switches"][0]["stream"],"replay")
        for i,(row,feature) in enumerate(zip(returned["switches"],ordered,strict=True)):
            proof = json.loads(row["proof"])
            check(row["feature"]==feature and row["gen"]==i+1 and row["owner"]==("v2" if i<7 else "v1")
                  and proof["release"]==folder.name,"Wrong order or scope")
            gen = log.change(i,feature,row["minute"],row["owner"],proof,proof,"offline replay")
            if i<7:
                for cp in original["checkpoints"]:
                    if cp["gen"]==gen:
                        log.checkpoint(gen,cp["name"],json.loads(cp["value"]))
                check(awards[gen]["feature"]==feature,"Invalid decision")
                log.approve(gen,feature,json.loads(awards[gen]["evidence"]))
            check(log.read()[1][feature]==row["owner"] and log.read(minute=row["minute"]-1)[1][feature]!=row["owner"],
                  "Wrong late owner")
        check(set(log.read()[1].values())=={"v1"} and not log.export()["accepted"],"Incomplete rollback")
    result = dict(trial=folder.name,forward=ordered[:7],rollback=ordered[7:],checkpoints=len(original["checkpoints"]))
    if folder.name=="p7x" or "timers" in json.loads(awards[7]["evidence"]):
        def receipt(label):
            doc = read(label)
            check(doc["run"]==folder.name and doc["clock"]=="replay" and doc["status"]=="PASS",label)
            return doc
        jobs = receipt("08-jobs")
        t = original["switches"][6]["minute"]
        for gen,label in enumerate(("03-forecast","04-archive","05-batch","06-snapshot","07-raw","08-jobs"),2):
            doc = receipt(label)
            check(all(doc[k]==v for k,v in json.loads(awards[gen]["evidence"]).items()),"Decision drift "+label)
        verify_receipts(jobs,t,[receipt(f"tick-7-{t}-{i}") for i in range(4)])
        report = receipt("comparison")
        verified = receipt("09-rehearsal")
        check(report["sha"]==receipt("05-batch")["comparison_sha"]==verified["comparison_sha"]
              and report["readers"]==["v1","v2"] and report["hours"]==3
              and report["delta"]==verified["comparison_delta"]==[0,0,0],"M11 readback")
        check(verified["preserved_archives"]==verified["preserved_ids"]==5 and verified["freeze"]
              and not verified["failed_probe_sessions"] and not verified["promote"],"Unsafe rehearsal")
        result.update(timers=4,archives=5,comparison_delta=report["delta"])
    return result


def main():
    result = replay(BASE/"p7a")
    root = BASE/"p7proof"
    def evidence(name):
        doc = json.loads((root/(name+".json")).read_bytes())
        check(doc["run"]=="p7proof" and doc["status"]=="PASS","Supplemental test failed")
        return doc
    g07 = evidence("01-archive")
    archive = json.loads((BASE/"p7a/04-archive.json").read_bytes())
    check(g07["sha"]==archive["sha"] and g07["ids"]==archive["ids"] and g07["rows"]==53268
          and g07["duplicate_ignored"] and g07["reordered"] and len(g07["denied"])==2,"G07 readback")
    m07 = evidence("02-scanner")
    check(len(m07["markers"])==3 and m07["reopened"] and m07["missing"]==0,"M07 restart")
    day = BASE/"p7day"
    report,totals = read_control(day)
    pairs = [compare_hour(day,report,t) for t in range(report["start"],report["end"],60)]
    check(pairs==evidence("03-check")["control"],"Independent daily control")
    result.update(status="PASS",day=report["day"],hourly=len(pairs),rows=report["rows"],
                  elapsed_24h=False,source="recorded rehearsal",promote=False)
    if (BASE/"p7x/09-rehearsal.json").exists():
        result["additional"] = replay(BASE/"p7x")
    print(json.dumps(result,indent=2))


if __name__=="__main__":
    main()
