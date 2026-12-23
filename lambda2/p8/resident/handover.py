"""Read-only handover checks. Never change routing or enable a writer."""
from pathlib import Path
from hashlib import sha256
import argparse,json,time
from ..limits import require,recovery
from ..prepare import positions
from ..laptop import assemble
from .history_review import ROOT,read,record,review

ORDER=["W1","G06","G07","Batch-M08","M03","G01","M07"]

def capacity(sample,now):
    observed=positions(sample,now)
    expected={(r["group"],r["partition"]):r["next"] for r in observed}
    rows=sample["rates"]
    worst=recovery(rows,list(expected),pause_s=sample["pause_s"],restart_s=sample["restart_s"],
                   reserve_s=sample["reserve_s"])
    for r in rows:
        require(r["next"]==r["end"]==expected[r["group"],r["partition"]],"Different offset snapshot")
    return worst

def audit(*,baseline="P0"):
    result=assemble("p6sa2","p6sb2","p6sc1","p7s2",baseline=baseline)
    require(result["laptop"]=="PASS" and not result["pending"],"Short rehearsal "+str(result["pending"]))
    require(read("p0/restore.json")["disk_sha256"]==read("cold.json")["sha256"]
            and len(read("p0/shutdown.json")["positions"])==21,"Cold recovery")
    require(read("start2.json")["ready"] is True and "Ran 8 tests" in (ROOT/"offline.log").read_text()
            and (ROOT/"offline.log").read_text().strip().endswith("OK"),"P1")
    for i in range(2,6):
        require(read(f"p{i}/06-audit.json")["status"]=="PASS",f"P{i}")
    replay=read("p7x/09-rehearsal.json")
    require(replay["status"]=="PASS" and replay["features"]==ORDER and replay["rollback"]==ORDER[::-1],"P7")
    require(read("p8s2/audit.json")["positions"]==45 and read("p8s2/audit.json")["short"]=="PASS"
            and read("p8d1/audit.json")["short"]==read("e2e2/audit.json")["short_e2e"]=="PASS","P8")
    hist=review()
    restored=record("p8-restore-trial.log","RESTORED ")
    require(restored["tables"]==14 and restored["forecast"]==hist["retained"],"Restored generation")
    readers=record("p8-reader-check.log","READERS ")
    require(readers==dict(forecast=restored["forecast"],modes=8,tables=14,http=True),"Reader parity")
    stage=read("p0-r1/stage.json" if baseline=="P0-R1" else "p8-stage.json")
    if baseline=="P0-R1":
        isolated=read("p0-r1/isolated.json")
        live=read("p0-r1/live.json")
        require(live["forecast"]==hist["retained"] and live["minutes"]==180 and live["matched_hours"]==3
                and live["runtime"]["failed"]==0 and live["points"]==53268 and len(live["units"])==4
                and all(s["ActiveState"]=="active" for s in live["units"].values()),"Live clone")
        require(isolated["status"]=="PASS" and isolated["bundle"]==stage["sha256"]
                and isolated["network"]=="loopback" and isolated["workspace"] is False
                and isolated["runtime"]["published"]==live["runtime"]["published"]
                and isolated["kafka"]["delivery"]["acknowledged"]==8878,"Isolated candidate")
    require(sha256((ROOT/stage["bundle"]).read_bytes()).hexdigest()==stage["sha256"],"Bundle drift")
    for path in Path("lambda2").rglob("*"):
        if path.is_file() and path.suffix in (".py",".sh",".hql"):
            require(sha256(path.read_bytes()).hexdigest()==stage["files"][path.as_posix()],str(path))
    require(set(stage["enabled"])=={"gomo-p8-"+s for s in ("feed.service","worker.service","serve.service","watch.timer")}
            and len(stage["units"])==5,"Autostart")
    return dict(scope="archived clone evidence and restore test",baseline=baseline,short=result["laptop"],gates=list(result["gates"]),
                assessments=result["gates"],
                order=ORDER,rollback=ORDER[::-1],restore=restored,readers=readers,history=hist["history"]["fid"],
                bundle=stage["bundle"],sha256=stage["sha256"],candidate_files=len(stage["files"]),
                changed=stage["changed"],absent=stage["absent"],
                production="HOLD",authority="V1",promote=False,retire=False)

if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--sample",type=Path)
    p.add_argument("--baseline",choices=["P0","P0-R1"],default="P0")
    args=p.parse_args()
    doc=audit(baseline=args.baseline)
    doc["live_capacity"]=capacity(json.loads(args.sample.read_bytes()),time.time()) if args.sample else "NOT_MEASURED"
    print(json.dumps(doc,indent=2))
