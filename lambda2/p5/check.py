"""Inject faults in P5 subprocesses only. Resume with the systemd catch-up timer."""
from contextlib import closing
import subprocess
import sys
from .common import owner,base,passed,previous,require
from . import jobs

CMD = [sys.executable,"-B","-m","lambda2.p5.jobs"]


def faults():
    with closing(jobs.connect()) as db:
        require(not db.execute("SELECT 1 FROM jobs").fetchone(),"Use a fresh trial")
        for stage,code,state in (("lost",91,"running"),("child",1,"retry"),("partial",92,"running"),("marker",93,"running")):
            result = subprocess.run([*CMD,stage])
            require(result.returncode==code,"Unexpected "+stage+" exit")
            period,version,status,error = db.execute("SELECT period,version,state,error FROM jobs ORDER BY period LIMIT 1").fetchone()
            require(status==state and (stage!="child" or "exit status 23" in error),"Failed fault "+stage)
            path = jobs.location(version,period)
            if stage=="partial":
                names = sorted(x["pathSuffix"] for x in base.files(path))
                require(names==["manifest.json"],"Premature publication")
            print("Verified",stage)
        require(db.execute("SELECT count(*) FROM jobs WHERE state='pending'").fetchone()[0]==3,"Missed runs")
        ts = jobs.validate(path,jobs.document(jobs.plan(),period))
        passed("06-faults",worker_exit=91,child_exit=23,pending=3,partial_hidden=True,
               after_marker_exit=93,period=period,mtime=ts)


def verify():
    scan = previous("06-scan")
    faults = previous("06-faults")
    require(scan["timer"] and scan["completed"]==4 and scan["markers"][faults["period"]]==faults["mtime"],
            "Timer did not resume published result")
    with owner("m07"):
        other = subprocess.run(CMD,capture_output=True)
        require(other.returncode and b"BlockingIOError" in other.stderr,"Concurrent owner entered")
    require(jobs.scan()==scan["markers"]==jobs.scan(),"Duplicate publication")
    with closing(jobs.connect()) as db:
        jobs_done = db.execute("SELECT period,attempts,proof FROM jobs WHERE state='done' ORDER BY period").fetchall()
        require(len(jobs_done)==4 and [r[1] for r in jobs_done]==[5,1,1,1] and
                db.execute("SELECT count(*) FROM log WHERE action='done'").fetchone()[0]==4,"Unexpected work")
        forecasts = dict(db.execute("SELECT period,clean FROM forecasts WHERE state='failed:10'"))
        require(forecasts==previous("02-clean")["hours"],"M10 source or failure test")
        passed("06-jobs",done=jobs_done,m10_failed=len(forecasts),m06_complete=True,duplicates=0,
               replays=2,concurrent_blocked=True,markers=scan["markers"])


def repeat():
    from .storage import folder
    from .g08 import classify
    for slot in range(4):
        sizes = [4439]*4
        sizes[slot] = 4438
        require(classify(sizes,10,9+slot*900)=="waiting" and
                classify(sizes,10,10+slot*900)=="quarantined","Individual deadlines")
        sizes[slot] = 0
        require(classify(sizes,10,10+slot*900)=="quarantined","Absent quarter")
    require(classify([4439]*5,0,0)=="quarantined","Fifth quarter")
    def snapshot():
        result = {}
        for h in jobs.HOURS:
            for stage,marker in (("g08","_G08_RECEIPT"),("clean","_CLEAN_READY")):
                path = folder(stage,h)
                require(not any(x["pathSuffix"] in ("_READY","_G01_OWNER") for x in base.files(path)),
                        "Unexpected legacy handoff")
                doc,_ = jobs.read(stage,h,marker)
                for p in (path+"/"+marker,path+"/manifest.json",doc["file"]):
                    result[p] = base.get(p,"GETFILESTATUS")["FileStatus"]["modificationTime"]
        return result
    before = snapshot()
    for step in ("g08","clean"):
        subprocess.run([sys.executable,"-B","-m","lambda2.p5."+step],check=True)
    require(snapshot()==before and len(before)==18,"Duplicate handoff")
    passed("06-repeat",files=len(before),changed=0,deadlines=4,absent=4,overflow_rejected=True)


if __name__=="__main__":
    with owner("faults"):
        if sys.argv[1:]==["repeat"]:
            repeat()
        elif sys.argv[1:]==["faults"]:
            faults()
        else:
            verify()
