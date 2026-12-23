"""Publication ledger for exactly one pilot stream. No credentials, shared paths or live writers."""
from contextlib import closing,contextmanager
from datetime import datetime,timezone
from hashlib import sha256
import json
import math
import re
import sqlite3
import time

STEPS = ("W1","G06","G07","Batch-M08","M03","G01","M07")
GRIDS = (1,15,15,60,60,60,60)


def check(ok,message):
    if not ok:
        raise ValueError(message)


def safe_partition(item):
    n = item["next"]
    start,end = item["begin"],item["end"]
    mu,rate = item["service"],item["arrival"]
    check(all(type(v) is int and v>=0 for v in (n,start,end)) and start<=n<=end,"offset gap")
    check(all(math.isfinite(v) and v>=0 for v in (rate,mu)) and mu>rate,"no catch-up capacity")
    seconds = (end-n)/(mu-rate)
    check(0<=item["age"] and seconds+item["age"]+item["reserve"]<item["ttl"] and
          0<=item["bytes"]<item["limit"] and item["reserve"]>0,"retention risk")
    return seconds


def validate(left,right):
    check(left==right,"standby behind")
    check(left.get("snapshot") and left.get("checkpoint") and left.get("digest") and
          left.get("release") and left.get("reference") and left.get("keys",0)>0,"missing proof")
    check(left.get("pending")==0 and left.get("open")==[] and left.get("faults")==[],"unsafe handoff")
    check(set(left["partitions"])=={"0","1","2"},"partition missing")
    check(left.get("ids") and len(set(left["ids"]))==len(left["ids"]),"missing or duplicate releases")
    if left.get("source")=="immutable replay":
        check(all(p["next"]==p["end"] for p in left["partitions"].values()),"unread replay records")
    return max(safe_partition(p) for p in left["partitions"].values())


def verify_ranges(raw,ranges,records):
    check(set(raw)==set(ranges)=={"0","1","2"},"Raw partitions")
    total = 0
    for p,r in raw.items():
        start,cut,end = r["first"],r["cut"],r["next"]
        check(all(type(x) is int for x in (start,cut,end)) and 0<=start<cut<end,"Raw boundaries")
        check(ranges[p]=={"v1":[start,cut],"v2":[cut,end]},"Raw gap or overlap")
        total += end-start
    check(total==records,"Raw count")


def verify_catalog(index,evidence,proof):
    ids = set(proof["ids"])
    head = proof["forecast_id"]
    check(len(ids)==evidence["retained_ids"]==5 and set(evidence["ids"])==ids and
          set(index)=={"v1","v2"} and set(index["v1"])==set(index["v2"])==ids,"archive coverage")
    for fid in ids:
        old = index["v1"][fid]
        check(old["id"]==fid and old["store"]=="v1" and re.fullmatch("[0-9a-f]{64}",old["sha"]) and
              index["v2"][fid]==dict(old,store="v2" if fid==head else "v1"),"archive routing")
    payload = (json.dumps(index,sort_keys=True,separators=(",",":"),allow_nan=False)+"\n").encode()
    check(index["v2"][head]["sha"]==evidence["sha"] and head==evidence["forecast_id"] and
          sha256(payload).hexdigest()==evidence["catalog_sha"],"archive digest")


def verify_timers(evidence):
    timers = evidence.get("timers",[])
    check(len(timers)==len(set(timers))==4 and all(re.fullmatch("[a-f0-9]{32}",x) for x in timers)
          and evidence["attempts"]==[1,2,1],"invalid scanner receipts")


class Ledger:
    def __init__(self,path,stream,clock):
        self.path,self.stream,self.clock = path,stream,clock
        check(clock in ("wall","replay"),"clock")
        with closing(self.connect()) as db:
            db.executescript("""
              PRAGMA journal_mode=WAL;
              CREATE TABLE IF NOT EXISTS scope(stream TEXT PRIMARY KEY,clock);
              CREATE TABLE IF NOT EXISTS switches(gen INTEGER PRIMARY KEY,stream,feature,minute,
                owner,at,utc,operator,proof,catchup_s,reason);
              CREATE TABLE IF NOT EXISTS accepted(feature TEXT PRIMARY KEY,gen,at,evidence);
              CREATE TABLE IF NOT EXISTS frozen(feature TEXT PRIMARY KEY,gen,why,at);
              CREATE TABLE IF NOT EXISTS checkpoints(name PRIMARY KEY,gen,value);
            """)
            if not db.execute("SELECT 1 FROM scope").fetchone():
                db.execute("INSERT INTO scope VALUES (?,?)",(stream,clock))
            check(db.execute("SELECT * FROM scope").fetchall()==[(stream,clock)],"scope mismatch")

    def connect(self):
        db = sqlite3.connect(self.path,timeout=8,isolation_level=None)
        db.execute("PRAGMA synchronous=FULL")
        return db

    @contextmanager
    def writing(self,expected):
        with closing(self.connect()) as db,db:
            db.execute("BEGIN IMMEDIATE")
            check(db.execute("SELECT coalesce(max(gen),0) FROM switches").fetchone()[0]==expected,
                  "stale generation")
            yield db

    def read(self,stream=None,minute=None,with_batch=False,with_catalog=False):
        with closing(self.connect()) as db:
            db.execute("BEGIN")
            owners = dict.fromkeys(STEPS,"v1")
            gen = 0
            for g,f,t,owner in db.execute("SELECT gen,feature,minute,owner FROM switches ORDER BY gen"):
                gen = g
                if (stream is None or stream==self.stream) and (minute is None or t<=minute):
                    owners[f] = owner
            scoped = stream is None or stream==self.stream
            result = gen,owners,dict(db.execute("SELECT feature,why FROM frozen")) if scoped else {}
            if with_batch:
                row = db.execute("SELECT value FROM checkpoints WHERE name='Batch-M08'").fetchone()
                result = (*result,json.loads(row[0])[owners["Batch-M08"]] if row and scoped else None)
            if with_catalog:
                row = db.execute("SELECT value FROM checkpoints WHERE name='G07'").fetchone()
                result = (*result,json.loads(row[0])[owners["G07"]] if row and scoped else None)
            return result

    def change(self,expected,feature,minute,target,left,right,reason):
        idx = STEPS.index(feature)
        check(target in ("v1","v2") and type(minute) is int and minute%GRIDS[idx]==0,"wrong boundary")
        with self.writing(expected) as db:
            last = db.execute("SELECT minute FROM switches ORDER BY gen DESC LIMIT 1").fetchone()
            check(not last or minute>=last[0],"time regression")
            current = db.execute("SELECT owner,proof FROM switches WHERE feature=? ORDER BY gen DESC LIMIT 1",
                                 (feature,)).fetchone()
            check(target!=("v1" if not current else current[0]),"already routed")
            if target=="v2":
                check(not db.execute("SELECT 1 FROM frozen").fetchone(),"frozen scope")
                for prior in STEPS[:idx]:
                    check(db.execute("SELECT 1 FROM accepted WHERE feature=?",(prior,)).fetchone(),
                          "previous stage still open")
                if feature=="G07":
                    evidence = db.execute("SELECT evidence FROM accepted WHERE feature='G06'").fetchone()[0]
                    known = json.loads(evidence)["ids"]
                    check(left.get("forecast_id")==known[-1] and set(left["ids"])==set(known),
                          "unregistered archive or missing historical ID")
            else:
                for later in STEPS[idx+1:]:
                    head = db.execute("SELECT owner FROM switches WHERE feature=? ORDER BY gen DESC LIMIT 1",
                                      (later,)).fetchone()
                    check(not head or head[0]=="v1","rollback dependencies first")
            catchup = validate(left,right)
            check(left["stream"]==self.stream and left["feature"]==feature and
                  left["from_minute"]==minute and left["watermark"]<minute,"wrong scope")
            check(not db.execute("SELECT 1 FROM frozen WHERE feature=?",(feature,)).fetchone(),"frozen scope")
            if current:
                prior = json.loads(current[1])
                check(all(left[k]==prior[k] for k in ("snapshot","checkpoint","release")),"changed version")
                check(left["watermark"]>=prior["watermark"] and
                      set(prior["ids"])<=set(left["ids"]),"lost release or watermark")
                for p,v in prior["partitions"].items():
                    check(left["partitions"][p]["next"]>=v["next"],"cursor regression")
            utc = datetime.fromtimestamp(minute*60,timezone.utc).isoformat()
            db.execute("INSERT INTO switches VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                       (expected+1,self.stream,feature,minute,target,time.time(),utc,
                        "P7 clone runner",json.dumps(left,sort_keys=True),catchup,reason))
            db.execute("DELETE FROM accepted WHERE feature=?",(feature,))
            db.execute("DELETE FROM frozen WHERE feature=?",(feature,))
            return expected+1

    def approve(self,gen,feature,evidence):
        with self.writing(gen) as db:
            head = db.execute("SELECT feature,owner,at,proof FROM switches WHERE gen=?",(gen,)).fetchone()
            check(head and head[:2]==(feature,"v2") and not db.execute("SELECT 1 FROM frozen").fetchone(),
                  "wrong active cut")
            check(evidence.get("errors")==0 and evidence.get("verified") is True,"validation incomplete")
            if feature=="W1":
                check(evidence["minutes"]>=60 and evidence["hour_boundary"],"missing hour")
            if feature=="G06":
                check(evidence["consecutive"]>=4 and evidence["history"],"missing forecast")
                if self.clock=="wall":
                    ids = evidence.get("ids",[])
                    check(len(set(ids))==len(ids)==evidence["consecutive"]+1 and
                          evidence.get("timing",{}).get("samples")==evidence["consecutive"],"forecast evidence")
            if feature=="G07":
                check(evidence["hive"] and evidence["retry"],"missing registration")
                if self.clock=="wall" or "catalog_sha" in evidence:
                    row = db.execute("SELECT value FROM checkpoints WHERE name='G07' AND gen=?",(gen-1,)).fetchone()
                    check(row,"missing catalog checkpoint")
                    verify_catalog(json.loads(row[0]),evidence,json.loads(head[3]))
            if feature=="Batch-M08":
                check(evidence["hours"]>=24 and evidence["midnight"] and evidence["late_recovered"],"missing day")
                expected = json.loads(head[3]).get("comparison_sha")
                if self.clock=="wall" or expected or "comparison_sha" in evidence:
                    check(expected and expected==evidence.get("comparison_sha"),"comparison drift")
                if self.clock=="wall":
                    timing = evidence.get("timing",{})
                    check(timing.get("hours")==evidence["hours"] and timing.get("control_sha") and
                          timing.get("control_rows",0)>0 and timing.get("control_scope")!=self.stream,
                          "missing independent day check")
            if feature in ("M03","G01","M07"):
                check(evidence["cycle"] and evidence["missing"]==0,"cycle incomplete")
                def checkpoint(name):
                    row = db.execute("SELECT value FROM checkpoints WHERE name=? AND gen=?",(name,gen)).fetchone()
                    check(row,"missing cycle checkpoint")
                    return json.loads(row[0])
                cut,raw = db.execute("SELECT minute,proof FROM switches WHERE gen=?",(gen,)).fetchone()
                proof = json.loads(raw)
                if feature=="M03":
                    doc = checkpoint("M03")
                    check(doc["effective"]==cut and doc["snapshot"]==evidence["snapshot"]==proof["snapshot"]
                          and proof["keys"]==evidence["sensors"],"snapshot activation")
                elif feature=="G01":
                    check(evidence["raw"]==proof["raw"],"Raw proof changed")
                    verify_ranges(proof["raw"],{p:checkpoint("G01-"+p) for p in ("0","1","2")},evidence["records"])
                else:
                    if self.clock=="wall" or "timers" in evidence:
                        verify_timers(evidence)
                    marks = {str(h):v for h,v in evidence["markers"].items()}
                    check(marks==checkpoint("M07") and set(marks)=={str(cut+60*i) for i in range(proof["keys"])}
                          and all(type(v) is int and v>0 for v in marks.values()),"invalid job markers")
            minimum = {"W1":3600,"G06":3600,"Batch-M08":86400}.get(feature,0)
            if self.clock=="wall" and minimum:
                check(time.time()-head[2]>=minimum and evidence.get("observed_s",0)>=minimum,"too early")
            db.execute("INSERT INTO accepted VALUES(?,?,?,?)",(feature,gen,time.time(),json.dumps(evidence)))

    def freeze(self,gen,feature,reason):
        with self.writing(gen) as db:
            check(feature in STEPS and bool(reason),"missing freeze scope")
            db.execute("INSERT OR REPLACE INTO frozen VALUES(?,?,?,?)",(feature,gen,reason,time.time()))

    def checkpoint(self,gen,name,doc):
        with self.writing(gen) as db:
            check(not db.execute("SELECT 1 FROM frozen WHERE feature=?",(name,)).fetchone(),"frozen")
            db.execute("INSERT OR REPLACE INTO checkpoints VALUES(?,?,?)",(name,gen,json.dumps(doc)))

    def export(self):
        with closing(self.connect()) as db:
            db.row_factory=sqlite3.Row
            db.execute("BEGIN")
            return {table:[dict(row) for row in db.execute("SELECT * FROM "+table)]
                    for table in ("switches","accepted","frozen","checkpoints")}
