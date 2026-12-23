"""Check the sealed P7a rehearsal after a clone restart without changing its ledger."""
from contextlib import closing
import json
from .common import (CLOCK,RUN,STREAM,LOG,BASE,STATE,base,require,previous,read,services,
                     safety,passed,digest,encoded)
from .verify import replicas


def latest(trial):
    with (BASE/trial/"resources.jsonl").open("rb") as f:
        rows = [json.loads(line) for line in f if line.endswith(b"\n")]
    return next(row for row in reversed(rows) if "monitors" in row)


def positions(row):
    return sorted((port,*p) for port,m in row["monitors"].items() for p in m["positions"])


if __name__=="__main__":
    require(RUN=="p7a" and CLOCK=="replay","Readback only for p7a")
    previous("09-rehearsal")
    safety()
    before = services()
    require(before["trial"]=="p6e","Recovered clone required")
    old = read(BASE/"p6c/before.json")
    new = read(BASE/"p6e/before.json")
    require(all(old[k]==new[k] for k in ("minute","network","forecast","offsets")),"V1 drift")
    a,b = (positions(latest(run)) for run in ("p6c","p6e"))
    require(a==b and len(a)==45 and all(p[-1]==0 for p in b),"V1/V2 offsets changed")
    previous_ledger = read(BASE/"p7a/ledger.json")
    with closing(base.ro(LOG)) as db:
        require(db.execute("PRAGMA quick_check").fetchone()[0]=="ok","Ledger damage")
        entries = [tuple(r) for r in db.execute("SELECT gen,stream,feature,owner FROM switches ORDER BY gen")]
        require(entries==[(s["gen"],STREAM,s["feature"],"v2") for s in previous_ledger["switches"]]
                and len(entries)==7 and db.execute("SELECT count(*) FROM accepted").fetchone()[0]==7,
                "Ledger changed")
    data = replicas()
    require(services()==before,"Service changed during readback")
    passed("10-recovery",trial=before["trial"],services=len(before["v1"]),positions=b,
           previous_minutes=len((BASE/"p6c/live.jsonl").read_bytes().splitlines()),
           retained_w1=len(data["W1"]),forecasts=len(data["G06"]),markers=len(data["M07"]),
           raw=sum(r["next"]-r["first"] for r in data["G01"].values()),digest=digest(encoded(data)),
           promote=False)
