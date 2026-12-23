"""Independently check actual publication times and raw event evidence before each timed step."""
from pathlib import Path
import json
import math


def check(ok,msg):
    if not ok:
        raise ValueError(msg)


def records(path):
    with path.open("rb") as fp:
        return [json.loads(line) for line in fp if line.endswith(b"\n")]


def cadence(samples,start,period,expected,*,initial,complete=True):
    check(len(samples)<=expected and (not complete or len(samples)==expected),"Sample count")
    delays = []
    for i,s in enumerate(samples):
        delay = s["at"]-start-(i+initial)*period
        check(math.isfinite(delay) and -.01<=delay<40,"Missing, early or late publication")
        delays.append(delay)
    return dict(samples=len(samples),target=expected,max_delay_s=max(delays,default=None))


def w1(out,reference,complete=True):
    log = records(out/"w1.jsonl")[:120]
    check(60<=len(log)<=120 and len(reference)>=120,"Preparation missing")
    first = reference[0]["t"]
    for i,(sample,ref) in enumerate(zip(log,reference)):
        check(sample["i"]==i and sample["t"]==ref["t"]==first+i and sample["keys"]==4439
              and sample["sha"]==ref["sha"] and sample["positions"]==ref["positions"],"W1 drift")
    cut = records(out/"switches.jsonl")[0]
    check(cut["feature"]=="W1" and cut["generation"]==1 and cut["cut"]==first+60 and
          cut["proof"]["release"]==out.name and cut["proof"]["watermark"]==first+59,"W1 switch")
    result = cadence(log[60:],cut["at"],60,60,initial=0,complete=complete)
    if complete:
        doc = json.loads((out/"02-w1.json").read_bytes())
        check(doc["clock"]=="wall" and doc["run"]==out.name and doc["status"]=="PASS" and
              doc["errors"]==0 and doc["observed_s"]>=3600 and doc["at"]>=cut["at"]+3600 and
              doc["end"]==first+120 and doc["positions"]==reference[119]["positions"],"Missing W1 proof")
        report = records(out/"http.jsonl")[0]
        check(not report["errors"] and report["count"]==doc["requests"] and report["max_gap_s"]<40
              and report["last"][0][:2]==[1,120],"Interrupted HTTP")
        result.update(http=report["count"],p95_ms=report["p95_ms"],max_gap_s=report["max_gap_s"])
    return result


def forecasts(log,start,cut,ids):
    check(len(ids)==len(set(ids))==5,"Historical and new IDs required")
    result = cadence(log,start,900,4,initial=1)
    for i,row in enumerate(log):
        check(row["t"]==cut+15*i and row["fid"]==ids[i+1] and row["rows"]==53268 and
              not row.get("rechecked"),"Missing or repeated forecast")
    return result


def day(log,start,cut):
    # The deliberately delayed hour is verified together with the next publication.
    check(len(log)==23,"Missing hourly publication")
    expected = [i for i in range(24) if i!=7]
    delays = []
    for i,row in zip(expected,log):
        check(row["h"]==cut+60*i and row["through"]==i+1,"Batch watermark")
        delay = row["at"]-start-3600*(i+1)
        check(0<=delay<40,"Late Batch publication")
        delays.append(delay)
    return dict(max_delay_s=max(delays),hours=24,publications=len(log),late_index=7)


def handoffs(records,complete=False):
    from .ledger import STEPS
    # W1 may have started before the additional monitor log was enabled.
    first = 1 if records and records[0]["generation"]==1 else 2
    check([r["generation"] for r in records]==list(range(first,first+len(records))) and
          first+len(records)<=8 and (not complete or first+len(records)==8),"Missing handoff")
    prior = {}
    for record in records:
        check(record["feature"]==STEPS[record["generation"]-1] and record["decision"]=="continue"
              and set(record["positions"])=={"8767","18767"},"Wrong handoff")
        now = {}
        for port,n in (("8767",21),("18767",24)):
            rows = record["positions"][port]
            check(len(rows)==n,"Partition count")
            for branch,p,offset,end,lag in rows:
                key = port,branch,p
                check(key not in now and type(offset) is int and offset==end and lag==0
                      and offset>=prior.get(key,0),"Unsafe cursor")
                now[key] = offset
        check(not prior or now.keys()==prior.keys(),"Partition set changed")
        prior = now
    return dict(generations=[r["generation"] for r in records],partitions=len(prior))
