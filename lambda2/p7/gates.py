from contextlib import closing
from datetime import datetime,timezone
import json
import shutil
import time
from .common import (STATE,OUT,CLOCK,LOG,RUN,STREAM,START,ROWS,CAT,p4,read,previous,
                     save,passed,event,safety,require,digest,encoded)
from .ledger import Ledger,validate

def ledger():
    return Ledger(LOG,STREAM,CLOCK)


def proof(feature,t,watermark,version,count,ids,positions,reference,**extra):
    # The source is pinned, so age and backlog of unread live Kafka messages do not apply.
    # Bound the rehearsal replay by the slowest measured full minute and the peak per partition.
    elapsed = previous("01-prepare")["worst_s"]
    parts = {}
    for p in ("0","1","2"):
        sizes = [r["positions"][p]-(ROWS[i-1]["positions"][p] if i else 0) for i,r in enumerate(ROWS)]
        n = positions[p]
        parts[p] = dict(begin=0,next=n,end=n,service=min(sizes)/elapsed,arrival=max(sizes)/60,
                        age=0,reserve=90,ttl=86400,limit=1536*1024**2,bytes=0)
    return dict(feature=feature,stream=STREAM,watermark=watermark,from_minute=t,
                digest=version,keys=count,release=RUN,reference=reference,
                snapshot=CAT["id"],checkpoint=p4.CHECKPOINT,partitions=parts,ids=sorted(ids),
                pending=0,open=[],faults=[],source="immutable replay",free_bytes=shutil.disk_usage(STATE).free,
                **extra)


def paired(feature,t,watermark,left,right,keys,ids,positions,reference,**extra):
    a = proof(feature,t,watermark,digest(encoded(left)),keys,ids,positions,reference,**extra)
    b = dict(a,digest=digest(encoded(right)))
    validate(a,b)
    return a,b


def switch(book,feature,t,pair):
    safety()
    gen,owners,_ = book.read()
    require(owners[feature]=="v1","Already moved")
    if CLOCK=="wall":
        from .common import services,stable_services
        baseline = previous("00-preflight")
        stable_services(baseline,services())
    a,b = pair
    require(a["from_minute"]==t,"Wrong time")
    # An independent fork uses the exact same durable cut but can never update the real trial pointer.
    copy = Ledger(STATE/("rollback-"+feature+".sqlite"),STREAM,CLOCK)
    with closing(book.connect()) as src,closing(copy.connect()) as dest:
        src.backup(dest)
    trial = copy.change(gen,feature,t,"v2",a,b,"precheck")
    try:
        copy.change(trial,feature,t,"v1",b,dict(a,watermark=a["watermark"]-1),"behind")
    except ValueError:
        pass
    else:
        raise ValueError("Accepted stale fallback")
    copy.change(trial,feature,t,"v1",b,a,"fallback")
    require(copy.read()[1]==owners,"Rollback failed")
    gen = book.change(gen,feature,t,"v2",a,b,"isolated pilot")
    after = book.read()[1]
    require([k for k in after if owners[k]!=after[k]]==[feature],"Scope leaked")
    require(book.read("unrelated")[1][feature]=="v1" and book.read(minute=t-1)[1][feature]=="v1",
            "Changed history")
    event("switches",feature=feature,generation=gen,cut=t,proof=a,rollback=True)
    save("ledger",**book.export())
    return gen


def approve(book,gen,feature,stage,**data):
    evidence = dict(errors=0,verified=True,**data)
    if CLOCK=="wall":
        from .common import base,services,stable_services
        stable_services(previous("00-preflight"),services())
        brokers = {}
        for port,count in ((8767,21),(18767,24)):
            m = base.api(port,"stream="+STREAM)["monitor"]
            positions = sorted((p["branch"],p["partition"],p["committed"],p["end"],p["lag"])
                               for p in m["partitions"])
            require(not m["stale"] and not m["alerts"] and len(positions)==count and
                    len({(branch,p) for branch,p,*_ in positions})==count and
                    all(offset==end and lag==0 for _,_,offset,end,lag in positions),"Unsafe partition state")
            brokers[str(port)] = positions
        event("handoff-checks",feature=feature,generation=gen,positions=brokers,decision="continue",
              source="shared read-only monitors",replay_positions=data.get("positions"))
    book.approve(gen,feature,evidence)
    save("ledger",**book.export())
    passed(stage,feature=feature,generation=gen,**evidence)


def pace(start,offset,ping):
    if CLOCK!="wall":
        return
    while True:
        now = time.time()
        remaining = start+offset-now
        if remaining<=0:
            require(remaining>=-40,"Missed wall deadline")
            return
        safety()
        ping()
        time.sleep(min(10,remaining))
        require(0<=time.time()-now<40,"Host suspend or clock change")
