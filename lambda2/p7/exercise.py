"""Step 1. A real SQLite/MySQL pair, a single cohort, and identical W1 source keys."""
from contextlib import closing
import json
import time
from M11 import store
from .common import (V1,V2,SOURCE,STATE,OUT,LOG,STREAM,ROWS,START,CLOCK,base,require,previous,
                     passed,save,event,owner,safety,read,digest,encoded)
from . import gates,serving
from .dashboard import Dashboard


def minutes(n):
    start = time.time()
    book = gates.ledger()
    previous("01-prepare")
    old = previous("01-prepare")["old"]
    with closing(base.ro(SOURCE)) as source,closing(store.connect(V1)) as a,closing(store.connect(V2)) as b, \
         closing(serving.connect("write")) as sql,Dashboard(book).opened() as view:
        size = a.execute("SELECT count(*) FROM minute_batch").fetchone()[0]
        require(size==b.execute("SELECT count(*) FROM minute_batch").fetchone()[0]==60,"Fresh 60m cut required")
        require(view.probe(old,True)[0]["observed"]=="v1","Not V1")
        def cut(db):
            return dict(minutes=list(map(tuple,db.execute("SELECT event,checksum FROM minute_batch ORDER BY revision"))),
                        daily=list(map(tuple,db.execute("SELECT * FROM observed_total ORDER BY day,sid"))))
        pair = gates.paired("W1",START+60,START+59,cut(a),cut(b),60*4439,[old],ROWS[59]["positions"],
                            "P6 W1 outbox + SQLite observations")
        history = serving.restore_window(source,60)
        if CLOCK=="wall":
            gates.pace(time.time(),60-time.time()%60,view.checked)
        gen = gates.switch(book,"W1",START+60,pair)
        start = time.time()
        require(view.probe(old,True)[0]["observed"]=="v2","Wrong reader")
        for i in range(60,n):
            safety()
            gates.pace(start,(i-60)*60,view.checked)
            seconds = serving.advance(source,a,b,sql,i,history)
            route,seen = view.probe(old,True)
            require(seen==i+1 and (route["observed"],route["forecast"])==("v2","v1") and
                    route["generation"]==gen and not view.errors,"Mixed generation")
            save("progress",feature="W1",minutes=i+1-60,required=60,utc=START+i,seconds=seconds,
                 http=len(view.samples),errors=view.errors,started=start)
        gates.pace(start,(n-60)*60,view.checked)
        require(cut(a)==cut(b),"Standby lag")
        require(view.probe(old,True)[1]==n,"Latest")
        elapsed = time.time()-start
        require(not view.errors,"Probe errors")
    end = START+n
    require(end//60>(START+60)//60 and n>=120,"Hour")
    gates.approve(book,gen,"W1","02-w1",minutes=n-60,keys=(n-60)*4439,hour_boundary=True,
                  observed_s=elapsed,end=end,requests=len(view.samples),old=old,head=n,positions=ROWS[n-1]["positions"])


if __name__=="__main__":
    with owner():
        minutes(120)
