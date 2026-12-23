"""Interleave real GETs and time the same frozen renderer against each reader."""
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import time
import sys
from unittest.mock import patch
import numpy as np
from lambda2.p2 import serve
from .common import base,p4,STREAM,owner,previous,passed,require
from .verify import status,QUERY,proof


def stats(values):
    return dict(n=len(values),p50=float(np.median(values)),p95=float(np.percentile(values,95)),
                p99=float(np.percentile(values,99)))


def run():
    previous("04-bench")
    samples = defaultdict(list)
    def query(p):
        start = time.perf_counter()
        r = status(p,QUERY)
        require(not r["monitor"]["stale"] and not r["monitor"]["alerts"],"Unhealthy backend")
        return (time.perf_counter()-start)*1000
    with ThreadPoolExecutor(4) as pool:
        for level in (1,2):
            for i in range(60):
                ports = (8767,18767) if i%2 else (18767,8767)
                for p in ports:
                    samples[str(p)+"/"+str(level)].extend(pool.map(query,[p]*level))
                time.sleep(.05)
    password = (base.STATE/"read.secret").read_text()
    for i in range(32):
        for name in ("mysql","sqlite"):
            start = time.perf_counter()
            result = serve.render(dict.fromkeys(serve.FEATURES,name),p4.p3.REF,password,
                                  p4.p3.reference["generation"],STREAM,1001,1001,None,STREAM)
            samples[name].append((time.perf_counter()-start)*1000)
            require(result["forecast"]["release"]["id"]==previous("02-routing")["ids"][0],"Forecast changed")
    require(proof()==previous("01-api")["shared"],"Different API result")
    results = {k:stats(v) for k,v in samples.items()}
    slower = [n for n in ("1","2") if results["18767/"+n]["p95"]>results["8767/"+n]["p99"]]
    passed("05-profile",milliseconds=results,above_v1_p99=slower,authority="V1")


def explain():
    """Instrument the isolated reader in this process only, never either server."""
    timings = defaultdict(list)
    connect = serve.connect
    execute = serve.Reader.execute
    def measured_connect(*args,**kw):
        t = time.perf_counter()
        conn = connect(*args,**kw)
        timings["connect"].append((time.perf_counter()-t)*1000)
        return conn
    def measured(self,sql,values=()):
        start = time.perf_counter()
        result = execute(self,sql,values)
        timings[" ".join(sql.split())].append((time.perf_counter()-start)*1000)
        return result
    password = (base.STATE/"read.secret").read_text()
    with patch.object(serve,"connect",measured_connect),patch.object(serve.Reader,"execute",measured):
        for _ in range(32):
            serve.render(dict.fromkeys(serve.FEATURES,"mysql"),p4.p3.REF,password,
                         p4.p3.reference["generation"],STREAM,1001,1001,None,STREAM)
    ranked = sorted(timings,key=lambda k:sum(timings[k]),reverse=True)
    passed("05-queries",calls=sum(map(len,timings.values()))//32,
           per_request_ms=sum(sum(v) for v in timings.values())/32,
           queries=[dict(query=k,**stats(timings[k])) for k in ranked])


if __name__=="__main__":
    with owner("profile"):
        if sys.argv[1:]==["explain"]:
            explain()
        else:
            run()
