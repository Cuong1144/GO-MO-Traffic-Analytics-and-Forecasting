"""Private cohort endpoint. Pin one route generation across every part of a response."""
from contextlib import closing,contextmanager
import json
import threading
import time
from M11 import realtime
from lambda2.p2 import serve as api
from lambda2.p2.verify import stable,difference
from lambda2.p6.candidate import Snapshot
from lambda2.p6.proxy import fetch,serve
from .common import V1,V2,PORT,STREAM,ROWS,require,event,digest,encoded
from . import serving

QUERY = "/api/status?stream="+STREAM+"&sensor=1001&forecast_sensor=1001&forecast_stream="+STREAM


class Dashboard:
    def __init__(self,book):
        self.book = book
        self.cache = Snapshot()
        self.cache.db = serving.connect("read")
        self.cache.connections = 1
        with self.cache.db.cursor() as c:
            c.execute("SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        self.samples = []
        self.errors = []
        self.done = threading.Event()
        self.last_sample = time.time()
        self.gap = 0.
        self.comparison_sha = None

    def mysql(self,*args):
        # Do not reconnect using the default P2 credentials after a private read failure.
        require(self.cache.db is not None and self.cache.db.open,"Private reader unavailable")
        return self.cache(dict.fromkeys(api.FEATURES,"mysql"),None,None,0,*args)

    def render(self,cfg,reference,password,gen,*args):
        stream,sensor,forecast_sensor,fid,fc_stream = args
        generation,owners,frozen,batch,catalog = self.book.read(stream or STREAM,with_batch=True,with_catalog=True)
        observed = owners["W1"]
        forecast = owners["G06"] if (fc_stream or STREAM)==STREAM else "v1"
        comparison = owners["Batch-M08"]
        needed = {observed,forecast,comparison}
        sources = {}
        if "v1" in needed:
            sources["v1"] = realtime.status(V1,*args)
        if "v2" in needed:
            sources["v2"] = self.mysql(*args)
        result = dict(sources[forecast],observed=sources[observed]["observed"],
                      comparisons=sources[comparison]["comparisons"])
        release = (result.get("forecast") or {}).get("release") or {}
        ref = (catalog or {}).get(release.get("id")) if (fc_stream or STREAM)==STREAM else None
        result["p7"] = dict(generation=generation,observed=observed,forecast=forecast,
                            comparisons=comparison,frozen=frozen,batch=batch,catalog=owners["G07"],archive=ref)
        return result

    def probe(self,fid=None,full=False,expected_latest=None):
        path = QUERY+("&forecast_id="+fid if fid else "")
        begin = time.monotonic()
        code,_,data,_ = fetch(PORT,path)
        require(code==200,"Pilot HTTP "+str(code))
        value = json.loads(data)
        require(not value["monitor"]["stale"] and not value["monitor"]["alerts"],"M17")
        routing = value.pop("p7")
        routing["comparison_sha"] = digest(encoded(value["comparisons"]))
        if self.comparison_sha is not None:
            require(routing["comparison_sha"]==self.comparison_sha,"M08 comparison changed")
        obs = value["observed"]
        release = value["forecast"]["release"]
        require(release and (not fid or release["id"]==fid) and len(value["forecast"]["network"])==12,"Missing ID")
        if expected_latest:
            require(fid is None and release["id"]==expected_latest,"Unexpected latest forecast")
        n = obs["revision"]
        require(obs["latest"]["checksum"]==ROWS[n-1]["sha"],"Wrong minute")
        if full:
            args = (STREAM,1001,1001,fid,STREAM)
            a = realtime.status(V1,*args)
            b = realtime.status(V2,*args)
            sql = self.mysql(*args)
            difference(stable(b),stable(sql),"MySQL")
            routed = b if routing["forecast"]=="v2" else a
            for key in ("published_utc","published_at"):
                require(value["forecast"]["release"][key]==routed["forecast"]["release"][key],"Release clock")
            for doc in (a,b,value):
                doc["observed"]["latest"].pop("published_utc")
                # The two standbys commit independently. Compare the shared release and ready time.
                doc["forecast"]["release"].pop("published_utc",None)
                doc["forecast"]["release"].pop("published_at",None)
            difference(stable(a),stable(b),"V1/V2")
            difference(a,stable(value),"M11")
        self.samples.append((routing["generation"],n,release["id"],(time.monotonic()-begin)*1000))
        return routing,n

    def watch(self):
        while not self.done.wait(5 if self.book.clock=="wall" else .5):
            try:
                self.probe()
                now = time.time()
                self.gap = max(self.gap,now-self.last_sample)
                if self.book.clock=="wall":
                    require(0<=now-self.last_sample<40,"HTTP observation interrupted")
                self.last_sample = now
            except Exception as exc:
                self.errors.append(str(exc))
                return

    def checked(self):
        require(not self.errors,self.errors)
        self.probe()

    @contextmanager
    def opened(self):
        class Endpoint(api.handler(V1,None,0,renderer=self.render)):
            def log_message(self,*args):
                pass
        with serve(PORT,Endpoint):
            worker = threading.Thread(target=self.watch,daemon=True)
            worker.start()
            try:
                yield self
            finally:
                self.done.set()
                worker.join(12)
                self.cache.close()
                elapsed = sorted(row[3] for row in self.samples)
                event("http",count=len(self.samples),errors=self.errors,first=self.samples[:1],last=self.samples[-1:],
                      max_gap_s=self.gap,p95_ms=elapsed[int((len(elapsed)-1)*.95)] if elapsed else None,
                      worst_ms=max(elapsed,default=None))
        require(not worker.is_alive() and not self.errors,self.errors)
