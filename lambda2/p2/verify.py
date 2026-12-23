"""HTTP compatibility tests using the captured cut, the running V1 and all reader combinations."""
from contextlib import closing
from itertools import product
import json
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import urlopen

from M11 import realtime
from .common import OLD, STATE, URL, api, guard, passed, previous, require, ro, sha
from .serve import PORT, routes, CONFIG


def stable(data):
    for key in ("monitor","raw_preview"):
        data.pop(key,None)
    if data.get("forecast") and data["forecast"].get("release"):
        data["forecast"]["release"].pop("age_seconds",None)
    return data


def request(port,path):
    try:
        with urlopen(URL+str(port)+path,timeout=8) as response:
            return response.status,response.read()
    except HTTPError as exc:
        return exc.code,exc.read()


def difference(a,b,where=""):
    if a==b:
        return
    if isinstance(a,dict) and isinstance(b,dict) and a.keys()==b.keys():
        for k in a:
            difference(a[k],b[k],where+"."+k)
    elif isinstance(a,list) and isinstance(b,list) and len(a)==len(b):
        for i,(x,y) in enumerate(zip(a,b)):
            difference(x,y,where+"."+str(i))
    else:
        raise ValueError((where,str(a)[:140],str(b)[:140]))


def verify():
    guard()
    proof=previous("04-sync")
    cfg=CONFIG.read_bytes()
    with closing(ro(STATE/proof["reference"])) as ref:
        streams = [r[0] for r in ref.execute("SELECT DISTINCT stream FROM minute_batch")]
        releases = [tuple(r) for r in ref.execute("SELECT id,stream FROM forecast_alias")]
    html = request(PORT,"/")
    require(html==request(8767,"/") and html[0]==200,"Different M11 page")
    cases = ["/api/status?sensor=-1","/api/status?forecast_sensor=2147483648",
             "/api/status?forecast_id=malformed","/absent"]
    for case in cases:
        require(request(8767,case)==request(PORT,case) and request(PORT,case)[0] in (400,404),case)
    queries = ["","stream=missing&sensor=1001","forecast_id="+"f"*64,
               "stream="+OLD+"&sensor=1001&forecast_sensor=1001",
               "stream="+OLD+"&sensor=2147483647","forecast_stream=missing"]
    queries += [urlencode(dict(stream=s)) for s in streams]
    queries += [urlencode(dict(forecast_id=f,forecast_stream=s,forecast_sensor=1001)) for f,s in releases]
    def fetch(q):
        return stable(api(PORT,q))
    try:
        routes(["sqlite"]*3)
        expected = [fetch(q) for q in queries]
        require(all(d["forecast"]["release"]["id"]==f and len(d["forecast"]["network"])==12
                    for d,(f,_) in zip(expected[-len(releases):],releases)),"Historical release")
        sample = "stream="+OLD+"&sensor=1001&forecast_sensor=1001&forecast_stream="+OLD
        v1 = stable(api(8767,sample))
        v2 = fetch(sample)
        for d in (v1,v2):
            d["observed"].pop("streams")
            d["forecast"].pop("releases")
        difference(v1,v2,"V1")
        require(len(v2["comparisons"])==3 and all(c["state"]=="match" and c["delta"]==0
                for c in v2["comparisons"]),"Coverage mismatch")
        require(set(v2["observed"]["sensor"]["windows"])=={"5","15","30","60"},"Windows")
        count = 0
        for combo in product(("mysql","sqlite"),repeat=3):
            routes(combo)
            for q,want in zip(queries,expected):
                difference(want,fetch(q),str(combo)+" "+q)
                count+=1
            print(combo,"OK")
        routes(["mysql"]*3)
        live = api(PORT,"stream="+next(iter(proof["delta"]),OLD))
        require(not live["monitor"]["stale"] and len(live["monitor"]["partitions"])==24,"Missing M17")
        require(live["raw_preview"]["acknowledged"]==384,"Missing M13 preview")
        require(any(w["state"]!="published" for w in live["w3"]),"W3 not warming")
        require(live["observed"]["latest"]["time_madrid"],"No Madrid timestamp")
        # A bad config never silently directs a request to another store.
        CONFIG.write_text('{"observed":"bad"}')
        require(request(PORT,"/api/status")[0]==503,"Expected 503")
    finally:
        CONFIG.write_bytes(cfg)
    require(request(PORT,"/api/status")[0]==200,"Route recovery failed")
    passed("05-api",generation=proof["generation"],routes=8,queries=len(queries),checks=count,
           streams=len(streams),forecasts=len(releases),m08_matches=3,errors=[400,404,503],
           html_sha256=sha(html[1]),m17=24,preview=384,w3=len(live["w3"]))


if __name__=="__main__":
    verify()
