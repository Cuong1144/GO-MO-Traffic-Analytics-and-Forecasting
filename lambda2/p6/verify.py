"""T05 contract on V1, V2 and the pinned generation."""
from contextlib import closing
import json
from urllib.parse import urlencode
from lambda2.p2.verify import stable,difference
from .common import STREAM,p4,base,require,owner,passed,digest
from .proxy import PORT,fetch,handler,serve,Route

QUERY = "/api/status?stream="+STREAM+"&sensor=1001&forecast_sensor=1001&forecast_stream="+STREAM


def status(port,path=QUERY):
    code,_,body,gen = fetch(port,path)
    require(code==200,(path,code))
    return json.loads(body)


def proof():
    a,b = status(8767),status(18767)
    for data in (a,b):
        data["observed"].pop("streams")
        data["forecast"].pop("releases")
    difference(stable(a),stable(b),"M11")
    return digest(json.dumps(a,sort_keys=True).encode())


def run():
    route = Route()
    with closing(base.ro(p4.p3.REF)) as db:
        releases = [tuple(r) for r in db.execute("SELECT id,stream FROM forecast_alias")]
        streams = [r[0] for r in db.execute("SELECT DISTINCT stream FROM minute_batch")]
    with serve(PORT,handler(route)):
        html = fetch(PORT,"/")
        require(html[:3]==fetch(18767,"/")[:3] and html[0]==200,"HTML drift")
        shared = proof()
        for path,code in [("/api/status?forecast_id=invalid",400),("/api/status?sensor=-1",400),
                          ("/api/status?forecast_sensor=2147483648",400),("/absent",404)]:
            require(all(fetch(p,path)[0]==code for p in (8767,18767,PORT)),"Invalid request")
        monitors = {}
        for port,n in [(8767,21),(18767,24)]:
            d = status(port,"/api/status")
            mon = d["monitor"]
            require(not mon["stale"] and len(mon["partitions"])==n,"M17 not ready")
            monitors[port]=dict(positions=n,alerts=mon["alerts"])
        require(not any(x["alerts"] for x in monitors.values()),"M17 alerts "+str(monitors))
        require(d["raw_preview"]["acknowledged"]==384 and any(w["state"]!="published" for w in d["w3"]),"M13/W3")
        for stream in streams:
            require(status(18767,"/api/status?"+urlencode(dict(stream=stream)))["observed"]["stream"]==stream,stream)
        for fid,stream in releases:
            q = urlencode(dict(forecast_id=fid,forecast_stream=stream,forecast_sensor=1001))
            f = status(18767,"/api/status?"+q)["forecast"]
            require(f["release"]["id"]==fid and len(f["network"])==12,"History")
        require(not status(18767,"/api/status?forecast_id="+"0"*64)["forecast"]["release"],"Unknown ID")
        passed("01-api",streams=len(streams),forecasts=len(releases),monitors=monitors,
               html=digest(html[2]),shared=shared,preview=384,errors=[400,404],w3=len(d["w3"]))


if __name__=="__main__":
    with owner("gateway"):
        run()
