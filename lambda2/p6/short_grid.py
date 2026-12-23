"""Independent read-only verification of committed T06 forecasts across the two clocks."""
from contextlib import closing
from datetime import timedelta
from hashlib import sha256
import json
import math
import re
import struct
import sys
from M11.inputs import madrid_minute
from .common import OUT,STATE,STREAM,RUN,base,p4,require,owner,passed
from .review import lines,read
from .short import baseline


def dataset(name,mode,count,partial):
    path = STATE.parent/name/(mode+".sqlite")
    folder = OUT.parent/name
    require(path.resolve()==path and path.is_file() and folder.resolve()==folder,"Bad database path")
    events = [r for r in lines(folder/(mode+".jsonl")) if "fid" in r]
    if not partial:
        result = read(folder/"result.json")
        require(result["status"]=="PASS" and result["run"]==name and len(events)==count,"Incomplete run")
    else:
        events = events[:1]
    require(events,"No published forecasts")
    checks = {}
    with closing(base.ro(path)) as db:
        ids = [r[0] for r in db.execute("SELECT DISTINCT sid FROM observed_total WHERE sid>=0 ORDER BY sid")]
        require(len(ids)==4439,"Missing sensors")
        for i,r in enumerate(events):
            require(r["i"]==179+15*i and not (OUT/"stop").exists(),"Unexpected publication")
            fid = r["fid"]
            doc = json.loads(db.execute("SELECT summary FROM forecast_release WHERE id=?",(fid,)).fetchone()[0])
            require(doc["id"]==fid and doc["checkpoint_sha256"]==p4.CHECKPOINT
                    and doc["stream_id"]==STREAM and doc["rows"]==53268, "Forecast identity")
            origin = madrid_minute(doc["origin_madrid"])
            if i:
                require(origin==prior+timedelta(minutes=15),"Forecast cadence")
            prior = origin
            network = list(db.execute("SELECT horizon,target,sensors FROM forecast_horizon WHERE id=? "
                                      "ORDER BY horizon",(fid,)))
            require(len(network)==12 and all(h==15*j and n==4439 and madrid_minute(t)==origin+timedelta(minutes=h)
                    for j,(h,t,n) in enumerate(network,1)), "Target grid")
            points = db.execute("SELECT sid,horizon,target,flow,occupancy FROM forecast_point "
                                "WHERE id=? ORDER BY sid,horizon",(fid,))
            digest = sha256()
            n = 0
            for sid,h,t,flow,occ in points:
                require(n<53268 and sid==ids[n//12] and (h,t)==tuple(network[n%12][:2]) and
                        math.isfinite(flow) and math.isfinite(occ),"Invalid point")
                digest.update(struct.pack(">qidd",sid,h,flow,occ))
                n += 1
            require(n==53268,"Missing points")
            checks[str(r["t"])] = dict(id=fid,sha=digest.hexdigest(),origin=origin.isoformat(),
                                      w2=r["w2"],points=n)
    return checks


def run(day,hour,partial):
    require(re.fullmatch("p6sg[0-9]{1,4}",RUN) and re.fullmatch("p6sa[0-9]{1,4}",day)
            and re.fullmatch("p6sb[0-9]{1,4}",hour) and not (OUT/"grid.json").exists(),"Dedicated trial")
    initial = baseline()
    for name in (day,hour):
        require(read(OUT.parent/name/"before.json")==initial,"Wrong trial pair")
    a = dataset(day,"day",85,partial)
    b = dataset(hour,"hour",4,partial)
    for t,right in b.items():
        require(all(a[t][k]==right[k] for k in ("origin","sha","points","w2")),"Different forecast content")
    require(baseline()==initial,"Services changed")
    passed("grid",partial=partial,day=day,hour=hour,day_points=len(a)*53268,
           matched_points=len(b)*53268,day_grid=a,hour_grid=b,promote=False)


if __name__=="__main__":
    require(len(sys.argv)==4 and sys.argv[3] in ("first","final"),"DAY HOUR first|final")
    with owner("short-grid"):
        run(sys.argv[1],sys.argv[2],sys.argv[3]=="first")
