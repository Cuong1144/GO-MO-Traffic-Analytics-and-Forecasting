"""P7 additional 24 h batch qualification. Independent historical stream, no writes to P7d."""
import csv
from collections import Counter,defaultdict
from datetime import date,datetime
from decimal import Decimal
import json
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pyarrow.orc as orc
from M05.clean import hive
from M06.shared import TEZ_SMALL
from M08.shared_checks import verify_pig
from M09.common import MADRID,wall
from M16.raw import store
from lambda2.p2 import catalog
from .common import (RUN,STATE,ROOT,OUT,BASE,NAME,CAT,base,encoded,read,owner,digest,passed,save,
                     require,safety,services)
from .day_grid import METRICS,normalize,compare_grid,hours
from .extract import DAY,HEADER

HOURS = list(hours(date.fromisoformat(DAY),MADRID))
DETAIL = ("traffic_variation","traffic_levels","anomalies","sensor_groups","congestion")
SCOPE = "history_p7day"
STAMPS = {datetime.fromtimestamp(t*60,MADRID).strftime("%Y-%m-%d %H:%M:%S"):t
          for h in HOURS for t in range(h,h+60,15)}


def rows(path,limits):
    with path.open(encoding="ascii",newline="") as fp:
        require(next(fp).strip()==HEADER.decode(),"Header")
        for row in csv.reader(fp,strict=True):
            sid,stamp,rate,occ,speed,error,bits = normalize(row)
            require(stamp in STAMPS,"CSV time drift")
            yield (SCOPE,sid,STAMPS[stamp],stamp,rate,occ,speed,limits.get(sid),error,bits,sid in limits,None,None)


def stage(path,limits,count):
    schema = pa.schema([(k,typ) for k,typ in zip(
        "scope_id sensor_id t stamp flow occ speed lim err bits matched model_rate model_occ".split(),
        [pa.string(),pa.int32(),pa.int64(),pa.string(),pa.int32(),pa.int32(),pa.int32(),pa.int32(),
         pa.string(),pa.string(),pa.bool_(),pa.decimal128(18,6),pa.decimal128(18,6)],strict=True)])
    buf = pa.BufferOutputStream()
    masks = defaultdict(int)
    data = []
    def flush(writer):
        writer.write(pa.Table.from_arrays([pa.array(v,type=f.type) for f,v in zip(schema,zip(*data))],schema=schema))
        data.clear()
    with orc.ORCWriter(buf,compression="snappy") as writer:
        for row in rows(path,limits):
            sid,t = row[1:3]
            bit = 1<<((t-HOURS[0])//15)
            require(not masks[sid]&bit,"Duplicate CSV key")
            masks[sid] |= bit
            data.append(row)
            if len(data)==16384:
                safety()
                flush(writer)
        if data:
            flush(writer)
    require(count==sum(mask.bit_count() for mask in masks.values()),"CSV row count")
    require(set(masks.values())=={(1<<(4*len(HOURS)))-1},"Missing quarter in source")
    payload = buf.getvalue().to_pybytes()
    tag = digest(payload)
    target = ROOT+"/history/"+tag+"/input/part.orc"
    store(target,payload)
    require(base.get(target)==payload,"HDFS ORC changed")
    return tag,set(masks)


def execute(tag):
    sql = (Path(__file__).parent.parent/"p5/reports.hql").read_text()
    key = digest(encoded([tag,digest(sql.encode()),CAT["id"]]))
    cached = STATE/(key+".tsv")
    receipt = STATE/(key+".sha")
    if not cached.exists():
        suffix = "r"+uuid4().hex
        prefix = NAME+"."+suffix
        parent = ROOT+"/history/"+tag
        statement = TEZ_SMALL+"CREATE DATABASE IF NOT EXISTS "+NAME+";\n"+sql.format(
            src=prefix+"_src",dst=prefix+"_samples",path=parent).replace(
            "LOCATION '"+parent+"/samples'","LOCATION '"+parent+"/"+suffix+"/samples'")
        (STATE/(suffix+".hql")).write_text(statement)
        safety()
        result = hive(statement).encode()
        receipt.write_text(digest(result))
        cached.write_bytes(result)
    require(digest(cached.read_bytes())==receipt.read_text(),"Hive result changed")
    return cached,receipt.read_text()


def compare(path,limits,cached):
    # Keep one sensor's entire timeline in a single shard, including changes across an hour.
    from contextlib import ExitStack
    from tempfile import TemporaryDirectory
    expected,actual = {},{}
    counts = Counter()
    def split(key):
        return int(key)%32
    with TemporaryDirectory(dir=STATE) as temp:
        with ExitStack() as handles:
            files = [handles.enter_context(open(f"{temp}/{i}.txt","w")) for i in range(32)]
            with cached.open() as result:
                for line in result:
                    name,scope,*cols = line.rstrip("\n").split("\t")
                    require(scope==SCOPE and name in (*DETAIL,"coverage"),"Output scope")
                    counts[name]+=1
                    if name=="coverage":
                        period,metric,*values = cols
                        hour = "DAY" if period=="DAY" else int(period)*60
                        entry = actual.setdefault(hour,{})
                        require(metric not in entry,"Duplicate Hive metric")
                        entry[metric] = [None if val=="NULL" else Decimal(val) for val in values]
                    else:
                        files[split(cols[0])].write(line.rstrip("\n")+"\n")
            for row in rows(path,limits):
                files[split(row[1])].write("input\t"+json.dumps(row)+"\n")
        for i in range(32):
            safety()
            tables = {name:[] for name in DETAIL}
            points = {}
            with open(f"{temp}/{i}.txt") as part:
                for line in part:
                    if not line.startswith("input\t"):
                        name,scope,*values = ["" if s=="NULL" else s for s in line.rstrip("\n").split("\t")]
                        if name=="congestion":
                            values[2] = wall(datetime.fromtimestamp(int(values[2])*60,MADRID).replace(tzinfo=None))
                        tables[name].append(values)
                        continue
                    _,sid,t,stamp,flow,occ,speed,limit,err,bits,matched,_,_ = json.loads(line.split("\t",1)[1])
                    raw = [flow,occ,speed]
                    values,origins = [],[]
                    for j,k in enumerate(METRICS):
                        v = None if err=="S" else raw[j]
                        origin = ("missing" if v is None else "source_interpolated"
                                  if bits and len(bits)==3 and bits[j]=="1" else "original")
                        values.append(None if v is None else Decimal(v))
                        origins.append(origin)
                        for h in (t//60*60,"DAY"):
                            c = expected.setdefault(h,{}).setdefault(k,[0,0,0,0,0,None,None])
                            c[0]+=1
                            c[{"original":1,"source_interpolated":2,"missing":4}[origin]]+=1
                            if v is not None:
                                c[5] = (c[5] or 0)+v
                                c[6] = 0
                    points[str(sid),stamp] = tuple(values),tuple(origins),[*raw,err,bits,str(matched),None,None,None,None,None,limit]
            verify_pig(tables,points)
    require(set(expected)==set(HOURS+["DAY"]),"Incomplete day")
    compare_grid(actual,expected)
    return expected,actual,counts


def run():
    require(RUN=="p7day" and len(HOURS)==24,"Dedicated run only")
    status = services()
    src = read(OUT/"source.json")
    path = OUT/"day.csv"
    require(src["day"]==DAY and src["sha"]==digest(path.read_bytes()),"CSV drift")
    snap = catalog.read(CAT["id"])
    limits = {int(k):int(r[10]) if r[10] and int(r[10])>0 else None for k,r in snap["rows"].items()}
    tag,sensors = stage(path,limits,src["rows"])
    axis = set(read(BASE/"p4/model.json")["sensor_ids"])
    passed("01-grid",rows=src["rows"],sensors=len(sensors),hours=len(HOURS),orc=tag,scope=SCOPE,
           missing_metadata=sorted(sensors-set(limits)),outside_model=len(sensors-axis),absent_from_csv=len(axis-sensors))
    cached,checksum = execute(tag)
    print("Hive ready",checksum)
    left,right,counts = compare(path,limits,cached)
    normalized = {h:{k:[int(x) if x is not None else None for x in v] for k,v in metrics.items()}
                  for h,metrics in right.items()}
    require(left==normalized and services()==status,"Result or service drift")
    for label,values in (("reference",left),("hive",normalized)):
        save(label,scope=SCOPE,day=DAY,source=src["sha"],totals={str(k):v for k,v in values.items()})
    passed("02-day",hours=len(HOURS),rows=src["rows"],scope=SCOPE,day=DAY,start=HOURS[0],end=HOURS[-1]+60,
           source=src["sha"],orc=tag,hive=checksum,tables=counts,sensors=len(sensors),differences=0,
           digest=digest(encoded({str(k):v for k,v in left.items()})),services=len(status["v1"]),
           elapsed_24h=False,promote=False)


if __name__=="__main__":
    with owner():
        run()
