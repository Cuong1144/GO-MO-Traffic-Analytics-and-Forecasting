"""Offline laptop-only verdict. Does not replace a real cutover or retention audit."""
import argparse
from datetime import datetime
import json
import re
import time

from lambda2.p2.http_accept import verify as http_check
from lambda2.p6.accept import accept as other_checks
from lambda2.p6.review import BASE, read, lines
from lambda2.p6.short_review import verify, require
from lambda2.p7.short_review import replay_check, real_hour


def case(name,prefix):
    path = BASE/name
    require(re.fullmatch(prefix+r"[0-9]{1,4}",name) and path.resolve()==path,"Unexpected run name")
    return path


def monitor_window(samples,start):
    rows = [r for r in samples if r["at"]>=start]
    require(rows and rows[0]["at"]-start<=60,"Missing initial observation")
    require(all(r.get("positions")==45 and r.get("peak_lag")==0 and "error" not in r for r in rows),
            "Missing partitions or lag")
    gaps = [b["at"]-a["at"] for a,b in zip(rows,rows[1:])]
    span = rows[-1]["at"]-rows[0]["at"]
    require(span>=1800 and all(0<x<=60 for x in gaps),"Short or interrupted observation")
    return dict(scope="clone parallel readers",seconds=span,max_gap_s=max(gaps),positions=45,samples=len(rows))


def recovery(path,doc):
    require(doc["profile"]=="recovery" and doc["faults"]==3 and doc["minutes"]==65,"Recovery scope")
    a,b = doc["proofs"]["control"],doc["proofs"]["recovered"]
    require(a==b and [a[k]["n"] for k in ("keys","minutes","windows","totals","offsets")]==
            [288535,65,65,4440,3] and a["forecast"] and doc["forecast_id"]==read(path/"before.json")["forecast"],
            "Recovery mismatch")
    expected = [("control","start",0,[0,0,0]),("recovered","start",71,[0,0,0]),
                ("recovered","before_commit",72,[59,59,59]),("recovered","after_commit",73,[61,60,60]),
                ("recovered","before_ack",0,[63,63,62])]
    for spec,t,o,r in zip(expected,doc["timings"],lines(path/"opened.jsonl"),lines(path/"resumed.jsonl"),strict=True):
        kind,stage,code,counts = spec
        require(all(x["kind"]==kind and x["stage"]==stage for x in (t,o,r)) and t["exit"]==code
                and o["counts"]==counts and r["duplicate"]==(stage=="before_ack") and r["minute"]==counts[2]+1
                and t["open_s"]>0 and t["first_ack_s"]>0 and r["at"]>o["at"],"Missing crash boundary")
    return dict(run=path.name,keys=a["keys"]["n"],faults=3,history_id=doc["forecast_id"],timings=doc["timings"])


def check_stage(path,mode,initial):
    require(not (path/"stop").exists() and not (path/"failure.json").exists(),"Stopped or failed")
    require(initial==read(path/"before.json")==read(path/"after.json"),"Service, route or offset changed")
    doc = read(path/"result.json")
    require(doc["run"]==path.name and doc["status"]=="PASS" and doc["promote"] is False
            and doc["elapsed_24h"] is False and doc["authority"]=="V1","Wrong run or claim")
    if mode=="recovery":
        return recovery(path,doc)
    rows = lines(path/(mode+".jsonl"))
    data = verify(mode,rows,lines(BASE/"p6/fast.jsonl"),lines(path/"monitors.jsonl"),
                  doc["start"],doc["end"],doc["keys"])
    require(all(doc[k]==v for k,v in data.items()) and doc["verified_points"]==data["forecasts"]*53268,
            "Recomputed metrics differ")
    if mode=="hour":
        window = read(path/"window.json")
        require(window==dict(start=doc["start"],preloaded=165,seconds=3600) and
                int(doc["start"]//3600)<int(doc["end"]//3600),"Missing hour boundary")
    return dict(run=path.name,**data)


def assemble(day,hour,crash,w1,*,baseline="P0"):
    a,b,c,p = [case(name,prefix) for name,prefix in zip((day,hour,crash,w1),("p6sa","p6sb","p6sc","p7s"))]
    results = {}
    def assess(label,fn):
        try:
            results[label] = dict(status="PASS",evidence=fn())
        except (OSError,ValueError,TypeError,KeyError,IndexError,RuntimeError,AssertionError) as exc:
            results[label] = dict(status="HOLD",reason=str(exc))
    def prior():
        old = other_checks(baseline=baseline)
        require(old["status"]=="PASS" and len(old["stages"])==7 and set(old["stages"].values())=={"PASS"},
                "Prior P6 or original changed")
        return dict(stages=old["stages"],original=old["original"])
    def http():
        doc = http_check("p6dh2")
        require(doc["candidate_pass"] and doc["promote"] is False,"HTTP candidate did not qualify")
        return doc
    def initial():
        x = read(b/"before.json")
        require(len(x["pids"])==21 and all(x["pids"].values()) and
                {k:len(v) for k,v in x["positions"].items()}=={"8767":21,"18767":24},"Wrong baseline")
        return x
    assess("P6_other",prior)
    assess("HTTP_candidate",http)
    for label,path,mode in (("T06-A",a,"day"),("T06-B",b,"hour"),("T06-C",c,"recovery")):
        assess(label,lambda:check_stage(path,mode,initial()))
    assess("P7_W1",lambda:real_hour(p,initial()))
    assess("P7_replay",replay_check)
    assess("P8_observation",lambda:monitor_window(lines(b/"monitors.jsonl"),read(b/"window.json")["start"]))
    for label,folder,file,skip,size,receipt in (
            ("T06-A",a,"day",0,1440,"result"),("T06-B",b,"hour",165,60,"result"),
            ("P7_W1",p,"w1",60,60,"02-w1")):
        if (folder/(receipt+".json")).exists() or not (folder/(file+".jsonl")).is_file():
            continue
        rows = lines(folder/(file+".jsonl"))
        if rows and not any((folder/f).exists() for f in ("stop","failure.json","interruptions.jsonl")):
            results[label] = dict(status="HOLD",reason="Waiting for final checks" if
                   -60<time.time()-rows[-1]["at"]<150 else "Stale sample, check the trial",
                   measured=max(0,len(rows)-skip),target=size,preloaded=min(skip,len(rows)),last=rows[-1]["at"])
    pending = [k for k,v in results.items() if v["status"]!="PASS"]
    return dict(checked=datetime.now().astimezone().isoformat(),scope="GO-MO-P0 laptop",baseline=baseline,
                trials=dict(day=day,hour=hour,recovery=crash,w1=w1),gates=results,
                pending=pending,laptop="HOLD" if pending else "PASS",authority="V1",
                production="HOLD",observed_24h=False,observed_post_cut_week=False,
                promote=False,retire=False,delete=False)


def watch(day,hour,crash,w1,folder,limit=105*60):
    """Write checkpoints and a final readback even if a terminal is not being watched."""
    a,b,c,p = [case(name,prefix) for name,prefix in zip((day,hour,crash,w1),("p6sa","p6sb","p6sc","p7s"))]
    deadline = time.monotonic()+limit
    last = None
    while True:
        counters = {}
        finished = True
        for name,path,log,skip,n,receipt in (
                ("T06-A",a,"day",0,1440,"result"), ("T06-B",b,"hour",165,60,"result"),
                ("T06-C",c,"resumed",0,5,"result"), ("P7_W1",p,"w1",60,60,"02-w1")):
            raw = path/(log+".jsonl")
            rows = lines(raw) if raw.is_file() else []
            ended = (path/(receipt+".json")).is_file()
            failed = any((path/file).exists() for file in ("failure.json","stop","interruptions.jsonl"))
            stale = bool(rows and time.time()-rows[-1]["at"]>480)
            finished &= ended or failed or stale
            counters[name] = dict(samples=max(0,len(rows)-skip),target=n,last=rows[-1]["at"] if rows else None,
                                  receipt=ended,failed=failed,stale=stale and not ended,
                                  forecasts=sum("fid" in row for row in rows))
        if counters!=last:
            file = folder/"progress.tmp"
            file.write_text(json.dumps(dict(at=time.time(),trials=counters,promote=False),indent=2),encoding="utf8")
            file.replace(folder/"progress.json")
            last = counters
        if finished or time.monotonic()>=deadline:
            break
        time.sleep(20)
    doc = assemble(day,hour,crash,w1)
    with (folder/"final.json").open("x",encoding="utf8") as f:
        json.dump(doc,f,indent=2,allow_nan=False)
    return doc


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline",choices=["P0","P0-R1"],default="P0")
    for key,default in (("day","p6sa2"),("hour","p6sb2"),("recovery","p6sc1"),("w1","p7s2")):
        parser.add_argument("--"+key,default=default)
    parser.add_argument("--save",action="store_true")
    parser.add_argument("--watch",action="store_true",help="Follow these four trials only, up to 105 minutes")
    args = parser.parse_args()
    if args.save or args.watch:
        root = BASE/"short-acceptance"
        require(root.resolve()==root,"Redirected result folder")
        root.mkdir(exist_ok=True)
    if args.watch:
        if args.baseline!="P0":
            parser.error("R1 is reserved for completed trials")
        folder = root/("watch-"+str(time.time_ns()))
        folder.mkdir()
        print(folder,flush=True)
        doc = watch(args.day,args.hour,args.recovery,args.w1,folder)
    else:
        doc = assemble(args.day,args.hour,args.recovery,args.w1,baseline=args.baseline)
    if args.save:
        target = root/(str(time.time_ns())+".json")
        with target.open("x",encoding="utf8") as fp:
            json.dump(doc,fp,indent=2,allow_nan=False)
        print(target)
    for label,value in doc["gates"].items():
        progress = f'{value["measured"]}/{value["target"]}' if "measured" in value else ""
        print(label,value["status"],progress,value.get("reason",""))
    print("Laptop",doc["laptop"],"production",doc["production"])
    raise SystemExit(int(bool(doc["pending"])))
