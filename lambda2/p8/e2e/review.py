"""Windows-only evidence gate. Never starts a distro or switches readers."""
from argparse import ArgumentParser
from hashlib import sha256
import json
import re
import secrets
from lambda2.p6.review import BASE,read,original
from lambda2.p8.review_branch import check
from lambda2.p8.limits import require,number

STAGES = ("baseline","axis","01-m13","02-raw","03-g01","04-speed","05-sinks","06-g07",
          "07-clean","08-batch","09-sql","10-api","11-ui","12-verify")


def folder(run):
    p = BASE/run
    require(re.fullmatch(r"e2e[1-9][0-9]{0,3}",run) and p.resolve()==p,"Invalid run")
    return p


def offsets(report,raw,speed,verify):
    cuts = raw["offsets"]
    by_partition = dict(zip(("0","1","2"),cuts,strict=True))
    require(all(type(n) is int and n>0 for n in cuts) and
            sum(cuts)==report["acknowledged"]==799020 and cuts==verify["offsets"] and
            report["partitions"]==report["next_offsets"]==by_partition==speed["positions"],"Offset drift")
    ranges = [[] for _ in cuts]
    for key,sha in verify["files"].items():
        m = re.fullmatch(r"p([012])-(\d+)-(\d+)",key)
        require(m and re.fullmatch("[0-9a-f]{64}",sha),"Archive index")
        p,a,b = map(int,m.groups())
        ranges[p].append((a,b))
    for cut,parts in zip(cuts,ranges):
        n = 0
        for a,b in sorted(parts):
            require(n==a<=b,"Offset gap or overlap")
            n = b+1
        require(n==cut,"Partition incomplete")


def displays(stream,fid,data,ui):
    require(ui["passed"] is True and ui["stream"]==stream and ui["fid"]==fid and not ui["errors"]
            and [len(t) for t in ui["rows"]]==[12,12,3] and
            all(r[-1]=="0" and "60/60" in r[1] for r in ui["rows"][2]),"Chrome")
    require(data["w3"][0]["state"]=="published" and data["w3"][0]["forecast_id"]==fid
            and data["w3"][0]["slots"]==12 and not data["forecast_pending"] and
            {s["branch"] for s in data["monitor"]["sinks"]
             if s["id"]==fid and s["stream"]==stream and s["finished"]}=={"G06","G07"},"Pending forecast")
    require(fid[:8] in ui["ui"]["forecast-counts"] and "G07 đã lưu cùng mã" in ui["ui"]["forecast-counts"]
            and stream in ui["ui"]["observed-time"] and "Đã phát" in ui["ui"]["w3"],"Wrong page")
    require(len(data["comparisons"])==3 and all(r["state"]=="match" and r["delta"]==0
            and r["direct"]["minutes"]==60 for r in data["comparisons"]),"Speed/batch mismatch")


def audit(run,control):
    p = folder(run)
    host = read(p/"host.json")
    nonce = host["nonce"]
    require(re.fullmatch("[a-f0-9]{8}",nonce) and host==dict(control,run=run,nonce=nonce)
            and control["original"]==original() and not control["promote"] and not control["retire"]
            and not (p/"stop").exists(),"Changed baseline or stop")
    tag = run+"_"+nonce
    stream = "sim_"+tag
    docs = [read(p/(k+".json")) for k in STAGES]
    require(all(d["stream"]==stream and d["run"]==run and d["status"]=="PASS" for d in docs)
            and all(a["at"]<=b["at"] for a,b in zip(docs,docs[1:])),"Mixed receipts")
    initial,axis,m13,raw,g01,speed,sinks,g07,clean,batch,sql,api,ui,end = docs
    require(initial["services"]==end["services"] and end["closed_ports"]==[28879,39092,39093] and
            ui["closed"] and end["raw_files"]==len(end["files"]),"Isolation")
    live = (p/"m03.json").exists()
    if not live:
        require(raw["broker_closed"] and sinks["broker_closed"] and m13["cluster"]!=sinks["cluster"],
                "Independent trial brokers required")
    report = m13["report"]
    offsets(report,raw,speed,end)
    require(report["topic"]=="gomo."+tag+".raw" and report["stream_id"]==stream and
            initial["root"]=="/gomo/v2/"+tag and g01["root"]==initial["root"]+"/raw" and
            len(set(axis["ids"]))==len(axis["ids"])==4439 and axis["checkpoint"]==sinks["checkpoint"] and
            g01["keys"]==speed["keys"]==799020 and g01["minutes"]==speed["minutes"]==180 and
            speed["frames"]==sinks["frames"]==list(range(27363420,27363600,15)),"Axis or scope")
    require(sinks["grid"]==speed["w2"]==sum(sinks["w2_offsets"])==clean["keys"]==g07["rows"]==53268 and
            sum(sinks["forecast_offsets"])==28 and sinks["coverage"]==1 and
            g07["hive"]==batch["hive"]+".traffic_predictions"=="gomo_"+tag+".traffic_predictions" and
            set(clean["parts"])==set(clean["links"])=={"10","11","12"} and
            batch["tables"]==end["tables"] and len(batch["tables"])==7 and
            batch["markers"]==end["markers"] and len(batch["markers"])==4,"Incomplete batch")
    require(re.fullmatch("web-[0-9a-f]{8}",ui["web"]) and ui["web"]==sql["web"]==api["web"],"Mixed UI")
    web = p/ui["web"]
    require(web.resolve()==web,"Redirected UI")
    data = read(web/"status.json")
    fid = sinks["fid"]
    require(fid==g07["fid"]==api["fid"]==data["forecast"]["release"]["id"] and
            len(data["forecast"]["network"])==len(data["forecast"]["sensor"]["points"])==12 and
            ui["receipt"]==read(web/"browser.json") and all(api[k]==v for k,v in read(web/"api.json").items())
            and sql["tables"]==read(web/"sql.json") and len(sql["tables"])==14 and
            sql["tables"]["observation"]["n"]==data["observed"]["day_metrics"]["samples"]==799020
            and sql["tables"]["forecast_point"]["n"]==53268 and api["reads"]==30 and number(api["p95_ms"])
            and api["unknown_hidden"] and api["sensor400"],"Publication")
    displays(stream,fid,data,ui["receipt"])
    sample = speed["trace"]
    actual = data["observed"]["sensor"]["latest"]
    require(actual==api["latest"] and actual["event"]==sample["raw"]["event_time"] and
            [actual[k] for k in ("sid","flow","occupancy","speed")]==sample["w1"]==
            [sample["raw"][k] for k in ("sensor_id","traffic_intensity","sensor_occupancy","avg_speed")] and
            data["observed"]["latest"]["checksum"]==sample["checksum"],"Broken sensor trace")
    require([dict(hour=x["hour_madrid"],state=x["state"],delta=x["delta"],passages=x["direct"]["passages"])
             for x in data["comparisons"]]==batch["comparisons"] and
            len({r["hour"] for r in batch["comparisons"]})==3,"Hour mismatch")
    files = [p/(n+".json") for n in ("host",*STAGES)]+[web/n for n in
             ("status.json","browser.json","dashboard.png","sql.json","api.json")]
    page = (BASE/"v1/M11/dashboard.html").read_bytes()
    extra = {}
    if live:
        from .acceptance import live_check
        from .display import build
        extra,more = live_check(p,docs)
        files.extend(more)
        page = build(page)
    hashes = {file.relative_to(p).as_posix():sha256(file.read_bytes()).hexdigest() for file in files}
    require(hashes[ui["web"]+"/dashboard.png"]==ui["receipt"]["sha256"] and
            sha256(page).hexdigest()==api["html"],"UI bytes")
    return dict(short_e2e="PASS",production="HOLD",promote=False,retire=False,run=run,stream=stream,
                original=control["original"],services_stable=True,stages=12,raw=799020,raw_files=end["raw_files"],
                sensors=4439,minutes=180,w2=53268,forecast_id=fid,forecast_points=53268,
                hourly=batch["comparisons"],sample=actual,web=ui["web"],api_reads=api["reads"],
                api_p95_ms=api["p95_ms"],w1_p95_s=speed["w1_p95_s"],inference_ms=sinks["inference_ms"],
                sha256=hashes,**extra)


if __name__=="__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("run")
    actions = parser.add_mutually_exclusive_group()
    actions.add_argument("--begin",action="store_true")
    actions.add_argument("--save",action="store_true")
    args = parser.parse_args()
    p = folder(args.run)
    control = check("p8d1")
    if args.begin:
        p.mkdir()
        result = dict(control,run=args.run,nonce=secrets.token_hex(4))
        path = p/"host.json"
    else:
        result = audit(args.run,control)
        path = p/"audit.json"
        if path.exists():
            require(read(path)==result,"Evidence changed")
    if args.begin or args.save:
        with path.open("x",encoding="utf8") as f:
            json.dump(result,f,indent=2,allow_nan=False)
    print(args.run,"PASS",result["production"],result.get("web",""))
