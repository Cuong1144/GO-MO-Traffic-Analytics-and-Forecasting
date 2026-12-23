"""Independent host-side checks for the scheduled, continuously monitored V2 route."""
from hashlib import sha256
from ..limits import require
from lambda2.p6.review import read,lines,BASE

BRANCHES = dict(zip(("G01","G02","G03","G04","G05","G06","G07","G08"),
                    ("raw","raw","clean","clean","w2","forecast","forecast","w2"),strict=True))


def monitor_check(samples,stream,cuts,ages):
    tag = stream.partition("_")[2]
    fixes = {(r["seq"],r["branch"],r["partition"]):r for r in ages}
    require(len(fixes)==len(ages) and len(samples)>=2,"Repeated repairs or short log")
    previous = {}
    gap = peak = repaired = 0
    stages = set()
    windows = set()
    for seq,d in enumerate(samples):
        require(d["stream"]==stream and seq==d["seq"] and not d["unavailable"] and not d["faults"],"Missing evidence")
        if seq:
            interval = d["at_ms"]-samples[seq-1]["at_ms"]
            require(0<interval<=60000,"Monitoring gap")
            gap = max(interval,gap)
        require(len(d["partitions"])==24 and
                {(r["branch"],r["partition"]) for r in d["partitions"]}==
                {(g,p) for g in BRANCHES for p in range(3)},"Missing position")
        require(d["alerts"]==[r["branch"]+":"+a for r in d["partitions"] for a in r["alerts"]],"Other alert")
        total = 0
        for r in d["partitions"]:
            g,p = r["branch"],r["partition"]
            name = BRANCHES[g]
            require(r["group"]==tag+"-"+g and r["topic"]=="gomo."+tag+"."+name,"Foreign group")
            n,end = r["committed"],r["end"]
            old,high = previous.get((g,p),(0,0))
            require(type(n) is int and r["begin"]==0 and r["cursor"]==n and old<=n<=end and
                    high<=end<=cuts[name][p] and end-n==r["lag"],"Invalid offsets")
            if not seq:
                require(n==end==0,"Nonempty baseline")
            if seq==len(samples)-1:
                require(n==end==cuts[name][p],"Undrained group")
            previous[g,p] = n,end
            age = r["oldest_unread_ms"]
            if r["alerts"]:
                require(r["alerts"]==["unknown_age"] and end>n and age is None,"Retention risk")
                fixed = fixes.pop((seq,g,p),None)
                require(fixed and fixed["offset"]==n and
                        fixed["age_ms"]==d["at_ms"]-fixed["timestamp"],"Missing timestamp proof")
                age = fixed["age_ms"]
                repaired+=1
            if end>n:
                require(age is not None and 0<=age<r["retention_ms"]*.8 and
                        0<=r["unread_bytes_upper"]<r["retention_bytes"]*.8,"Retention budget")
            total+=end-n
        peak = max(peak,total)
        stages.add(d["m07"]["state"])
        windows.update((w["branch"],w["stamp"]) for w in d["windows"] if w["finished"])
    require(not fixes and peak>0,"Unexpected recovery or no workload")
    return dict(samples=len(samples),max_gap_ms=gap,peak_group_lag=peak,positions=24,final_lag=0,
                duration_s=(samples[-1]["at_ms"]-samples[0]["at_ms"])/1000,
                ages_recovered=repaired,timer_states=sorted(stages),
                windows={g:len([1 for k,t in windows if k==g]) for g in ("G03","G04","G05")})


def timer_check(timer,ticks,clock,output):
    require(clock["removed"] and clock["before"]["Unit"]==timer["unit"]+".service" and
            clock["before"]["ActiveState"]=="active" and clock["after"]["LastTriggerUSec"],"Timer lifecycle")
    require(ticks[-1]["state"]=="verified" and ticks[-1]["pending"]==ticks[-1]["added"]==timer["duplicate"]==0
            and all(r["unit"]==timer["unit"] for r in ticks) and
            len({r["invocation"] for r in ticks})==timer["invocations"]>=2,"Missing rescan")
    require(len(timer["jobs"])==4 and all(j["state"]=="done" for j in timer["jobs"])
            and {j["period"]:j["sha"] for j in timer["jobs"]}==output["markers"],"Missing job")
    require(sum(r.get("added",0) for r in ticks)==4 and
            len([r for r in ticks if r["state"]=="published"])==1,"Duplicate jobs")
    if timer["fault"]:
        recovered = timer["recovered"]
        require(any(x.get("child")==75 for x in ticks) and
                any(j["period"]==recovered["period"] and j["mtime"]==recovered["mtime"] and
                    j["sha"]==recovered["sha"] and j["attempts"]>=2 for j in timer["jobs"]),"Recovery not proven")


def probe_check(probe,cluster):
    require(probe["cluster"]!=cluster and probe["closed"] and probe["events"]==192 and
            len(probe["windows"])==4,"Wrong probe")
    tested = 0
    for step,rows in zip((1,4,7,16),probe["windows"]):
        require(len(rows)==24 and {(r["branch"],r["partition"]) for r in rows}==
                {(g,p) for g in BRANCHES for p in range(3)},"Missing probe partition")
        for r in rows:
            n = min(16,step+list(BRANCHES).index(r["branch"]))
            require(r["end"]==16 and r["committed"]==n and r["lag"]==16-n and not r["alerts"],"Invalid probe")
            if n<16:
                require(r["oldest_unread_ms"] is not None and r["oldest_unread_ms"]>=0,"Missing age")
                tested+=1
    return tested


def live_check(p,docs):
    initial,axis,m13,raw,g01,speed,sinks,g07,clean,batch,sql,api,ui,end = docs
    names = ("m03","cluster","g02","g034","g08-ready","schedule","clock","ages","closed","probe")
    extra = [read(p/(k+".json")) for k in names]
    stream = initial["stream"]
    require(all(d["stream"]==stream and d["run"]==p.name and d["status"]=="PASS" for d in extra),"Mixed live data")
    cat,kafka,g02,g034,inbox,timer,clock,ages,closed,probe = extra
    require(cat["differences"]==0 and cat["pins"]==12 and cat["catalog"]["n"]==5258 and
            cat["catalog"]["id"]==inbox["catalog"]==speed["catalog"]!=cat["reference"] and
            cat["catalog"]["source"]==sha256((BASE.parents[2]/"data/traffic_sensors.csv").read_bytes()).hexdigest(),
            "Sensor source drift")
    require(m13["cluster"]==kafka["cluster"]==sinks["cluster"]==closed["cluster"]==inbox["cluster"] and
            not raw["broker_closed"] and not sinks["broker_closed"] and ui["closed"] and
            closed["positions"]==24 and closed["lag"]==0 and ui["at"]<=closed["at"]<=end["at"],"Broker lifecycle")
    require(g02["sha"]==g034["sha"]["G03"]==g034["sha"]["G04"] and g02["offsets"]==g034["offsets"]==raw["offsets"]
            and inbox["offsets"]==sinks["w2_offsets"] and inbox["frames"]==speed["frames"] and
            timer["key"]==[stream,inbox["version"],inbox["generation"]],"Changed inbox")
    ticks = lines(p/"ticks.jsonl")
    timer_check(timer,ticks,clock,batch)
    samples = lines(p/"m17.jsonl")
    require(closed["samples"]==len(samples) and ages["distinct_cursors"]==2 and
            samples[0]["at_ms"]<=1000*m13["at"] and "11-ui" in samples[-1]["completed"],"Sampling scope")
    stats = monitor_check(samples,stream,dict(raw=raw["offsets"],clean=g02["offsets"],
                          w2=sinks["w2_offsets"],forecast=sinks["forecast_offsets"]),ages["recovered"])
    stats["probe_ages"] = probe_check(probe,kafka["cluster"])
    require(stats["windows"]=={"G03":180,"G04":12,"G05":12} and
            {"running","verified"}<=set(stats["timer_states"]),"Window telemetry")
    web = p/ui["web"]
    displayed = ui["receipt"]["ui"]["monitor"]
    state = read(web/"status.json")["monitor"]
    require(not state["stale"] and state["m07"]["state"]=="verified" and
            samples[state["seq"]]["partitions"]==state["partitions"] and
            state["seq"]<=displayed["previous"]<displayed["seq"]<len(samples) and
            len(displayed["groups"])==8 and all(row[1]=="0 / 0 / 0" for row in displayed["groups"])
            and not displayed["alert"],"Stale dashboard")
    result = dict(m17=stats,m07=dict(invocations=timer["invocations"],recovered=timer["fault"],
                  hours=3,day="subset",duplicate=0),catalog=cat["catalog"]["id"])
    return result,[p/(n+".json") for n in names]+[p/"ticks.jsonl",p/"m17.jsonl"]
