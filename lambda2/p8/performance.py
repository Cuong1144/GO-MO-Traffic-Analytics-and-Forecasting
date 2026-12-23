"""Rebuild paired HTTP distributions and readiness cost from recorded T07 files only."""
from math import isclose
from lambda2.p6.review import percentile
from .limits import require,number,one_change

LOADS = (("repeat",1,60),("repeat",2,120),("new_sensor",1,32),("rotate",2,64))
PORTS = (8767,18767,28770)


def distributions(raw,reported):
    results = {}
    for case,level,n in LOADS:
        for port in PORTS:
            key = f"{case}/{port}/{level}"
            values = raw[key]
            require(len(values)==n and all(number(x) for x in values),"missing or invalid sample "+key)
            stats = {"p"+str(q):percentile(values,q/100) for q in (50,95,99)}
            require(reported[key]["n"]==n and all(isclose(v,reported[key][k],abs_tol=1e-8)
                    for k,v in stats.items()),"timings disagree "+key)
            results[key] = dict(n=n,**stats)
    require(raw.keys()==reported.keys()==results.keys(),"unexpected load")
    return results


def trial(folder,read):
    def get(file):
        return read(folder+"/"+file+".json")
    test,parity,ready,services = map(get,("t07","parity","readiness","services"))
    require(test["authority"]=="V1" and test["port"]==28770 and test["refreshed_age"]
            and test["refreshed_monitor"] and test["services_unchanged"] and ready["services_unchanged"]
            and services["before"]==services["after"] and len(services["before"])==19,"service drift")
    require(parity["status"]==ready["status"]=="PASS" and parity["html"] and parity["errors"]==[400,404]
            and (parity["responses"],parity["streams"],parity["releases"])==(64,17,9),"failed parity")
    stats = distributions(get("http-ms"),test["milliseconds"])
    slow = [f"{case}/28770/{level}" for case,level,_ in LOADS
            if stats[f"{case}/28770/{level}"]["p95"]>stats[f"{case}/8767/{level}"]["p99"]]
    require(sorted(slow)==sorted(test["above_v1_p99"]) and test["status"]==("HOLD" if slow else "PASS"),
            "inconsistent result")
    pilot = test["after"]["pilot"]
    require(pilot["stream"]=="sim_e2e_20261215" and
            [pilot[k]["n"] for k in ("recent","daily","points")]==[266340,4439,53268],"pilot keys")
    modes = {}
    for mode in ("view","live","batch"):
        row = ready["modes"][mode]
        api,worker = row["api"],row["worker"]
        require(api["pilot"]==pilot and row["ready_s"]>=row["http_s"]>0,"different publication")
        require((worker is None)==(mode=="view"),"wrong worker mode")
        data = dict(ready_s=row["ready_s"],http_s=row["http_s"],cpu_s=row["cpu_s"],
                    peak_upper_mib=row["peak_upper_kib"]/1024,api_wait_s=api["wait_s"],
                    read_blocks=api["read_blocks"],write_blocks=api["write_blocks"])
        if worker:
            require(worker["w1"]["keys"]==4439,"W1 count")
            data.update(w1_bytes=worker["w1"]["disk_bytes"],
                        read_blocks=data["read_blocks"]+worker["read_blocks"],
                        write_blocks=data["write_blocks"]+worker["write_blocks"])
        require(all(number(v) for v in data.values()),"invalid resource counter")
        modes[mode] = data
    batch = ready["modes"]["batch"]["worker"]
    require(batch["batch"]["changed"]==0 and batch["batch"]["points"]==53268 and
            batch["w1"]["version"]==ready["modes"]["live"]["worker"]["w1"]["version"],"Batch drift")
    modes["batch"]["orc_bytes"] = batch["batch"]["orc_bytes"]
    return dict(trial=folder,at=test["at"],pilot=pilot,source=test["source"],w1=batch["w1"]["version"],
                batch_id=batch["batch"]["id"],http_ms=stats,modes=modes,slow=slow,status=test["status"])


def compare(a,b,configs=None):
    for key in ("pilot","source","w1","batch_id"):
        require(a[key]==b[key],"not comparable "+key)
    require(a["trial"]!=b["trial"] and a["at"]<b["at"],"duplicate or reversed trials")
    factor = one_change(*configs) if configs is not None else None
    def differences(x,y):
        require(x.keys()==y.keys(),"metric mismatch")
        return {k:{m:y[k][m]-v for m,v in row.items()} for k,row in x.items()}
    return dict(before=a["trial"],after=b["trial"],factor=factor,
                before_status=a["status"],after_status=b["status"],above_v1_p99=b["slow"],
                kind="one_factor" if factor else "repeatability",promote=False,
                http_ms=differences(a["http_ms"],b["http_ms"]),resources=differences(a["modes"],b["modes"]))
