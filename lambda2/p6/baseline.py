"""Start a new observation interval without taking ownership of a running V1."""
import json
from .common import base,OUT,RUN,owner,require,save

with owner("baseline"):
    require(RUN in ("p6b","p6c","p6e","p6f") and not (OUT/"start.json").exists(),"Use a clean retry directory")
    prior = OUT.parent/"p6"
    base.stack.configure_g01()
    now = base.stack.inspect()
    expected = json.loads((prior/"start.json").read_bytes())["services"]
    if RUN in ("p6c","p6e","p6f"):
        restored = json.loads((OUT/"recovered.json").read_bytes())
        require(restored["ready"] and set(restored["services"])==set(expected),"Missing service after reboot")
        expected = restored["services"]
        predecessor = {"p6c":"p6b","p6e":"p6c","p6f":"p6e"}[RUN]
        old = json.loads((OUT.parent/predecessor/"before.json").read_bytes())
        data = base.api(8767,"stream="+base.OLD+"&forecast_id="+old["forecast"])
        require(data["observed"]["latest"]["checksum"]==old["minute"] and
                data["forecast"]["network"]==old["network"] and data["forecast"]["release"]["id"]==old["forecast"],
                "V1 changed after reboot")
        if RUN in ("p6e","p6f"):
            offsets = sorted([x["branch"],x["partition"],x["committed"],x["end"]]
                             for x in data["monitor"]["partitions"])
            require(offsets==old["offsets"] and len(offsets)==21 and all(a==b for _,_,a,b in offsets),
                    "V1 offsets changed after reboot")
        from .review import pilot
        require(all(pilot(k)["status"]=="PASS" for k in ("p6perf2","p6perf3")),"T07 evidence")
    require(now["ready"] and now["services"]==expected,
            "Baseline changed")
    check = base.api(18767)["monitor"]
    require(not check["stale"] and not check["alerts"] and len(check["partitions"])==24
            and not any(p["lag"] for p in check["partitions"]),"V2 not caught up")
    if RUN=="p6f":
        prior = json.loads((OUT.parent/"p6e/progress.json").read_bytes())
        for port,monitor in (("8767",data["monitor"]),("18767",check)):
            current = sorted([p["branch"],p["partition"],p["committed"],p["end"],p["lag"]]
                             for p in monitor["partitions"])
            require(current==sorted(prior["monitors"][port]["positions"]) and
                    len(set((g,p) for g,p,*_ in current))==len(current) and
                    all(type(a) is int and 0<=a==b and lag==0 for _,_,a,b,lag in current),
                    "Offsets changed after reboot "+port)
        save("restart-check",dict(status="PASS",prior=predecessor,positions=45,services=len(expected),
                                  forecast=old["forecast"],minute=old["minute"]))
    save("start",now)
