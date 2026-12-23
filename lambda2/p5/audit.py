"""Cross-check V1 probes and service PIDs against broker rebalances, P5 offsets and Oozie."""
from collections import Counter
from datetime import datetime
import json
from pathlib import Path
import re
from urllib.request import urlopen

from M12 import admin
from .common import OUT,TOPIC,base,require,previous,passed
from .g08 import ROUTE
from .jobs import PERIODS,location,validate,document,plan


def read(name):
    return json.loads((OUT/(name+".json")).read_bytes())


def run():
    base.guard()
    for gate in ("00-replay","01-wait","01-g08","02-clean","03-reconcile","04-reports","05-recovery","06-faults","06-scan","06-jobs","06-repeat"):
        previous(gate)
    start,end = read("start"),read("final")
    require(start["ready"] and end["ready"] and start["services"]==end["services"],"V1 changed")
    before = read("before")
    require(before==read("after") and len(before["members"])==7 and len(before["offsets"])==21
            and all(c==h for _,_,c,h in before["offsets"]),"V1 positions")
    probes = [json.loads(line) for line in (OUT/"watch.jsonl").read_text().splitlines()]
    first,last = probes[0]["t"],probes[-1]["t"]
    require(len(probes)>1 and all("ms" in r and "error" not in r for r in probes),"Probe failure")
    require(first<=previous("00-replay")["at"]<=previous("06-repeat")["at"]<=last,"Monitoring interval")
    counts = Counter()
    stamps = []
    for path in Path("/var/log/gomo/kafka").glob("server.log*"):
        with path.open(errors="replace") as fp:
            for line in fp:
                m = re.match(r"^\[([\d:, -]+)\].*Preparing to rebalance group (\S+) ",line)
                if m:
                    stamp = datetime.strptime(m[1],"%Y-%m-%d %H:%M:%S,%f").timestamp()
                    stamps.append(stamp)
                    if first<=stamp<=last:
                        counts[m[2]]+=1
    v1 = {g:counts[g] for g in before["members"]}
    v2 = {"G08":counts[ROUTE.group_id]}
    require(min(stamps)<first and not any(v1.values()),"Kafka history")
    client = admin.connect()
    bounds = admin.end_offsets(client,[TOPIC])
    targets = {p:n for (_,p),n in bounds.items()}
    require(sum(targets.values())==53268 and admin.offsets(client,ROUTE)==targets,"P5 backlog")
    with urlopen(base.URL+"11000/oozie/v2/jobs?user.name=gomo&filter=status%3DRUNNING",timeout=10) as r:
        jobs=json.load(r)["total"]
    require(not jobs,"Active workflow")
    info = plan()
    scan = previous("06-scan")
    require({p:validate(location(scan["version"],p),document(info,p)) for p in PERIODS}==scan["markers"],
            "Release markers changed")
    require("OK" in (OUT/"regression.log").read_text().splitlines(),"Regression")
    passed("06-audit",samples=len(probes),seconds=last-first,errors=0,
           max_gap_s=max(b["t"]-a["t"] for a,b in zip(probes,probes[1:])),
           services=len(end["services"]),restarts=0,v1_rebalances=v1,p5_rebalances=v2,
           positions=21,lag=0,p5_positions=targets,workflows=jobs)


if __name__=="__main__":
    run()
