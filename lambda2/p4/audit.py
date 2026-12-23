"""Cross-check V1 probes and service PIDs against broker rebalances, P4 offsets and Oozie."""
from collections import Counter
from datetime import datetime
import json
from pathlib import Path
import re
from urllib.request import urlopen

from M12 import admin
from .common import OUT,TOPIC,base,require,previous,passed
from .wire import route


def read(name):
    return json.loads((OUT/(name+".json")).read_bytes())


def run():
    base.guard()
    for gate in ("01-warm","01-resume","02-clock","03-model","04-transfer","04-sinks","04-readback","05-batch"):
        previous(gate)
    start,end = read("start"),read("final")
    require(start["ready"] and end["ready"] and start["services"]==end["services"],"V1 changed")
    before = read("before")
    require(before==read("after") and len(before["members"])==7 and len(before["offsets"])==21
            and all(c==h for _,_,c,h in before["offsets"]),"V1 positions")
    probes = [json.loads(line) for line in (OUT/"watch.jsonl").read_text().splitlines()]
    first,last = probes[0]["t"],probes[-1]["t"]
    require(len(probes)>1 and all("ms" in r and "error" not in r for r in probes),"Probe failure")
    require(first<=previous("01-warm")["at"]<=previous("04-readback")["at"]<=last,"Monitoring interval")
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
    v2 = {g:counts[route(g).group_id] for g in ("G06","G07")}
    require(min(stamps)<first and not any(v1.values()) and all(v2.values()),"Kafka history")
    client = admin.connect()
    bounds = admin.end_offsets(client,[TOPIC])
    targets = {p:n for (_,p),n in bounds.items()}
    require(sum(targets.values())==28 and all(admin.offsets(client,route(g))==targets for g in v2),"P4 backlog")
    with urlopen(base.URL+"11000/oozie/v2/jobs?user.name=gomo&filter=status%3DRUNNING",timeout=10) as r:
        jobs=json.load(r)["total"]
    require(not jobs,"Active workflow")
    passed("06-audit",samples=len(probes),seconds=last-first,errors=0,
           max_gap_s=max(b["t"]-a["t"] for a,b in zip(probes,probes[1:])),
           services=len(end["services"]),restarts=0,v1_rebalances=v1,p4_rebalances=v2,
           positions=21,lag=0,p4_positions=targets,workflows=jobs)


if __name__=="__main__":
    run()
