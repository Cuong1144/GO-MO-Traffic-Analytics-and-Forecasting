"""Check each recorded interval independently, including after a clone restart."""
from collections import Counter
from datetime import datetime
import json
from pathlib import Path
import re
from urllib.request import urlopen

from M12 import admin, clients
from . import transport
from .common import OUT, PREFIX, base, passed, previous, require


def load(folder,name):
    return json.loads((folder/(name+".json")).read_bytes())


def interval(folder,broker):
    start = load(folder,"start")
    before = load(folder,"before")
    samples = [json.loads(line) for line in (folder/"watch.jsonl").read_text().splitlines()]
    require(start["ready"] and len(samples)>1 and all("ms" in s and "error" not in s for s in samples),
            "Missing readiness or failed probes")
    first,last = samples[0]["t"],samples[-1]["t"]
    names = set(before["members"])
    counts = Counter(g for stamp,g in broker if first<=stamp<=last)
    require(len(names)==7 and not (names & set(counts)),"Unexpected V1 rebalance")
    require(len(before["offsets"])==21 and all(c==end for _,_,c,end in before["offsets"]),"V1 lag")
    complete = (folder/"final.json").exists()
    if complete:
        final = load(folder,"final")
        require(final["ready"] and start["services"]==final["services"] and before==load(folder,"after"),
                "V1 changed in the monitored interval")
    return dict(first=first,last=last,samples=len(samples),seconds=last-first,errors=0,
                v1_rebalances=0,p3_rebalances={k:v for k,v in counts.items() if k.startswith(PREFIX)},
                max_gap_s=max(b["t"]-a["t"] for a,b in zip(samples,samples[1:])),
                final_verified=complete,services=len(start["services"]))


def audit():
    base.guard()
    for stage in ("01-archive","01-transport","02-kafka","02-history","03-contract","04-history",
                  "04-wire","05-policy","05-recovery"):
        previous(stage)
    logs = []
    for path in Path("/var/log/gomo/kafka").glob("server.log*"):
        with path.open(errors="replace") as fp:
            for line in fp:
                m = re.match(r"^\[([\d:, -]+)\].*Preparing to rebalance group (\S+) ",line)
                if m:
                    logs.append((datetime.strptime(m[1],"%Y-%m-%d %H:%M:%S,%f").timestamp(),m[2]))
    folders = [OUT]
    if OUT.with_name(OUT.name+"_resume").is_dir():
        folders.append(OUT.with_name(OUT.name+"_resume"))
    intervals = [interval(f,logs) for f in folders]
    require(intervals[-1]["final_verified"] and min(logs)[0]<intervals[0]["first"],"Incomplete logs")
    left,right = load(OUT,"before"),load(folders[-1],"after")
    for k in ("offsets","minute","network","forecast"):
        require(left[k]==right[k],"V1 changed across runs: "+k)
    client = admin.connect()
    g05 = clients.GROUPS["G05"]
    state = client.describe_consumer_groups([g05.group_id])[g05.group_id].result()
    require(state.state.name=="STABLE" and len(state.members)==1 and
            {(tp.topic,tp.partition) for tp in state.members[0].assignment.topic_partitions}==
            {(g05.topic,p) for p in range(3)},"Original G05 assignment")
    verified = {}
    for g in ("G02","G03","G04","G05","G08"):
        route = transport.route(g)
        pos = admin.offsets(client,route)
        ends = admin.end_offsets(client,[route.topic])
        require(all(pos[p]==ends[route.topic,p] for p in range(3)),g+" backlog")
        verified[g]=pos
    with urlopen(base.URL+"11000/oozie/v2/jobs?user.name=gomo&filter=status%3DRUNNING",timeout=10) as r:
        jobs = json.load(r)["total"]
    require(jobs==0,"Running workflow")
    passed("06-audit",intervals=intervals,positions=21,lag=0,g05_topic=g05.topic,p3=verified,
           running_workflows=jobs,across_sessions=["minute","forecast","network","offsets"])


if __name__=="__main__":
    audit()
