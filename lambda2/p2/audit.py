"""Audit sampled V1 API results, broker logs, service ownership and outstanding work."""
from collections import Counter
from datetime import datetime
import json
from pathlib import Path
import re
from urllib.request import urlopen

from .common import OUT, guard, passed, previous, require, URL


def audit():
    guard()
    for gate in ("01-raw","02-catalog","03-schema","04-sync","05-api","broker-raw","regression"):
        previous(gate)
    require(previous("04-sync")["generation"]==previous("05-api")["generation"],"Old API checks")
    def load(name):
        return json.loads((OUT/(name+".json")).read_bytes())
    before = load("before")
    require(before==load("after"),"V1 changed")
    final = load("final")
    require(final["ready"] and final["services"]==load("start")["services"],"V1 restart")
    samples = [json.loads(line) for line in (OUT/"watch.jsonl").read_text().splitlines()]
    start,end = samples[0]["t"],samples[-1]["t"]
    require(len(samples)>1 and all("ms" in s and "error" not in s for s in samples),"Probe failures")
    times = sorted(s["ms"] for s in samples)
    counts = Counter()
    stamps = []
    for path in Path("/var/log/gomo/kafka").glob("server.log*"):
        with path.open(errors="replace") as fp:
            for line in fp:
                match = re.match(r"^\[([\d:, -]+)\].*Preparing to rebalance group (\S+) ",line)
                if match:
                    stamp = datetime.strptime(match[1],"%Y-%m-%d %H:%M:%S,%f").timestamp()
                    stamps.append(stamp)
                    if start<=stamp<=end:
                        counts[match[2]]+=1
    v1 = {name:counts[name] for name in before["members"]}
    v2 = {f"gomo-v2-g{i:02d}":counts[f"gomo-v2-g{i:02d}"] for i in range(1,5)}
    require(stamps and min(stamps)<start and len(v1)==7 and not any(v1.values()) and all(v2.values()),
            ("Broker evidence",v1,v2))
    offsets = before["offsets"]
    require(len(offsets)==21 and all(c==e for g,p,c,e in offsets),"V1 backlog")
    with urlopen(URL+"11000/oozie/v2/jobs?user.name=gomo&filter=status%3DRUNNING",timeout=10) as r:
        jobs = json.load(r)["total"]
    require(jobs==0,"Workflow still running")
    passed("06-audit",samples=len(times),seconds=end-start,errors=0,p95_ms=times[int(.95*len(times))],
           max_ms=max(times),max_interval_s=max(b["t"]-a["t"] for a,b in zip(samples,samples[1:])),
           services=len(final["services"]),restarts=0,positions=len(offsets),lag=0,
           v1_rebalances=v1,v2_rebalances=v2,running_workflows=jobs)


if __name__=="__main__":
    audit()
