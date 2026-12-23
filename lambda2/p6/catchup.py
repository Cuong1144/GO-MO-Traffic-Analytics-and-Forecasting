"""Identify the two legacy P2 smoke streams before allowing a4 to catch up."""
from contextlib import closing
from collections import Counter
from pathlib import Path
from confluent_kafka import Consumer,TopicPartition
import json
import subprocess
import sys
import time
from M12 import clients
from lambda2.routing import TOPICS,GROUP_IDS,DB
from .common import base,require,passed,previous,owner,OUT,digest

ROOT = Path("/opt/gomo-v2/a4")


def inspect():
    monitor = base.api(18767)["monitor"]
    require(not monitor["alerts"] and not monitor["stale"],"M17 alerts")
    return [r for r in monitor["partitions"] if r["branch"] in ("G05","G08")]


def run(apply):
    cuts = inspect()
    if not any(r["lag"] for r in cuts):
        require(len(cuts)==6 and all(r["end"]==r["committed"]==r["local_next"] for r in cuts),"Invalid cuts")
        passed("catchup-empty",lag=0)
        return
    require(len(cuts)==6 and all(r["topic"]==TOPICS["QUARTER"] and r["group"]==GROUP_IDS[r["branch"]]
        and r["local_next"]==r["committed"] and r["begin"]<=r["committed"] and
        r["status"]!="STABLE" and r["oldest_unread_ms"]<.8*r["retention_ms"] for r in cuts),"Unsafe offsets")
    ranges = {(r["partition"],r["committed"],r["end"]) for r in cuts}
    require(len(ranges)==3 and sum(hi-lo for _,lo,hi in ranges)==48,"Unexpected P2 sample")
    expected = {next(iter(json.loads((OUT.parent/"p2"/file).read_bytes())["delta"]))
                for file in ("04-sync.json","gen1/04-sync.json")}
    found,hashes = Counter(),{}
    with closing(Consumer({"bootstrap.servers":clients.BOOTSTRAP,"group.id":"gomo.v2.p6.readonly",
                           "enable.auto.commit":False,"enable.auto.offset.store":False,
                           "allow.auto.create.topics":False,"auto.offset.reset":"error"})) as c:
        c.assign([TopicPartition(TOPICS["QUARTER"],p,lo) for p,lo,_ in ranges])
        for m in c.consume(48,timeout=15):
            require(not m.error(),str(m.error()))
            d = json.loads(m.value())
            found[d["stream_id"]]+=1
            hashes[m.partition(),m.offset()] = digest(m.value())
    require(set(found)==expected and set(found.values())=={24} and
            set(hashes)=={(p,i) for p,lo,hi in ranges for i in range(lo,hi)},"Not P2 smoke data")
    for name,sha in json.loads((ROOT/"release.json").read_bytes()).items():
        require(digest((ROOT/name).read_bytes())==sha,"Changed release")
    with closing(base.ro(DB["G05"])) as db:
        require(not db.execute("SELECT 1 FROM g05_out").fetchone(),"Unexpected pending forecast")
    passed("catchup-pre",cuts=cuts,streams=found)
    if not apply:
        return
    start = time.monotonic()
    subprocess.run(["runuser","-u","gomo","--","bash","-c",'''set -eu
source M00/env.sh
export PYTHONNOUSERSITE=1 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
export PYTHONPATH="$PWD:/var/lib/gomo/m10-test-deps/py310-arrow-25.0.0:/var/lib/gomo/m10-test-deps/py310-tzdata-2026.6:/opt/gomo/kafka-python/lib/python3.10/site-packages"
/opt/gomo/recovery/current/bin/python -B -c 'from lambda2.task import check_scope; check_scope()'
/opt/gomo/recovery/current/bin/python -B -m M15.worker --db /var/lib/gomo/v2/serving/dashboard.sqlite --once
bash lambda2/run.sh task G08'''],cwd=ROOT,check=True,timeout=150)
    for _ in range(20):
        time.sleep(2)
        after = inspect()
        if len(after)==6 and all(r["end"]==r["committed"]==r["local_next"] for r in after):
            break
    require(all(not r["lag"] and r["end"]==r["local_next"] for r in after) and len(after)==6,"Incomplete")
    with closing(base.ro(DB["G08"])) as db:
        require(all(digest(db.execute("SELECT payload FROM pending WHERE p=? AND off=?",key).fetchone()[0])==sha
                    for key,sha in hashes.items()),"G08 readback")
    with closing(base.ro(DB["G05"])) as db:
        for stream in expected:
            require(db.execute("SELECT count(*) FROM g05_input WHERE stream=?",(stream,)).fetchone()[0]==24
                    and not db.execute("SELECT 1 FROM g05_run WHERE stream=? AND json_extract(summary,'$.state')='published'",
                                       (stream,)).fetchone(),"Unexpected G05 publication")
    passed("catchup-post",seconds=time.monotonic()-start,records=48,groups=2,lag=0,cuts=after)


if __name__=="__main__":
    with owner("catchup"):
        run(sys.argv[1:]==["apply"])
