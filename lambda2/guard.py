"""Verify recovery safety on a clone. A broker shutdown fault must be explained before retry."""
from datetime import datetime
import json
from pathlib import Path
import re
import sys

if __package__:
    from .restore import offsets
else:
    from restore import offsets


def positions(sample):
    if sample["unavailable"] or offsets(sample["partitions"]):
        raise ValueError("Unexplained offset or unavailable state")
    return sorted((r["branch"], r["partition"], r["committed"], r["end"]) for r in sample["partitions"])


def explain(saved, current, lines):
    old = positions(saved)
    if (saved["alerts"] or saved["faults"] or positions(current)!=old
            or any(n!=end for _,_,n,end in old)):
        raise ValueError("Last clean checkpoint differs")
    for line in lines:
        match = re.match(r"^\[([\d:, -]+)\].*Terminating process due to signal SIGTERM",line)
        if not match:
            continue
        stamp = int(datetime.strptime(match[1],"%Y-%m-%d %H:%M:%S,%f").timestamp()*1000)
        if 0 <= stamp-saved["at_ms"] <= 15000 and all(
                0 <= f["at_ms"]-stamp <= 10000 and "Failed to get watermark offsets" in f["reason"]
                and ("NOT_LEADER_FOR_PARTITION" in f["reason"] or "_UNKNOWN_PARTITION" in f["reason"])
                for f in current["faults"]):
            return dict(sigterm=line.strip(), positions=old, last_clean_ms=saved["at_ms"],
                        faults=current["faults"])
    raise ValueError("No matching broker shutdown. Do not restart")


def verify(folder):
    from M12 import admin
    from M17 import monitor
    restored = json.loads((folder/"restore.json").read_bytes())["kafka"]
    client = admin.connect()
    admin.check_topics(client,admin.TOPICS)
    current = monitor.snapshot(client,monitor.DEFAULT_DBS)
    # monitor.local visits a set of DB paths; its iteration order varies by process.
    def faults(report):
        return sorted(report["faults"], key=lambda f: f["branch"])
    if positions(current)!=positions(restored) or faults(current)!=faults(restored):
        raise ValueError("Recovery point changed")
    if current["faults"]:
        saved = json.loads(Path("/var/lib/gomo/m17/status.json").read_bytes())
        lines = (line for path in Path("/var/log/gomo/kafka").glob("server.log*")
                 for line in path.read_text(errors="ignore").splitlines() if "SIGTERM" in line)
        proof = explain(saved,current,lines)
        (folder/"shutdown.json").write_text(json.dumps(proof,indent=2))
        print("Retry only in clone. Check worker guard clears faults after assignment.",file=sys.stderr)


if __name__=="__main__":
    verify(Path(sys.argv[1]))
