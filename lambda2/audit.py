"""Cross-check V1 vs V2 broker events through the recorded observation interval."""
from collections import Counter
from datetime import datetime
import json
import os
from pathlib import Path
import re
import sys


def audit(folder):
    if os.getenv("WSL_DISTRO_NAME") != "GO-MO-P0":
        raise ValueError("Run on the P0 clone")
    samples = json.loads((folder/"watch.json").read_bytes())["samples"]
    start, end = samples[0]["t"], samples[-1]["t"]
    before = json.loads((folder/"before.json").read_bytes())
    after = json.loads((folder/"after.json").read_bytes())
    if before!=after or not (folder/"pass.json").is_file():
        raise ValueError("Missing lifecycle evidence")
    counts = Counter()
    stamps = []
    for path in Path("/var/log/gomo/kafka").glob("server.log*"):
        with path.open(errors="replace") as fp:
            for line in fp:
                match = re.match(r"^\[([\d:, -]+)\].*Preparing to rebalance group (\S+) ",line)
                if not match:
                    continue
                stamp = datetime.strptime(match[1],"%Y-%m-%d %H:%M:%S,%f").timestamp()
                stamps.append(stamp)
                if start <= stamp <= end:
                    counts[match[2]] += 1
    v1 = {name: counts[name] for name in before["baseline"]["groups"]}
    v2 = {f"gomo-v2-g{i:02d}": counts[f"gomo-v2-g{i:02d}"] for i in range(1,9)}
    proof = dict(start=start,end=end,v1=v1,v2=v2)
    print(proof)
    if min(stamps)>start or any(v1.values()) or not all(v2.values()):
        raise RuntimeError("Unexpected group changes or incomplete evidence")
    (folder/"broker.json").write_text(json.dumps(proof,indent=2))


if __name__=="__main__":
    audit(Path(sys.argv[1]))
