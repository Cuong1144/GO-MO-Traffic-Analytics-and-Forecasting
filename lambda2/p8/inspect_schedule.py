"""Read-only Oozie action summary. Persist counts only, never the job config."""
from collections import Counter
from datetime import datetime, timezone
import json
import os
import re
import sys
from urllib.request import urlopen
from .preflight import scope
from .limits import require


def inspect(run):
    require(os.environ.get("WSL_DISTRO_NAME")=="GO-MO-P0","Clone only")
    folder = scope(run)
    before = json.loads((folder/"start.json").read_bytes())
    rows = before["result"]["schedules"]["coordinators"]
    result = []
    for row in rows:
        name = row["coordJobId"]
        require(re.fullmatch("[a-zA-Z0-9_-]+",name),"Unexpected job ID")
        url = "http://127.0.0.1:11000/oozie/v2/job/"+name+"?user.name=gomo&len=200&order=desc"
        with urlopen(url,timeout=15) as response:
            data = json.load(response)
        actions = data["actions"]
        states = Counter(a["status"] for a in actions)
        require(len({a["actionNumber"] for a in actions})==len(actions),"Duplicate action")
        waiting = [a for a in actions if a["status"]=="WAITING"]
        result.append(dict(id=name,name=row["coordJobName"],status=data["status"],end=data["endTime"],
                           returned=len(actions),limit=200,states=states,
                           waiting_with_missing_input=sum(bool(a.get("missingDependencies")) for a in waiting)))
    return dict(at=datetime.now(timezone.utc).isoformat(),jobs=result,retire=False)


if __name__=="__main__":
    run, = sys.argv[1:]
    out = inspect(run)
    with (scope(run)/"coordinator.json").open("x") as f:
        json.dump(out,f,indent=2)
    print(out)
