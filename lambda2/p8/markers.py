"""Read metadata only for the historic quarter-hour coordinator's expected inputs."""
from collections import Counter
from datetime import datetime, timezone, timedelta
from email.utils import parsedate_to_datetime
import json
import os
import re
import sys
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import urlopen
from zoneinfo import ZoneInfo

from .preflight import scope
from .limits import require


def paths(nominal):
    at = parsedate_to_datetime(nominal).astimezone(timezone.utc)
    window = at.replace(minute=0,second=0,microsecond=0)-timedelta(hours=1)
    part = "year=%Y/month=%m/day=%d/hour=%H"
    return ("/gomo/oozie/m07/ready/"+window.strftime(part)+"/_READY",
            "/gomo/raw/traffic/"+window.astimezone(ZoneInfo("Europe/Madrid")).strftime(part)+"/traffic-flume.csv")


def exists(path):
    url = "http://127.0.0.1:19870/webhdfs/v1"+quote(path)+"?op=GETFILESTATUS&user.name=gomo"
    try:
        with urlopen(url,timeout=8) as r:
            return json.load(r)["FileStatus"]["type"]=="FILE"
    except HTTPError as ex:
        if ex.code==404 and json.load(ex)["RemoteException"]["exception"]=="FileNotFoundException":
            return False
        raise


def inspect(run):
    require(os.environ.get("WSL_DISTRO_NAME")=="GO-MO-P0","Clone only")
    folder = scope(run)
    schedule = json.loads((folder/"coordinator.json").read_bytes())
    job, = [j for j in schedule["jobs"] if j["name"]=="gomo-quarter-hour"]
    require(re.fullmatch(r"[0-9]+-[0-9]+-oozie-gomo-C",job["id"]),"Coordinator ID")
    url = "http://127.0.0.1:11000/oozie/v2/job/"+job["id"]+"?user.name=gomo&len=200&order=desc"
    with urlopen(url,timeout=10) as r:
        actions = json.load(r)["actions"]
    require(Counter(a["status"] for a in actions)==job["states"] and len(actions)<200,"Changed action inventory")
    cache,rows = {},[]
    for a in actions:
        marker,raw = paths(a["nominalTime"])
        for path in (marker,raw):
            if path not in cache:
                cache[path] = exists(path)
        rows.append(dict(action=a["actionNumber"],state=a["status"],nominal=a["nominalTime"],
                         missing_matches=marker in (a.get("missingDependencies") or ""),
                         marker=marker,raw=raw,has_marker=cache[marker],has_raw=cache[raw]))
    summary = {}
    for state in sorted(job["states"]):
        group = [r for r in rows if r["state"]==state]
        summary[state] = dict(actions=len(group),hours=len({r["marker"] for r in group}),
            marker_present=sum(r["has_marker"] for r in group),raw_present=sum(r["has_raw"] for r in group),
            reported_missing_matches=sum(r["missing_matches"] for r in group))
    return dict(at=datetime.now(timezone.utc).isoformat(),job=job["id"],summary=summary,actions=rows,retire=False)


if __name__=="__main__":
    run, = sys.argv[1:]
    data = inspect(run)
    with (scope(run)/"markers.json").open("x") as f:
        json.dump(data,f,indent=2)
    print(data["summary"])
