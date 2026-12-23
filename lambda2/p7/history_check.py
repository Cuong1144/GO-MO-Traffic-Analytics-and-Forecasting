"""Use P7day as an independent control. Never route this stream to the simulator."""
from datetime import date
from zoneinfo import ZoneInfo
from hashlib import sha256
import json
from .day_grid import METRICS,compare_grid,hours
from .timing import check

SCOPE = "history_p7day"


def fingerprint(doc):
    return sha256((json.dumps(doc,sort_keys=True,separators=(",",":"),allow_nan=False)+"\n").encode()).hexdigest()


def read_control(out,check_file=True):
    def get(name):
        return json.loads((out/(name+".json")).read_bytes())
    src,grid,report,a,b = [get(k) for k in ("source","01-grid","02-day","reference","hive")]
    check(all(doc["run"]=="p7day" and doc["clock"]=="replay" and doc["scope"]==SCOPE
              for doc in (grid,report,a,b)),"History scope changed")
    check(grid["status"]==report["status"]=="PASS" and grid["orc"]==report["orc"] and
          report["differences"]==0 and not grid["missing_metadata"],"History proof")
    check(src["day"]==a["day"]==b["day"]==report["day"] and src["timezone"]=="Europe/Madrid" and
          src["sha"]==a["source"]==b["source"]==report["source"],"History origin")
    if check_file:
        check(sha256((out/"day.csv").read_bytes()).hexdigest()==src["sha"],"CSV changed")
    dates = hours(date.fromisoformat(src["day"]),ZoneInfo("Europe/Madrid"))
    sensors = grid["sensors"]
    check((dates.start,dates.stop,len(dates))==(report["start"],report["end"],report["hours"]) and
          len(dates)==grid["hours"]==24 and sensors==report["sensors"] and
          sensors*len(dates)*4==grid["rows"]==src["rows"]==report["rows"],"Grid drift")
    totals = a["totals"]
    compare_grid(b["totals"],totals)
    check(fingerprint(totals)==report["digest"] and set(totals)=={"DAY",*map(str,dates)},"History hash")
    for k in METRICS:
        values = [totals[str(h)][k] for h in dates]
        check(all(r[0]==4*sensors for r in values),"Sensor count")
        daily = [sum(x for x in column if x is not None) if any(x is not None for x in column) else None
                 for column in zip(*values,strict=True)]
        check(daily==totals["DAY"][k],"Day sum")
    return report,totals


def compare_hour(out,expected,h):
    report,totals = read_control(out,False)
    check(report==expected and str(h) in totals,"Changed hourly source")
    return dict(scope=report["scope"],hour=h,rows=report["sensors"]*4,sha=fingerprint(totals[str(h)]))
