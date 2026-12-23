"""Correlate the two trial logs with Windows lid observations on the same host clock."""
from datetime import datetime
import json
import sys
import time
from .lid import OUT,T,P
from .timing import records
from lambda2.p8.prepare import collect


def local(at):
    return datetime.fromtimestamp(at).astimezone().isoformat(timespec="seconds")


def interval(samples,reopened):
    # Do not count progress first seen at reopen, or a callback delayed by suspend.
    first,last = samples[0],samples[-1]
    end = reopened["at"] if reopened else last["at"]
    timeline = samples+([reopened] if reopened else [])
    gaps = [b["at"]-a["at"] for a,b in zip(timeline,timeline[1:])]
    inside = [r for r in samples if r["observed"]<end or not reopened]
    def increments(key):
        values = [s[key] for s in inside if s.get(key) is not None]
        return sum(x!=y for x,y in zip(values,values[1:]))
    t06 = increments("minute")
    p7 = sum(increments(k) for k in ("w1","batch","forecast"))
    state = "INSUFFICIENT"
    if (any(s["observed"]-s["at"]>2 or s.get("probe_error") or s.get("errors")
            or s.get("batch_errors") or s.get("power") is not True for s in timeline)
            or any(g<=0 or g>20 for g in gaps)):
        state = "CHECK"
    elif not reopened:
        state = "STILL_CLOSED"
    elif (t06 and p7 and increments("probe")>=2 and
          all(b["minute"]>=a["minute"] and (b.get("w1") or 0)>=(a.get("w1") or 0)
              and a.get("probe") and b.get("probe") and 0<b["probe"]-a["probe"]<=60
              for a,b in zip(timeline,timeline[1:]))):
        state = "BOTH_ADVANCED_WHILE_CLOSED"
    return dict(start=local(first["at"]),end=local(end) if reopened else None,
                seconds=round(end-first["at"],1),samples=len(inside),t06_changes=t06,p7_changes=p7,
                max_sample_gap_s=round(max(gaps,default=0),2),state=state)


def periods(rows):
    result,closed = [],[]
    for row in rows:
        if row["lid"]=="closed":
            closed.append(row)
        elif closed:
            result.append(interval(closed,row))
            closed = []
    if closed:
        result.append(interval(closed,None))
    return result


def report():
    data = collect()
    now = time.time()
    lid = records(OUT/"lid.jsonl")
    power = records(T/"power.jsonl")
    heartbeats = [r for r in power if r["event"]=="heartbeat"]
    changes = [r for r in lid if r["event"]=="sensor"]
    intervals = periods(lid)
    result = {key:data[key] for key in ("checked","t06","p7","decision","original","incidents")}
    result["lid"] = dict(since=local(lid[0]["at"]),last=local(lid[-1]["at"]),current=lid[-1]["lid"],
                         recently_sampled=0<=now-lid[-1]["at"]<45,
                         sensor_events=len(changes),intervals=intervals)
    result["power"] = dict(heartbeats=len(heartbeats),last=local(power[-1]["at"]),
                           last_protected=power[-1].get("protected"),alerts=[
                               r for r in power if r["event"] not in ("active","heartbeat")
                               or r.get("protected") is False])
    result["monitor_positions"] = len(data["monitor"]["positions"])
    result["t06_audit"] = "final" if (T/"07-audit.json").exists() else "interim"
    audit = json.loads((T/("07-audit.json" if result["t06_audit"]=="final" else "interim.json")).read_bytes())
    result["audit_blockers"] = audit.get("blockers",[])
    return result


if __name__=="__main__":
    text = json.dumps(report(),indent=2,ensure_ascii=True)
    if sys.argv[1:]==["--save"]:
        path = OUT/datetime.now().strftime("review-%Y%m%d-%H%M%S.json")
        with path.open("x",encoding="utf8") as f:
            f.write(text)
        print(path)
    else:
        print(text)
