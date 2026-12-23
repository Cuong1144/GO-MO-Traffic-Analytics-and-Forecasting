"""Read-only checkpoint. Never starts a distro and never opens a live database."""
from datetime import datetime
import json
from pathlib import Path
import re
import sys
import time
from lambda2.p6.review import BASE,original,progress
from . import timing


def state(trial):
    if not re.fullmatch("p7[a-z][a-z0-9]{0,6}",trial):
        raise ValueError("Invalid trial")
    out = BASE/trial
    def load(name):
        path = out/(name+".json")
        return json.loads(path.read_bytes()) if path.exists() else {}
    pre = load("00-preflight")
    observed = load("progress")
    stages = {}
    for name in ("01-prepare","02-w1","02-timing","02-aligned","03-forecast","04-archive","comparison","05-batch",
                 "06-snapshot","07-raw","08-jobs","09-rehearsal"):
        data = load(name)
        if data:
            assert data["run"]==trial and data["clock"]==pre["clock"]
            stages[name] = data["status"]
    phase = "WAIT"
    if "09-rehearsal" in stages:
        phase = "REHEARSAL_COMPLETE"
    elif (out/"stop").exists() or any((out/name).is_file() and (out/name).stat().st_size
                                      for name in ("follow-error.log","host-error.log","interruptions.jsonl")):
        phase = "CHECK"
    elif "02-w1" in stages:
        phase = "W1_COMPLETE"
    elif observed:
        phase = "RECENT_W1_SAMPLE" if time.time()-observed["at"]<130 else "STALE"
    forecast = out/"forecasts.jsonl"
    minutes = out/"w1.jsonl"
    prepared = min(60,len(minutes.read_bytes().splitlines())) if minutes.is_file() else 0
    if phase=="WAIT" and prepared:
        phase = "PREPARING" if time.time()-minutes.stat().st_mtime<150 else "STALE"
    if phase=="W1_COMPLETE" and (out/"stages.log").is_file():
        stage = (out/"stages.log").read_text().strip().splitlines()[-1].split()[-1]
        phase = "LAST_STAGE_"+stage.upper()
    checks = {}
    handoffs = {}
    if observed and pre.get("clock")=="wall":
        try:
            checks = timing.w1(out,timing.records(BASE/"p6/fast.jsonl"),"02-w1" in stages)
            path = out/"handoff-checks.jsonl"
            if path.exists() or "09-rehearsal" in stages:
                handoffs = timing.handoffs(timing.records(path),"09-rehearsal" in stages)
        except (KeyError,IndexError,ValueError,OSError) as exc:
            phase = "CHECK"
            checks["error"] = str(exc)
    http = timing.records(out/"http.jsonl") if (out/"http.jsonl").is_file() else []
    if any(row["errors"] for row in http) or any(v!="PASS" for v in stages.values()):
        phase = "CHECK"
    return dict(trial=trial,mode=pre.get("clock"),state=phase,passed=stages,w1_check=checks,handoffs=handoffs,
                archives=load("04-archive").get("retained_ids"),comparison_delta=load("comparison").get("delta"),
                timer_receipts=len(load("08-jobs").get("timers",[])),
                closed_http_sessions=len(http),closed_http_requests=sum(r["count"] for r in http),
                closed_http_errors=[err for r in http for err in r["errors"]],
                prepared=prepared,minutes=observed.get("minutes"),errors=observed.get("errors"),
                requests=load("02-w1").get("requests",observed.get("http")),
                first_possible_w1_end=datetime.fromtimestamp(observed["started"]+3600).astimezone().isoformat()
                if observed and pre.get("clock")=="wall" else None,
                forecasts=len({json.loads(l)["fid"] for l in forecast.read_bytes().splitlines() if l.endswith(b"}")})
                if forecast.exists() else 0,batch=load("batch-progress"),promote=False)


def supplemental():
    results = {}
    for folder,file in (("p7day","02-day"),("p7proof","01-archive"),("p7proof","02-scanner"),
                        ("p7proof","03-check")):
        path = BASE/folder/(file+".json")
        if path.exists():
            doc = json.loads(path.read_bytes())
            results[folder+"/"+file] = {k:doc[k] for k in
                ("status","rows","hours","differences","sensors","reordered","missing","reopened","elapsed_24h")
                if k in doc}
    return results


if __name__=="__main__":
    print(json.dumps(dict(checked=datetime.now().astimezone().isoformat(),original=original(),t06=progress(),
          trials=[state(x) for x in (sys.argv[1:] or ["p7a","p7c","p7d","p7e","p7x"])],
          supplemental=supplemental(),authority="V1",promotion="HOLD"),indent=2))
