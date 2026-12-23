"""Laptop P7. Keep real W1 and event-time rehearsal as two separate evidence sets."""
from .recheck import replay
from .timing import w1,handoffs,check
from .history_check import read_control,compare_hour,fingerprint
from lambda2.p6.review import BASE, read, lines


def replay_check():
    folder = BASE/"p7x"
    result = replay(folder)
    def receipt(label):
        doc = read(folder/(label+".json"))
        check(doc["run"]=="p7x" and doc["clock"]=="replay" and doc["status"]=="PASS",label)
        return doc
    forecast = receipt("03-forecast")
    ids = forecast["ids"]
    archive = receipt("04-archive")
    batch = receipt("05-batch")
    check(ids==archive["ids"]==batch["ids"] and len(set(ids))==5 and
          ids[0]==receipt("01-prepare")["old"] and archive["hive"] and archive["retry"] and
          archive["duplicate_replay"] and archive["grid"]==["53268","15","180","4439"],"Archive or history")
    events = lines(folder/"forecasts.jsonl")
    start = lines(BASE/"p6/fast.jsonl")[0]["t"]
    check(len(events)==4 and all((row["t"],row["fid"],row["rows"])==
          (start+180+i*15,ids[i+1],53268) for i,row in enumerate(events)), "Forecast sequence")
    day = read(folder/"day.json")
    t = day["start"]
    check(day["run"]=="p7x" and day["clock"]=="replay" and day["end"]==batch["end"]==t+1440
          and batch["hours"]==24 and batch["late_recovered"] and batch["late"]==t+420 and
          batch["midnight"] and len(day["source_hours"])==3 and day["repeated"]==8 and
          fingerprint(day["totals"])==batch["digest"],"Invalid day evidence")
    check([(r["h"],r["through"]) for r in lines(folder/"batch.jsonl")]==
          [(t+i*60,i+1) for i in range(24) if i!=7],"Late hour not recovered")
    report,_ = read_control(BASE/"p7day")
    pairs = [compare_hour(BASE/"p7day",report,h) for h in range(report["start"],report["end"],60)]
    proof = read(BASE/"p7proof/03-check.json")
    check(proof["status"]=="PASS" and len(pairs)==24 and proof["control"]==pairs,"Independent day control")
    return dict(**result,forecasts=4,history_ids=5,hours=24,source_hours=3,late_recovered=True,
                independent_day=report["day"],independent_rows=report["rows"],elapsed_24h=False,promote=False)


def real_hour(out,initial):
    pre = read(out/"00-preflight.json")
    check(pre["run"]==out.name and pre["clock"]=="wall" and pre["status"]=="PASS"
          and pre["short_baseline"]==initial and pre["production"] is False,"W1 baseline")
    check(not any((out/name).exists() for name in ("interruptions.jsonl","stop")),"Interrupted W1")
    result = w1(out,lines(BASE/"p6/fast.jsonl"))
    check(len(lines(out/"w1.jsonl"))==120 and len(lines(out/"http.jsonl"))==1,"Unexpected sessions")
    checks = lines(out/"handoff-checks.jsonl")
    check(handoffs(checks)["generations"]==[1] and checks[0]["positions"]==initial["positions"],
          "Unexpected handoff or offset change")
    doc = read(out/"02-w1.json")
    check(doc["hour_boundary"] and doc["keys"]==60*4439 and doc["verified"] and doc["minutes"]==60,
          "Incomplete W1")
    return dict(run=out.name,clock="wall",seconds=doc["observed_s"],**result)


if __name__=="__main__":
    import json
    print(json.dumps(replay_check(),indent=2))
