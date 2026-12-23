"""Check live automatic discovery and replay a final G03 minute in an in-memory copy."""
import argparse
from contextlib import closing
import json
from pathlib import Path
import sqlite3
from urllib.request import urlopen

from M11 import comparison, store
from M14 import windows


def check(db, stream, folder):
    with urlopen("http://127.0.0.1:8767/api/status?stream="+stream,timeout=10) as response:
        live = json.load(response)
    (folder/"api2.json").write_text(json.dumps(live,indent=2)+"\n")
    latest = live["comparisons"][0]
    assert latest["state"]=="match" and latest["delta"]==0
    assert latest["source"]["source_version"]==latest["direct"]["source_version"]
    assert latest["direct"]["minutes"]==60 and latest["source"]["stream_id"]==stream
    before = folder/"api1.json"
    if before.exists():
        first = json.loads(before.read_bytes())
        assert first["observed"]==live["observed"] and first["comparisons"][0]["version"]==latest["version"]
    # Only mutate the disposable copy. Reconstruct the state before the final W1 close.
    day = latest["hour_madrid"][:10]
    end = int(windows.instant(latest["hour_madrid"]).timestamp()/60)+60
    last = windows.timestamp(end-1).isoformat()
    def totals():
        return list(map(tuple,db.execute("SELECT * FROM observed_total WHERE stream=? AND day=? ORDER BY sid",
                                         (stream,day))))
    original = totals()
    assert db.execute("SELECT latest FROM m14_clock WHERE stream=? AND branch='G03'",(stream,)).fetchone()[0]==end-1
    with db:
        db.execute("DELETE FROM verified_hour")
        db.execute("DELETE FROM observation WHERE stream=? AND event=?",(stream,last))
        db.execute("DELETE FROM minute_batch WHERE stream=? AND event=?",(stream,last))
        db.execute("DELETE FROM observed_total WHERE stream=? AND day=?",(stream,day))
        db.execute("""INSERT INTO observed_total SELECT stream,?,sid,count(*),coalesce(sum(flow),0),count(flow),
                   coalesce(sum(occupancy),0),count(occupancy),coalesce(sum(speed),0),count(speed)
                   FROM observation WHERE stream=? GROUP BY stream,sid""",(day,stream))
        db.execute("""INSERT INTO observed_total SELECT stream,day,-1,sum(samples),sum(flow_sum),sum(flow_n),
                   sum(occupancy_sum),sum(occupancy_n),sum(speed_sum),sum(speed_n) FROM observed_total
                   WHERE stream=? AND day=? GROUP BY stream,day""",(stream,day))
        db.execute("UPDATE m14_clock SET boundary=? WHERE branch='G03' AND stream=?",(end-1,stream))
    comparison.discover(db,set())
    comparison.refresh(db)
    pending = comparison.comparisons(db,stream)[0]
    assert pending["direct"]["minutes"]==59 and pending["state"]=="waiting" and pending["delta"] is None
    windows.close(db,"G03",None)
    comparison.refresh(db)
    assert comparison.comparisons(db,stream)==live["comparisons"] and totals()==original
    comparison.discover(db,set())
    windows.close(db,"G03",None)
    comparison.refresh(db)
    assert comparison.comparisons(db,stream)==live["comparisons"] and totals()==original
    result = dict(status="PASS",live=latest,minutes_before_close=59,reload_unchanged=True,
                  day_samples=live["observed"]["day_metrics"]["samples"],checked_after_restart=before.exists())
    (folder/"acceptance.json").write_text(json.dumps(result,indent=2)+"\n")
    print("PASS",stream,latest["hour_madrid"],latest["direct"]["passages"],latest["delta"])


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stream")
    parser.add_argument("--evidence",type=Path,required=True)
    args = parser.parse_args()
    args.evidence.mkdir(parents=True,exist_ok=True)
    with closing(sqlite3.connect("file:/var/lib/gomo/m16/dashboard.sqlite?mode=ro",uri=True)) as src, \
            closing(store.connect(":memory:")) as db:
        src.backup(db)
        check(db,args.stream,args.evidence)
