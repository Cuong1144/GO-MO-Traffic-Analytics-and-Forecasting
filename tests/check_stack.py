"""Read-only snapshots and restart assertions for the GO-MO stack."""
import argparse
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3
from urllib.request import urlopen

from M17.monitor import DEFAULT_DBS


def capture():
    dbs = {}
    for path in DEFAULT_DBS:
        with closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True)) as db:
            db.execute("BEGIN")
            assert db.execute("PRAGMA quick_check").fetchone()[0]=="ok"
            tables = {}
            for name, in db.execute("SELECT name FROM sqlite_master WHERE type='table'"):
                table = '"' + name.replace('"','""') + '"'
                rows = sorted(hashlib.sha256(repr(row).encode()).digest()
                              for row in db.execute("SELECT * FROM "+table))
                tables[name] = dict(rows=len(rows), sha256=hashlib.sha256(b"".join(rows)).hexdigest())
            dbs[str(path)] = dict(inode=path.stat().st_ino, tables=tables)
    with urlopen("http://127.0.0.1:8767/api/status",timeout=5) as response:
        data = json.load(response)
    monitor = data["monitor"]
    assert not monitor["stale"] and not monitor["alerts"] and not monitor["unavailable"]
    assert len(monitor["partitions"])==21 and all(p["lag"]==0 for p in monitor["partitions"])
    return dict(databases=dbs, dashboard=data)


def compare(folder):
    def load(name):
        return json.loads((folder/(name+".json")).read_bytes())
    start, repeat, stop, restart = map(load, ("start","repeat","stop","restart"))
    assert start["ready"] and repeat["ready"] and restart["ready"] and stop["stopped"]
    assert not load("blocked")["ready"]
    assert all(s["pid"]==0 and s["state"]=="inactive" for s in stop["services"].values())
    assert start["services"]==repeat["services"] and start["groups"]==repeat["groups"]
    assert all(g["ok"] and len(g["members"])==1 and g["partitions"]==[0,1,2]
               for s in (start,repeat,restart) for g in s["groups"].values())
    before, after = map(load, ("state-before","state-after"))
    assert before["databases"]==after["databases"]
    a,b = before["dashboard"],after["dashboard"]
    assert a["observed"]["latest"] and a["observed"]==b["observed"] and a["w3"]==b["w3"]
    def positions(api):
        return sorted((p["branch"],p["partition"],p["committed"],p.get("local_next"),p["end"])
                      for p in api["monitor"]["partitions"])
    assert positions(a)==positions(b)
    assert a["monitor"]["at_ms"]<b["monitor"]["at_ms"]
    assert all(any(w["branch"]==code for w in b["monitor"]["windows"]) for code in ("G03","G04","G05"))
    result = dict(status="PASS",unchanged_databases=len(after["databases"]),
                          offsets=positions(b),same_pids_on_repeat=True, windows=len(b["monitor"]["windows"]),
                          latest=b["observed"]["latest"]["marker"],monitor_ms=b["monitor"]["at_ms"])
    if (folder/"continued-state.json").exists():
        continued = load("continued-state")
        api = continued["dashboard"]
        assert api["monitor"]["at_ms"]>b["monitor"]["at_ms"]
        assert api["observed"]["stream"]==b["observed"]["stream"]
        assert api["observed"]["latest"]["marker"]!=result["latest"]
        prior = {(w["branch"],w["stream"],w["stamp"]):w for w in b["monitor"]["windows"]}
        closed = [w for w in api["monitor"]["windows"] if w["finished"] and
                  (w["branch"],w["stream"],w["stamp"]) in prior and
                  not prior[w["branch"],w["stream"],w["stamp"]]["finished"]]
        assert {"G03","G04"} <= {w["branch"] for w in closed}
        for g,p,n,local,end in positions(api):
            assert n==end==(local or 0)
        totals = {g:sum(p["committed"] for p in api["monitor"]["partitions"] if p["branch"]==g)
                  for g in start["groups"]}
        result.update(continued_offsets=totals,continued_latest=api["observed"]["latest"]["marker"],
                      resumed_windows=[(w["branch"],w["stamp"]) for w in closed])
    print(json.dumps(result,indent=2))


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--compare",type=Path)
    args = parser.parse_args()
    if args.compare:
        compare(args.compare)
    else:
        print(json.dumps(capture(),indent=2))
