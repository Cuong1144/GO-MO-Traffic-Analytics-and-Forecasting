"""Rebuild the P7 replay ledger in a new private database and exercise reversal."""
from contextlib import closing
import json
import sqlite3
from time import monotonic
from lambda2.p7.ledger import Ledger, STEPS
from .limits import expiry, require


def copy_db(source,target):
    require(source.is_file() and not target.exists() and target.resolve()==target,"Snapshot scope")
    with closing(sqlite3.connect(source.as_uri()+"?mode=ro",uri=True)) as src,closing(sqlite3.connect(target)) as dst:
        src.backup(dst)
        require(dst.execute("PRAGMA integrity_check").fetchall()==[("ok",)],"Damaged backup")


def rehearse(work,stream,forward,reverse):
    require(forward["run"]==reverse["run"]=="p7x" and forward["clock"]==reverse["clock"]=="replay" and
            reverse["switches"][:7]==forward["switches"] and len(reverse["switches"])==14
            and len(forward["accepted"])==7 and forward["checkpoints"]==reverse["checkpoints"],"Ledger input")
    path = work/"ledger.sqlite"
    require(not path.exists(),"Fresh ledger required")
    ledger = Ledger(path,stream,"replay")
    evidence = {r["feature"]:json.loads(r["evidence"]) for r in forward["accepted"]}
    steps = []
    for i,r in enumerate(reverse["switches"]):
        start = monotonic()
        name = (STEPS+STEPS[::-1])[i]
        target = "v2" if i<7 else "v1"
        require((r["gen"],r["feature"],r["owner"],r["stream"])==(i+1,name,target,stream),"Order or scope")
        proof = json.loads(r["proof"])
        if i==7:
            copy_db(path,work/"standby.sqlite")
            ledger = Ledger(work/"standby.sqlite",stream,"replay")
            require(ledger.read()==(7,dict.fromkeys(STEPS,"v2"),{}),"Bad restore")
            try:
                ledger.change(i,name,r["minute"],target,dict(proof,pending=1),dict(proof,pending=1),"busy")
            except ValueError as ex:
                require(str(ex)=="unsafe handoff","Unexpected drain failure")
            else:
                raise ValueError("Pending accepted")
        # Replay persisted proof, not a live second writer.
        gen = ledger.change(i,name,r["minute"],target,proof,json.loads(r["proof"]),"P8 private replay")
        if i<7:
            for c in forward["checkpoints"]:
                if c["gen"]==gen:
                    ledger.checkpoint(gen,c["name"],json.loads(c["value"]))
            ledger.approve(gen,name,evidence[name])
        actual,owners,frozen = ledger.read()
        require(actual==gen and owners[name]==target and not frozen,"Unexpected route")
        steps.append(dict(feature=name,owner=target,gen=gen,seconds=monotonic()-start))
    require(owners==dict.fromkeys(STEPS,"v1") and ledger.export()["checkpoints"]==forward["checkpoints"],
            "Recovery checkpoint drift")
    return dict(steps=steps,pending_rejected=True,checkpoints=len(forward["checkpoints"]),scope="replay")


def simulate(scope,windows,now):
    # Policy fixtures only. No deletion list, path or operational clock change.
    base = dict(stream=scope,kind="temporary",verified=True,backup_verified=True,pending=False,
                retry=False,open_window=False,fallback_needed=False,dedup_until=now-1,expires=now-1)
    rows = [dict(base,kind="history") for _ in range(windows)]
    rows.extend(dict(base,**changes) for changes in (
        dict(pending=True),dict(retry=True),dict(open_window=True),dict(fallback_needed=True),
        dict(verified=False),dict(backup_verified=False),dict(dedup_until=now),
        dict(expires=now),dict(stream="other"),{}))
    return expiry(rows,scope,now)
