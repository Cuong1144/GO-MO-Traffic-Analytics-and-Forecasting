"""Entry points used only by gomo-v2 units in the replay environment."""
from contextlib import closing
import fcntl
import json
import os
import runpy
import sqlite3
import sys
import time

from M12 import admin, clients
from M17 import monitor, state
from lambda2.routing import BASE, DB, DASH, HDFS, HIVE, PREVIEW, STATUS, TOPICS, GROUP_IDS, PORT, refs
from lambda2.routing import state as group_state


def check_scope():
    if (os.getenv("WSL_DISTRO_NAME") != "GO-MO-P0" or set(clients.TOPICS) != set(TOPICS.values())
            or {k:r.group_id for k,r in clients.GROUPS.items()} != GROUP_IDS):
        raise RuntimeError("Refusing to use the original installation")
    for path in [BASE, STATUS, PREVIEW, *DB.values()]:
        if path.resolve() != path:
            raise RuntimeError("Redirected V2 path")


def sample(client):
    # Kafka is sampled before SQLite. A running worker can pass the previous
    # high watermark while M17 is resolving ages. Never combine those two cuts.
    for attempt in range(3):
        report = monitor.snapshot(client, [p for p in set(DB.values()) if p.exists()])
        if not any(r.get("local_next",0)>r["end"] or "unknown_age" in r["alerts"]
                   for r in report["partitions"]):
            break
    report["sample_attempts"] = attempt+1
    report["interval_ms"] = 3000
    for r in report["partitions"]:
        local = r.get("local_next", 0)
        if r["committed"] is None and (r["end"] or local):
            r["alerts"].append("missing_commit")
        if local < (r["committed"] or 0) and "state_behind" not in r["alerts"]:
            r["alerts"].append("state_behind")
        if local > r["end"]:
            r["alerts"].append("local_ahead")
    report["alerts"] = [f"{r['branch']} p{r['partition']} {a}"
                        for r in report["partitions"] for a in r["alerts"]]
    report["alerts"].extend(f"{f['branch']} {f['reason']}" for f in report["faults"])
    plan = BASE/"modes.json"
    wanted = refs(json.loads(plan.read_bytes())["modes"] if plan.exists() else [])
    report["groups"] = {}
    for g in GROUP_IDS:
        rows = [r for r in report["partitions"] if r["branch"]==g]
        active = all(r["status"]=="STABLE" for r in rows)
        warming = not any(s["branch"]=="G06" and s["finished"] for s in report["sinks"])
        label = group_state(g, wanted, active, rows, warming)
        if any(f["branch"]==g for f in report["faults"]):
            label = "error"
        report["groups"][g] = label
    return report


def watch():
    client = admin.connect()
    while True:
        try:
            report = sample(client)
        except Exception as exc:
            report = dict(at_ms=state.now(), interval_ms=3000, alerts=[str(exc)],
                          partitions=[], unavailable=["kafka"], faults=[])
        tmp = STATUS.with_suffix(".tmp")
        tmp.write_text(json.dumps(report))
        tmp.replace(STATUS)
        time.sleep(3)


def tick():
    """P1 G08 drill: pin all W2 bytes and offsets, without publishing an hourly marker."""
    from M11 import store
    from confluent_kafka import TopicPartition
    path = DB["G08"]
    path.parent.mkdir(exist_ok=True)
    store.initialize(path)
    with closing(store.connect(path)) as db, closing(clients.consumer("G08")) as client:
        db.execute("CREATE TABLE IF NOT EXISTS pending(p,off,k,payload,PRIMARY KEY(p,off))")
        deadline = time.monotonic()+60
        targets = None
        while time.monotonic()<deadline:
            records = client.consume(1000,timeout=1)
            assigned = client.assignment()
            if not assigned and not records:
                continue
            if {t.partition for t in assigned} != {0,1,2}:
                raise RuntimeError("G08 needs a single owner")
            if targets is None:
                targets = {t.partition: client.get_watermark_offsets(t,timeout=5) for t in assigned}
                state.guard(db, "G08", client, assigned, targets)
            saved = state.positions(db,"G08")
            updates = {}
            with db:
                for msg in records:
                    if msg.error() or msg.topic()!=TOPICS["QUARTER"]:
                        raise ValueError("Invalid G08 record")
                    p, off = msg.partition(), msg.offset()
                    updates[p] = off+1
                    if off < saved.get(p, 0):
                        continue
                    if off != saved.get(p,0):
                        raise ValueError("G08 offset gap")
                    db.execute("INSERT INTO pending VALUES(?,?,?,?)",(p,off,msg.key(),msg.value()))
                    state.record(db,"G08",p,off,json.loads(msg.value()))
                    saved[p] = off+1
            if updates:
                parts = [TopicPartition(TOPICS["QUARTER"], p, n) for p,n in updates.items()]
                if any(tp.error for tp in client.commit(offsets=parts, asynchronous=False)):
                    raise RuntimeError("G08 commit failed")
            committed = {tp.partition:tp.offset for tp in client.committed(assigned,timeout=5)}
            if all(committed[p] >= high for p,(_,high) in targets.items()):
                return
        raise TimeoutError("G08 did not catch up")


def main(name, *args):
    check_scope()
    if name == "M17":
        return watch()
    if name == "G08":
        with (BASE/"locks/g08").open("a") as lock:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            return tick()
    if name == "publish":
        stream, minutes = args
        sys.argv = ["M13","simulate","--stream",stream,"--minutes",minutes,"--sensors","12",
                    "--start","2022-01-10T10:00","--speed","300","--preview",str(PREVIEW)]
        module = "M13.producer"
    elif name=="M11":
        sys.argv = ["M11","--read-only","--port",str(PORT),"--db",str(DASH),
                    "--monitor",str(STATUS),"--raw-preview",str(PREVIEW)]
        module = "M11.realtime"
    else:
        module = clients.GROUPS[name].module + ".worker"
        sys.argv = [module, *([] if name=="G05" else [name]), "--db",str(DB[name])]
        if name in ("G01","G06","G07"):
            sys.argv.extend(["--raw-root",HDFS+"/raw","--forecast-root",HDFS+"/forecast","--database",HIVE])
    runpy.run_module(module,run_name="__main__")


if __name__=="__main__":
    main(*sys.argv[1:])
