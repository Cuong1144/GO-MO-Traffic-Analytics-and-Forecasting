"""Exercise real Kafka lag, crash before commit, replay, late delivery and both HDFS paths."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import uuid4

from M11 import store
from M12.admin import connect, create_topics, check_topics, end_offsets
from M12.clients import TOPICS, GROUPS, RAW, CLEAN, QUARTER, FORECAST
from M13.events import simulation, instant
from M13.producer import publish
from M14 import worker as windows
from M15 import worker as network
from M16 import worker as sinks
from M17 import monitor, state


def check(admin, prefix, folder, tmp):
    paths = {g:Path(tmp)/(g+".sqlite") for g in GROUPS}
    for g in ("G03","G05","G06"):
        paths[g] = Path(tmp)/"dashboard.sqlite"
    root = "/gomo/m17_checks/"+prefix[:-1]
    def run(g):
        args = ["--once","--db",str(paths[g])]
        if g in ("G03","G04","G05"):
            args += ["--stream","sim_m17","--through","2022-01-01T13:00"]
        if g == "G05":
            network.run(network.options(args+["--coverage","0.0001"]),prefix)
        elif g in ("G01","G06","G07"):
            sinks.run(sinks.options([g,*args,"--database",prefix[:-1],"--raw-root",root+"/raw",
                                     "--forecast-root",root+"/forecast"]),prefix)
        else:
            windows.run(windows.options([g,*args]),prefix)
        print("OK",g,flush=True)

    def capture(name, fraction=.8):
        report = monitor.snapshot(admin,paths.values(),fraction,prefix)
        (folder/(name+".json")).write_text(json.dumps(report,indent=2))
        return report

    def count(topic):
        return sum(end_offsets(admin,[prefix+topic]).values())

    start = instant("2022-01-01T10:00")
    publish(simulation([1001,1002,1003],start,180,"m17"),topic=prefix+RAW)
    flushed = windows.flush
    def interrupt(db,branch,writer,p):
        if db.execute("SELECT COUNT(*) FROM m14_queue").fetchone()[0]:
            raise InterruptedError("test crash after staging")
        flushed(db,branch,writer,p)
    try:
        with patch.object(windows,"flush",side_effect=interrupt):
            run("G02")
        raise AssertionError("Expected interruption")
    except InterruptedError:
        pass
    before = capture("interrupted",.000001)
    assert len(before["partitions"]) == 21
    assert sum(r["lag"] for r in before["partitions"] if r["branch"]=="G02")==540
    assert any("retention_time" in a for a in before["alerts"]),before["alerts"]
    run("G02")
    assert count(CLEAN)==540
    for g in ("G03","G04","G05","G06"):
        run(g)
    publish(simulation([1004],start,1,"m17"),topic=prefix+RAW)
    for g in ("G02","G03","G04"):
        run(g)
    assert count(CLEAN)==541 and count(QUARTER)==36 and count(FORECAST)==28
    with store.connect(paths["G04"]) as db:
        row = db.execute("""SELECT l.id,s.version FROM m17_late l JOIN m17_span s USING(branch,stream,stamp)
                            WHERE l.branch='G04'""").fetchone()
        correction = dict(stream_id="sim_m17",event_time=start.isoformat(),sensor_id=1004,valid_minutes=1)
        v = state.revise(db,*row,correction,"test late observation")
        assert state.revise(db,*row,correction,"test late observation")==v
    live = capture("serving")
    assert not live["faults"] and live["sinks"][0]["latency_ms"] < 3600000
    assert sum(r.get("late",0) for r in live["partitions"])==2
    for g in ("G01","G07"):
        run(g)
    report = capture("final")
    assert not report["alerts"] and all(r["lag"]==0 for r in report["partitions"])
    assert sum(r["records"] for r in report["raw_hdfs"])==541
    assert len(report["sinks"])==2 and all(r["work_ms"]>0 and r["latency_ms"]>0 for r in report["sinks"])
    assert any(s.get("inference_ms") for s in report["windows"])
    print("PASS",folder,flush=True)


def main():
    name = "m17_"+uuid4().hex[:12]
    prefix = name+"-"
    folder = Path("tests/runtime/m17")/name
    folder.mkdir(parents=True)
    print(folder,flush=True)
    admin = connect()
    topics = {prefix+t:cfg for t,cfg in TOPICS.items()}
    create_topics(admin,topics)
    try:
        check_topics(admin,topics)
        with TemporaryDirectory() as tmp:
            check(admin,prefix,folder,tmp)
    finally:
        ids = {prefix+r.group_id for r in GROUPS.values()}
        existing = {x.group_id for x in admin.list_consumer_groups().result().valid}
        if ids & existing:
            for f in admin.delete_consumer_groups(list(ids & existing)).values():
                f.result()
        for f in admin.delete_topics(list(topics)).values():
            f.result()


if __name__=="__main__":
    main()
