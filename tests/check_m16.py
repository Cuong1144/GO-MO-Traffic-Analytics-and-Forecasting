"""Exercise M16 against disposable Kafka topics and isolated HDFS/Hive locations."""
import argparse
from contextlib import closing
from datetime import datetime
import json
from pathlib import Path
from uuid import uuid4

from M09.common import digest, encoded, slot
from M10.batch import read_forecast
from M10.check_cluster import check_hive
from M11.realtime import status
from M11.store import connect
from M12.admin import connect as kafka, create_topics, check_topics
from M12.clients import FORECAST, RAW, TOPICS, producer, GROUPS
from M13.events import instant, simulation
from M13.producer import publish
from M16 import raw, worker
from M16.protocol import messages


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("marker")
    args = parser.parse_args()
    tag = "m16_" + uuid4().hex[:12]
    prefix = tag + "-"
    root = "/gomo/m16_checks/" + tag
    evidence = Path("tests/runtime/m16") / tag
    evidence.mkdir(parents=True)
    print("Evidence", evidence, flush=True)
    meta, points = read_forecast(args.marker)
    identity = meta["identity"]
    parts = list(messages(points, stream_id="history_test", window_version=digest(encoded(identity["sources"])),
                          checkpoint_sha256=identity["checkpoint_sha256"], origin=slot(identity["forecast_origin"]),
                          as_of=datetime.fromisoformat(meta["clean_as_of"]),
                          sensors_with_history=meta["sensors_with_history"],
                          observed_sensor_slots=meta["observed_sensor_slots"]))
    fid = parts[0]["forecast_id"]
    admin = kafka()
    topics = {prefix + t: TOPICS[t] for t in (RAW, FORECAST)}
    create_topics(admin, topics)
    try:
        check_topics(admin, topics)
        writer = producer()
        errors = []
        def send(items):
            for obj in items:
                writer.produce(prefix + FORECAST, key=fid, value=encoded(obj),
                               on_delivery=lambda err, msg: errors.append(err) if err else None)
            assert not writer.flush(30) and not errors

        def run(group):
            db = evidence / (group + ".sqlite")
            worker.run(worker.options([group, "--once", "--db", str(db), "--raw-root", root + "/raw",
                                      "--database", tag, "--forecast-root", root + "/forecast"]), prefix)
            return db

        send([*reversed(parts[:-1]), parts[1]])
        path = run("G06")
        waiting = status(path)
        assert waiting["forecast"] is None and waiting["forecast_pending"][0]["received"] == len(parts)-2
        print("G06 pending", waiting["forecast_pending"], flush=True)
        send(parts[-1:])
        run("G06")
        active = status(path)
        assert active["forecast"]["release"]["id"] == fid and not active["forecast_pending"]
        assert len(active["forecast"]["network"]) == 12
        publish(simulation([1001,1002], instant("2022-01-01T03:00"), 60, "test"), topic=prefix + RAW)
        with closing(connect(run("G01"))) as db:
            content, coverage = raw.hourly(db, "sim_test", "2022-01-01T03", {1001,1002})
            assert len(content.splitlines()) == 8 and coverage["valid_per_sensor"][1001][0] == [15]*3
            (evidence / "hour.csv").write_bytes(content)
            assert db.execute("SELECT count(*) FROM journal WHERE archived=1").fetchone()[0] == 120
        run("G07")
        marker = f"{root}/forecast/forecast_id={fid}/_FORECAST_READY"
        release, archived = read_forecast(marker)
        assert points.equals(archived) and release["identity"] == parts[0]["identity"]
        check_hive(release["hive_table"], fid, slot(identity["forecast_origin"]), evidence)
        report = dict(status="PASS", marker=marker, waiting=waiting["forecast_pending"],
                      served=active["forecast"]["release"], raw_events=120, quarter_rows=8)
        (evidence / "acceptance.json").write_text(json.dumps(report, indent=2))
        print(report)
    finally:
        ids = [prefix + GROUPS[code].group_id for code in ("G01","G06","G07")]
        existing = {x.group_id for x in admin.list_consumer_groups().result().valid}
        if existing.intersection(ids):
            for future in admin.delete_consumer_groups(list(existing.intersection(ids))).values():
                future.result()
        for future in admin.delete_topics(list(topics)).values():
            future.result()


if __name__ == "__main__":
    main()
