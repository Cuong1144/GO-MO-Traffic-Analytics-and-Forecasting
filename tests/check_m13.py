"""Publish to a disposable copy of Raw and verify the actual Kafka records."""
from datetime import datetime
import json
from pathlib import Path
from time import monotonic
from uuid import uuid4

from confluent_kafka import Consumer, TopicPartition

from M12.admin import connect, create_topics, check_topics, end_offsets
from M12.clients import RAW, TOPICS, BOOTSTRAP, PARTITIONS
from M13.events import checkpoint_ids, history, instant, simulation, sensor_events
from M13.producer import publish


def main():
    folder = Path("tests/runtime/m13")
    folder.mkdir(exist_ok=True, parents=True)
    sample = folder / "source.csv"
    with Path("data/traffic_data_2022.csv").open("rb") as source, sample.open("wb") as target:
        for _ in range(120001):
            target.write(next(source))
    ids = checkpoint_ids()
    start = instant("2022-01-01T00:00")
    end = instant("2022-01-01T01:00")
    old = list(history(sample, "demo", start, end))
    assert len({e["sensor_id"] for e in old}) > 1
    assert old == sorted(old, key=lambda e: (e["event_time"], e["sensor_id"]))
    live = dict(sensor_id=ids[0], event_time="2022-01-01T00:00:00+01:00", interval_min=1,
                traffic_intensity=0, sensor_occupancy=None, avg_speed=0, read_error="N", is_interpolated="010")
    admin = connect()
    before = end_offsets(admin, [RAW])
    tag = "m13-" + uuid4().hex
    topic = tag + "-" + RAW
    topics = {topic: TOPICS[RAW]}
    create_topics(admin, topics)
    reader = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": tag, "enable.auto.commit": False})
    try:
        check_topics(admin, topics)
        reports = []
        for source in (simulation(ids, start, 15, "demo"), old, sensor_events([json.dumps(live)], "demo")):
            reports.append(publish(source, preview=folder / "preview.json", topic=topic))
            preview = json.loads((folder / "preview.json").read_bytes())
            (folder / (preview["event"]["source"] + ".json")).write_text(json.dumps(preview))
        reader.assign([TopicPartition(topic, p, 0) for p in range(PARTITIONS)])
        expected = 15 * len(ids) + len(old) + 1
        seen, mapping, latest = set(), {}, {}
        known = set(ids)
        deadline = monotonic() + 90
        while len(seen) < expected:
            if monotonic() > deadline:
                raise TimeoutError(len(seen))
            for msg in reader.consume(1000, 1):
                if msg.error():
                    raise RuntimeError(msg.error())
                event = json.loads(msg.value())
                sensor = event["sensor_id"]
                assert msg.key() == str(sensor).encode()
                assert mapping.setdefault(sensor, msg.partition()) == msg.partition()
                stream = event["stream_id"]
                assert stream == event["source"] + "_demo"
                assert datetime.fromisoformat(event["ingested_at"]).tzinfo
                key = (stream, msg.partition())
                assert latest.get(key, "") <= event["event_time"]
                latest[key] = event["event_time"]
                assert event["w1_eligible"] == (event["interval_min"] == 1)
                if stream == "sim_demo":
                    assert sensor in known and event["interval_min"] == 1
                if stream == "history_demo":
                    assert event["interval_min"] == 15 and event["w2_mode"] == "passthrough"
                assert event["event_id"] not in seen
                seen.add(event["event_id"])
        assert len(seen) == expected and len(set(mapping.values())) == PARTITIONS
        assert before == end_offsets(admin, [RAW])
    finally:
        reader.close()
        admin.delete_topics([topic])[topic].result()
    result = dict(status="PASS", sensors=len(ids), verified=expected, reports=reports)
    (folder / "acceptance.json").write_text(json.dumps(result, indent=2))
    print(result)


if __name__ == "__main__":
    main()
