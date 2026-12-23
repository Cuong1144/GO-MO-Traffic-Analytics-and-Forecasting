"""GO-MO integration test with temporary topics and groups."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from confluent_kafka import Consumer, TopicPartition

from M11.realtime import status
from M12.admin import connect as kafka, create_topics, check_topics, end_offsets
from M12.clients import RAW, CLEAN, QUARTER, DLQ, GROUPS, TOPICS, BOOTSTRAP
from M13.events import checkpoint_ids, simulation, instant, event
from M13.producer import publish
from M14.worker import options, run


def main():
    tag = "m14-" + uuid4().hex[:12] + "-"
    folder = Path("tests/runtime/m14") / tag.rstrip("-")
    temp = TemporaryDirectory(prefix="m14-")
    state = Path(temp.name)
    folder.mkdir(parents=True)
    print(folder, flush=True)
    admin = kafka()
    topics = {tag+t:TOPICS[t] for t in (RAW,CLEAN,QUARTER,DLQ)}
    create_topics(admin, topics)
    try:
        check_topics(admin, topics)
        ids = checkpoint_ids()
        origin = instant("2022-01-01T10:00")
        def process(group, stream=None, through=None):
            args = [group, "--once", "--db", str(state/(group+".sqlite"))]
            if stream:
                args += ["--stream",stream,"--through",through]
            run(options(args),tag)
            print("OK", group, stream, through, flush=True)

        def count(topic):
            return sum(end_offsets(admin,[tag+topic]).values())

        def read(topic):
            client = Consumer({"group.id":tag+"read","bootstrap.servers":BOOTSTRAP,"enable.auto.commit":False})
            try:
                client.assign([TopicPartition(tag+topic,p,0) for p in range(3)])
                rows = []
                n = count(topic)
                while len(rows)<n:
                    batch = client.consume(5000,5)
                    assert batch
                    rows.extend(json.loads(m.value()) for m in batch)
                return rows
            finally:
                client.close()

        publish(simulation(ids,origin,15,"demo"),topic=tag+RAW)
        publish(simulation(ids[:100],origin,2,"demo"),topic=tag+RAW)
        history = event("history","demo",1001,origin,15,[0,23,33],"N","0")
        conflict = event("sim","demo",1001,origin,1,[999,99,99],"N","0")
        publish([history,conflict],topic=tag+RAW)
        process("G02")
        assert count(CLEAN)==66586 and count(DLQ)==1
        assert read(DLQ)[0]["reason"]=="conflicting_measurement"
        process("G03","sim_demo","2022-01-01T10:15")
        stats = status(state/"G03.sqlite", "sim_demo", 1001)["observed"]
        assert stats["day_metrics"]["samples"]==66585 and stats["streams"]==["sim_demo"]
        assert stats["sensor"]["windows"]["15"]["flow"]["mean"]==771
        process("G04","sim_demo","2022-01-01T10:14")
        assert count(QUARTER)==0
        process("G04","sim_demo","2022-01-01T10:15")
        assert count(QUARTER)==4439
        process("G04","history_demo","2022-01-01T10:15")
        rows = read(QUARTER)
        sim = {r["sensor_id"]:r for r in rows if r["stream_id"]=="sim_demo"}
        assert len(rows)==4440 and set(sim)==set(ids)
        assert sim[1001]["traffic_intensity"]==771 and sim[1001]["received"]==15
        old = next(r for r in rows if r["stream_id"]=="history_demo")
        assert old["expected"]==1 and old["traffic_intensity"]==0
        result = dict(status="PASS",clean=count(CLEAN),conflicts=count(DLQ),w1=stats["sensor"]["windows"],
                      w2=len(sim),sample=sim[1001],historical=old)
        (folder/"acceptance.json").write_text(json.dumps(result,indent=2))
        print("PASS",folder,flush=True)
    finally:
        groups = {tag+GROUPS[g].group_id for g in ("G02","G03","G04")}
        known = {g.group_id for g in admin.list_consumer_groups().result().valid}
        if groups & known:
            for f in admin.delete_consumer_groups(list(groups & known)).values():
                f.result()
        for f in admin.delete_topics(list(topics)).values():
            f.result()
        temp.cleanup()


if __name__ == "__main__":
    main()
