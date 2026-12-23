"""Replay verified W2 blocks, deliberately late and out of order."""
from collections import defaultdict
from contextlib import closing
import json
from M12 import admin, clients
from M13.events import encode
from lambda2.p3 import contract as w
from .common import STATE, TOPIC, STREAM, owner, base, p3, frames, passed, require


def publish():
    with owner("producer"), closing(base.ro(p3.STATE/"archive.sqlite")) as src:
        a = admin.connect()
        flag = STATE/"topic"
        policy = {TOPIC:clients.TOPICS[clients.QUARTER]}
        if not flag.exists():
            require(TOPIC not in a.list_topics(timeout=5).topics, "Unexpected existing topic")
            admin.create_topics(a,policy)
            flag.write_text(TOPIC)
        require(flag.read_text()==TOPIC, "Topic changed")
        admin.check_topics(a,policy)
        a = admin.connect()
        producer = clients.producer()
        errors = []
        order = [8,9,11,0,1,2,3,4,5,6,7,10]
        for index,i in enumerate(order):
            f = frames[i]
            t = f["t"]
            groups = defaultdict(list)
            for sid,body in src.execute("SELECT sid,body FROM clean WHERE t>=? AND t<? ORDER BY t,sid",(t,t+15)):
                groups[sid].append(json.loads(body))
            docs = [w.build(STREAM,sid,t,1,items) for sid,items in sorted(groups.items())]
            require(len(docs)==4439 and w.digest([d["event_id"] for d in docs])==f["v2"],"P3 drift")
            count = sum(admin.end_offsets(a,[TOPIC]).values())
            if count >= (index+1)*4439:
                continue
            require(count==index*4439,"Partial replay, isolate trial")
            for d in docs:
                producer.produce(TOPIC,key=str(d["sensor_id"]).encode(),value=encode(d),
                                 on_delivery=lambda e,m: errors.append(str(e)) if e else None)
                producer.poll(0)
            require(not producer.flush(35) and not errors,"Unacknowledged W2")
            print("W2",i,t)
        ends = {p:n for (_,p),n in admin.end_offsets(a,[TOPIC]).items()}
        require(sum(ends.values())==53268 and len(ends)==3,"Unexpected bounds")
        passed("00-replay",topic=TOPIC,ends=ends,order=order)


if __name__=="__main__":
    publish()
