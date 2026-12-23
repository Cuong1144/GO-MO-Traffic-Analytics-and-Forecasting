"""One independent group and SQLite store per destination. No V1 subscription."""
from contextlib import closing
import json
import os
import time
from confluent_kafka import Consumer,TopicPartition
from M11 import store
from M12 import admin,clients
from M16 import forecast
from M17 import state
from .common import STATE,TOPIC,G05,require,previous,owner,base
from .model import load,assemble


def route(branch):
    require(branch in ("G06","G07"),"Unknown sink")
    return clients.Route("p4",TOPIC+"-"+branch.lower(),TOPIC)


def publish():
    with owner("G05"):
        a = admin.connect()
        flag = STATE/"topic"
        policy = {TOPIC:clients.TOPICS[clients.FORECAST]}
        if not flag.exists():
            require(TOPIC not in a.list_topics(timeout=5).topics,"Unexpected existing topic")
            admin.create_topics(a,policy)
            flag.write_text(TOPIC)
        require(flag.read_text()==TOPIC,"Topic changed")
        admin.check_topics(a,policy)
        a = admin.connect()
        def bounds():
            for i in range(10):
                try:
                    return admin.end_offsets(a,[TOPIC])
                except admin.KafkaException as exc:
                    if i==9 or exc.args[0].code()!=admin.KafkaError.NOT_LEADER_FOR_PARTITION:
                        raise
                    time.sleep(1)
        fid = previous("01-resume")["forecast_id"]
        with closing(store.connect(G05)) as db:
            messages = db.execute("SELECT k,payload FROM g05_out ORDER BY id").fetchall()
            require(len(messages)==28 and all(k==fid for k,_ in messages),"G05 outbox")
            sent = sum(bounds().values())
            require(0<=sent<=len(messages),"Topic drift")
            if sent<len(messages):
                writer = clients.producer()
                errors = []
                for key,body in messages[sent:]:
                    writer.produce(TOPIC,key=key.encode(),value=body,on_delivery=lambda err,m: errors.append(err) if err else None)
                    writer.poll(0)
                require(not writer.flush(35) and not errors,"Kafka ACK failed")
            high = bounds()
            require(sum(high.values())==max(high.values())==28,"Unexpected partitioning")
            with db:
                db.execute("CREATE TABLE IF NOT EXISTS acknowledged(fid PRIMARY KEY,n,at_ms)")
                db.execute("INSERT OR IGNORE INTO acknowledged VALUES(?,?,?)",(fid,28,state.now()))
        return {p:n for (_,p),n in high.items()}


def connect(branch):
    route(branch)
    path = STATE/(branch+".sqlite")
    store.initialize(path)
    db = store.connect(path)
    forecast.initialize(db)
    db.executescript("""
        CREATE TABLE IF NOT EXISTS registration(fid PRIMARY KEY,path,digest,attempts DEFAULT 0,error,ready);
        CREATE TABLE IF NOT EXISTS p4_status(fid,phase,started,finished,detail,PRIMARY KEY(fid,phase));
    """)
    return db


def receive(branch,stop=False):
    r = route(branch)
    fid = previous("01-resume")["forecast_id"]
    with owner(branch),closing(connect(branch)) as db,closing(Consumer({
            "bootstrap.servers":clients.BOOTSTRAP,"group.id":r.group_id,"enable.auto.commit":False,
            "enable.auto.offset.store":False,"allow.auto.create.topics":False,"auto.offset.reset":"earliest",
            "session.timeout.ms":10000,"heartbeat.interval.ms":2000,"group.protocol":"classic",
            "partition.assignment.strategy":"range"})) as client:
        client.subscribe([TOPIC])
        deadline = time.monotonic()+80
        bounds = None
        while time.monotonic()<deadline:
            msg = client.poll(.5)
            assigned = client.assignment()
            if not assigned and msg is None:
                continue
            require({x.partition for x in assigned}=={0,1,2},"Not sole owner")
            if bounds is None:
                bounds = {tp.partition:client.get_watermark_offsets(tp,timeout=5) for tp in assigned}
                state.guard(db,branch,client,assigned,bounds)
                seen = {tp.partition:max(0,tp.offset) for tp in client.committed(assigned,timeout=5)}
            if msg is not None:
                p,off = msg.partition(),msg.offset()
                require(not msg.error() and msg.topic()==TOPIC and msg.key()==fid.encode()
                        and off==seen[p],"Invalid forecast offset")
                item = json.loads(msg.value())
                require(item["forecast_id"]==fid,"Mixed release")
                with db:
                    db.execute("BEGIN IMMEDIATE")
                    forecast.stage(db,branch,item)
                    state.record(db,branch,p,off,item)
                seen[p]+=1
                if stop and sum(seen.values())==27:
                    os._exit(92)
            if all(seen[p]==h for p,(_,h) in bounds.items()):
                assemble(db,branch,fid,load())
                result = client.commit(offsets=[TopicPartition(TOPIC,p,n) for p,n in seen.items()],asynchronous=False)
                require(len(result)==3 and not any(tp.error for tp in result),"Offset commit")
                return seen
        raise TimeoutError(branch)


def partial(branch):
    with closing(base.ro(STATE/(branch+".sqlite"))) as db:
        fid = previous("01-resume")["forecast_id"]
        row = db.execute("SELECT manifest,received,total,done FROM m16_release WHERE id=?",(fid,)).fetchone()
        require(row and tuple(row)==(1,26,27,0),"Unexpected staging state")
        try:
            assemble(db,branch,fid,load())
        except ValueError as exc:
            require(str(exc)=="Incomplete forecast","Unexpected partial failure")
        else:
            raise AssertionError("Published an incomplete release")
        return list(row)
