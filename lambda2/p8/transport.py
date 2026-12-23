"""Real M13 publisher on a temporary loopback KRaft cluster. No shared Kafka client."""
from contextlib import closing, contextmanager
from collections import defaultdict
import json
import os
from pathlib import Path
import pwd
import socket
import sqlite3
import subprocess
import time
from unittest.mock import patch
from uuid import uuid4
import base64

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from M12.clients import TOPICS, RAW
from M13 import producer as m13
from M13.events import FIELDS, encode
from M14.clean import clean
from lambda2.p3 import ring
from lambda2.p6.common import OUT, STREAM, base, digest, require
from lambda2.p6.review import lines, read, percentile
from lambda2.p6.traffic import decode, START
from .limits import one_change

clock = time.monotonic
HOST = "127.0.0.1:39092"
BIN = Path("/opt/gomo/kafka/bin")


@contextmanager
def broker(work,check):
    user = pwd.getpwnam("gomo")
    folder = work/"private"
    folder.mkdir(mode=0o700)
    os.chown(folder,user.pw_uid,user.pw_gid)
    work.chmod(0o711)
    config = folder/"server.properties"
    config.write_text(f"""process.roles=broker,controller
node.id=81
controller.quorum.bootstrap.servers=127.0.0.1:39093
controller.listener.names=CONTROLLER
listeners=PLAINTEXT://{HOST},CONTROLLER://127.0.0.1:39093
advertised.listeners=PLAINTEXT://{HOST}
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
inter.broker.listener.name=PLAINTEXT
log.dirs={folder}/data
auto.create.topics.enable=false
num.network.threads=2
num.io.threads=2
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
log.cleaner.dedupe.buffer.size=16777216
""")
    config.chmod(0o644)
    env = dict(HOME=str(folder),PATH="/usr/bin:/bin",JAVA_HOME="/usr/lib/jvm/java-17-openjdk-amd64",
               LOG_DIR=str(folder/"log"),KAFKA_HEAP_OPTS="-Xms128m -Xmx320m -XX:ActiveProcessorCount=2")
    cluster = base64.urlsafe_b64encode(uuid4().bytes).decode().rstrip("=")
    with (work/"kafka.log").open("xb") as log:
        opts = dict(cwd=folder,env=env,user=user.pw_uid,group=user.pw_gid,extra_groups=[],
                    stdout=log,stderr=subprocess.STDOUT)
        for port in (39092,39093):
            with socket.socket() as sock:
                sock.bind(("127.0.0.1",port))
        subprocess.run([BIN/"kafka-storage.sh","format","--standalone","-t",cluster,"-c",config],
                       timeout=40,check=True,**opts)
        proc = subprocess.Popen([BIN/"kafka-server-start.sh",config],**opts)
        try:
            deadline = clock()+60
            while clock()<deadline and proc.poll() is None:
                check()
                sockets = subprocess.check_output(["ss","-lntp","sport","=",":39092"],text=True)
                if f"pid={proc.pid}," in sockets:
                    break
                time.sleep(.5)
            else:
                raise RuntimeError("Private Kafka failed to start")
            admin = AdminClient({"bootstrap.servers":HOST})
            meta = admin.list_topics(timeout=12)
            require(meta.cluster_id==cluster and list(meta.brokers)==[81],"Wrong broker")
            yield admin,folder/"data",cluster
            del admin
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(20)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
            work.chmod(0o700)
        for port in (39092,39093):
            require(not subprocess.check_output(["ss","-H","-lnt","sport","=",":"+str(port)]),"Listener left")


class Recorder:
    def __init__(self,settings):
        self.writer = Producer({"bootstrap.servers":HOST,"enable.idempotence":True,"acks":"all",
                                "partitioner":"murmur2_random","message.timeout.ms":30000,**settings})
        self.ack = []
        self.data = [[],[],[]]
        self.keys = defaultdict(list)
        self.flushes = 0

    def poll(self,timeout):
        return self.writer.poll(timeout)

    def produce(self,topic,key,value,on_delivery):
        start = clock()
        def delivered(error,msg):
            if not error:
                self.ack.append(clock()-start)
                self.data[msg.partition()].append((msg.offset(),key,value))
            on_delivery(error,msg)
        self.writer.produce(topic,key=key,value=value,on_delivery=delivered)
        self.keys[key].append(value)

    def flush(self,timeout):
        self.flushes+=1
        return self.writer.flush(timeout)


def readback(topic,writer,check):
    reader = Consumer({"bootstrap.servers":HOST,"group.id":topic,"enable.auto.commit":False,
                       "enable.auto.offset.store":False,"allow.auto.create.topics":False})
    result,keys,owners = [],defaultdict(list),{}
    offsets = [0]*3
    try:
        assignment = [TopicPartition(topic,p,0) for p in range(3)]
        for tp,rows in zip(assignment,writer.data):
            require(rows and reader.get_watermark_offsets(tp,timeout=5)==(0,len(rows)),"Raw count")
        reader.assign(assignment)
        deadline = clock()+18
        while len(result)<len(writer.ack):
            check()
            require(clock()<deadline,"Readback stalled")
            for msg in reader.consume(1000,timeout=.5):
                require(not msg.error(),"Kafka read failure")
                p,key,value = msg.partition(),msg.key(),msg.value()
                require(writer.data[p][offsets[p]]==(offsets[p],key,value) and msg.offset()==offsets[p]
                        and owners.setdefault(key,p)==p,"Changed Kafka data or order")
                offsets[p]+=1
                keys[key].append(value)
                result.append((p,msg.offset(),value))
        require(keys==writer.keys,"Per-key order")
        return result,offsets
    finally:
        reader.close()


def measure(admin,folder,topic,settings,events,ref,check,sensor=False):
    admin.create_topics([NewTopic(topic,3,1,config=TOPICS[RAW].config())])[topic].result(timeout=15)
    writer = Recorder(settings)
    preview = folder.parent/(topic+".json")
    start,cpu = clock(),time.process_time()
    with patch.object(m13,"producer",return_value=writer):
        sent = m13.publish(iter(events),preview=preview,topic=topic)
    elapsed,used = clock()-start,time.process_time()-cpu
    del writer.writer  # release the client before stopping the private broker
    seen = read(preview)
    require(sent["acknowledged"]==seen["acknowledged"]==len(writer.ack)==len(events) and
            seen["event"]["event_id"]==events[-1]["event_id"] and
            writer.flushes==(len(events)+1 if sensor else len(ref)),"Callback or preview")
    t0 = clock()
    data,offsets = readback(topic,writer,check)
    read_s = clock()-t0
    sizes = [sum(f.stat().st_size for f in (folder/f"{topic}-{p}").glob("*.log")) for p in range(3)]
    require(min(sizes)>0 and offsets==[sent["next_offsets"][p] for p in range(3)],"Size or offsets")
    groups = defaultdict(list)
    for p,n,v in data:
        raw = json.loads(v)
        if sensor:
            clean(raw,str(raw["sensor_id"]).encode())
        groups[raw["event_time"]].append((None,None,p,n,v))
    versions,commit_s = [],[]
    if not sensor:
        positions = dict.fromkeys(range(3),0)
        with closing(sqlite3.connect(folder.parent/(topic+".sqlite"))) as db:
            ring.init(db)
            for i,(_,group) in enumerate(sorted(groups.items())):
                t = START+i
                items = decode(group,t,0,positions)
                ids = [r["sensor_id"] for r in items]
                sha = digest(encode([(r["sensor_id"],*[r[k] for k in FIELDS]) for r in items]))
                require(sha==ref[i]["sha"] and len(ids)==4439 and len(group)==ref[i]["raw"],"W1 input")
                if not i:
                    reader = ring.Ring(db,STREAM,ids)
                ready = clock()
                with db:
                    db.execute("BEGIN IMMEDIATE")
                    reader.advance(db,t,ring.frame(ids,items),positions)
                commit_s.append(clock()-ready)
                versions.append(db.execute("SELECT version FROM outbox WHERE t=?",(t,)).fetchone()[0])
        require(len(versions)==len(ref) and list(positions.values())==offsets,"Incomplete W1")
    return dict(settings=settings,ack=len(writer.ack),flushes=writer.flushes,send_s=elapsed,cpu_s=used,
                ack_p95_ms=1000*percentile(writer.ack),rps=len(events)/elapsed,log_bytes=sizes,
                read_s=read_s,through_w1_s=None if sensor else clock()-start,offsets=offsets,w1=versions,
                commit_s=commit_s,
                payload_bytes=[sum(len(v) for _,_,v in rows) for rows in writer.data])


def experiment(work,check):
    ref = lines(OUT/"fast.jsonl")[:3]
    from M11.inputs import madrid_minute
    from M14.windows import timestamp
    events = []
    with closing(base.ro(base.STATE/"raw.sqlite")) as db:
        for row in ref:
            at = madrid_minute(timestamp(row["t"]).isoformat())
            events.extend(json.loads(r[0]) for r in db.execute("""SELECT raw FROM journal WHERE archived=1
                AND stream=? AND hour=? AND minute=? ORDER BY sid,off""",
                (STREAM,at.strftime("%Y-%m-%dT%H"),at.minute)))
    with closing(base.ro(base.STATE.parent/"p6/fast.sqlite")) as db:
        expected = [r[0] for r in db.execute("SELECT version FROM outbox ORDER BY t LIMIT 3")]
    require(len(events)==17756 and all(e["source"]=="sim" for e in events),"Replay source")
    sensor = []
    for item in events[-64:]:
        body = {k:v for k,v in item.items() if k not in ("event_id","ingested_at")}
        body.update(source="sensor",stream_id="sensor_p8")
        sensor.append(dict(body,event_id=digest(encode(body))))
    rows = []
    with broker(work,check) as (admin,folder,cluster):
        # Warm up KRaft transaction coordinator only, outside timed comparisons.
        measure(admin,folder,"warm",{"batch.num.messages":10000,"compression.type":"none"},sensor,[],check,True)
        for i,(batch,codec) in enumerate([(10000,"none"),(32,"none"),(10000,"none"),(64,"none"),
                                          (10000,"none"),(10000,"lz4"),(10000,"none")]):
            check()
            cfg = {"batch.num.messages":batch,"compression.type":codec}
            if i:
                one_change(rows[-1]["settings"],cfg)
            row = measure(admin,folder,f"p8-{i}",cfg,events,ref,check)
            require(row["w1"]==expected and max(row["commit_s"])<5,"W1 mismatch or latency")
            if i:
                require(row["w1"]==rows[0]["w1"] and row["offsets"]==rows[0]["offsets"],"W1 drift")
            rows.append(row)
            print(i,batch,codec,row["ack"],sum(row["log_bytes"]),flush=True)
        live = []
        for i in (0,1,0):
            check()
            live.append(measure(admin,folder,"sensor-"+str(len(live)),rows[i]["settings"],sensor,[],check,True))
        del admin
    return dict(rows=rows,sensor=live,cluster=cluster,closed=True,decision="KEEP_DEFAULTS")
