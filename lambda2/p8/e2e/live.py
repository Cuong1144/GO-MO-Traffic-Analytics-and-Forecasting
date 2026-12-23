"""One private KRaft for G01..G08. M17 samples actual committed offsets until Chrome completes."""
import json
import time
from contextlib import contextmanager
from confluent_kafka import TopicPartition,Consumer,KafkaError,KafkaException
import socket
from contextlib import ExitStack
import secrets
from confluent_kafka.admin import AdminClient,NewTopic
from M12 import admin as kafka
from M12.clients import Route,TOPICS,RAW,CLEAN,QUARTER,FORECAST
from M17 import monitor,state
from lambda2.p8.transport import broker,HOST
from .common import (TAG,WORK,OUT,STREAM,done,check,guard,prior,require,read,encoded)

TOPIC = {"raw":RAW,"clean":CLEAN,"w2":QUARTER,"forecast":FORECAST}
NAME = {key:"gomo."+TAG+"."+key for key in TOPIC}
ROUTES = {key:Route("V2",TAG+"-"+key,NAME[topic]) for key,topic in
          zip(("G01","G02","G03","G04","G05","G06","G07","G08"),
              ("raw","raw","clean","clean","w2","forecast","forecast","w2"),strict=True)}


def commit(client,branch,counts):
    route = ROUTES[branch]
    require(len(counts)==3 and all(type(n) is int and n>=0 for n in counts),"Invalid cut")
    parts = [TopicPartition(route.topic,p,n) for p,n in enumerate(counts)]
    limit = time.monotonic()+50
    while True:
        try:
            result = client.commit(offsets=parts,asynchronous=False)
            for t in result:
                if t.error:
                    raise KafkaException(t.error)
            require({t.partition:t.offset for t in client.committed(parts,timeout=10)}==dict(enumerate(counts)),
                    "Commit failed "+branch)
            return
        except KafkaException as exc:
            if time.monotonic()>=limit or exc.args[0].code() not in (
                    KafkaError.COORDINATOR_LOAD_IN_PROGRESS,KafkaError.COORDINATOR_NOT_AVAILABLE,
                    KafkaError.NOT_COORDINATOR,KafkaError._TIMED_OUT):
                raise
            time.sleep(2)


@contextmanager
def running():
    token = prior("cluster")["cluster"]
    client = AdminClient({"bootstrap.servers":HOST})
    require(client.list_topics(timeout=8).cluster_id==token and
            time.time()*1000-read(WORK/"status.json")["at_ms"]<60000,"Wrong broker or stale monitor")
    yield client,WORK/prior("cluster")["directory"]/"private/data",token


def unread(root,topic,p,n):
    require(topic in NAME.values(),"Private topic")
    folder = root/(topic+"-"+str(p))
    files = sorted((int(f.stem),f.stat().st_size) for f in folder.glob("*.log") if f.stem.isdigit())
    if files:
        i = max((i for i,(start,_) in enumerate(files) if start<=n),default=0)
        return sum(b for _,b in files[i:])


def oldest(rows):
    # Never reuse a paused partition for the next cursor of another group.
    targets = {(r["topic"],r["partition"],r["cursor"]) for r in rows if r["lag"]}
    result = {}
    if not targets:
        return result
    reader = Consumer({"bootstrap.servers":HOST,"group.id":TAG+"-m17-probe","enable.auto.commit":False,
                       "enable.auto.offset.store":False,"allow.auto.create.topics":False,
                       "auto.offset.reset":"error","queued.max.messages.kbytes":256})
    try:
        for key in sorted(targets):
            require(key[0] in NAME.values() and key[1] in range(3) and key[2]>=0,"Foreign cursor")
            reader.assign([TopicPartition(*key)])
            msg = reader.poll(2)
            if msg is not None and not msg.error() and (msg.topic(),msg.partition(),msg.offset())==key:
                result[key] = msg.timestamp()[1]
            reader.unassign()
    finally:
        reader.close()
    return result


def sample(admin,seq):
    rows = monitor.partitions(admin)
    require(len(rows)==24 and all(r["committed"] is not None for r in rows),"Incomplete sample")
    paths = [WORK/name for name in ("raw.sqlite","speed.sqlite","sinks.sqlite")
             if (WORK/(name+".ready")).exists()]
    _,report = monitor.local(paths)
    phases = [k for k in ("01-m13","02-raw","03-g01","g02","g034","04-speed","05-sinks","06-g07",
                           "07-clean","08-batch","11-ui") if (OUT/(k+".json")).exists()]
    timer = read(WORK/"timer.json") if (WORK/"timer.json").exists() else {"state":"idle"}
    for r in rows:
        r.update(records=r["committed"],phase="catching_up" if r["lag"] else
                 ("drained" if r["end"] else "waiting"))
    report.update(seq=seq,at_ms=state.now(),interval_ms=5000,partitions=rows,stream=STREAM,
                  alerts=[r["branch"]+":"+a for r in rows for a in r["alerts"]]+
                         [r["reason"] for r in report["faults"]],completed=phases,m07=timer)
    tmp = WORK/"status.tmp"
    tmp.write_bytes(encoded(report))
    tmp.replace(WORK/"status.json")
    return report


@contextmanager
def isolated():
    check()
    prior("m03")
    monitor.BOOTSTRAP,monitor.GROUPS = HOST,ROUTES
    monitor.oldest = oldest
    for port in (39092,39093):
        for attempt in range(36):
            with socket.socket() as s:
                try:
                    s.bind(("127.0.0.1",port))
                    break
                except OSError:
                    if attempt==35:
                        raise
                    time.sleep(2)
    location = WORK/("kafka-"+secrets.token_hex(4))
    location.mkdir()
    WORK.chmod(0o711)
    with broker(location,guard) as (admin,root,cluster),ExitStack() as stack:
        monitor.unread_bytes = lambda *args: unread(root,*args)
        futures = admin.create_topics([NewTopic(NAME[k],3,1,config=TOPICS[v].config()) for k,v in TOPIC.items()])
        for f in futures.values():
            f.result(timeout=30)
        readers = {}
        for g,route in ROUTES.items():
            c = Consumer({"bootstrap.servers":HOST,"group.id":route.group_id,
                          "enable.auto.commit":False,"enable.auto.offset.store":False,
                          "socket.timeout.ms":10000,"allow.auto.create.topics":False})
            stack.callback(c.close)
            readers[route.group_id] = c
            commit(c,g,[0,0,0])
            print("empty",g)
        def checkpoints(client,route):
            parts = [TopicPartition(route.topic,p) for p in range(3)]
            return {t.partition:t.offset for t in readers[route.group_id].committed(parts,timeout=8)}
        kafka.offsets = checkpoints
        yield admin,readers,cluster,location
    WORK.chmod(0o700)


def run():
    require(not (OUT/"cluster.json").exists(),"Existing cluster")
    with isolated() as (admin,_,cluster,location):
        seq = 0
        with (OUT/"m17.jsonl").open("x") as log:
            while True:
                guard()
                start = time.monotonic()
                doc = sample(admin,seq)
                print(json.dumps(doc,separators=(",",":")),file=log,flush=True)
                if seq==0:
                    done("cluster",cluster=cluster,topics=NAME,branches=list(ROUTES),directory=location.name)
                if seq%12==0:
                    check()
                    print("M17",seq,sum(r["lag"] for r in doc["partitions"]),doc["completed"][-1:])
                seq+=1
                if ("11-ui" in doc["completed"] or (OUT/"publication.json").exists()) and (OUT/"schedule.json").exists():
                    require(not doc["alerts"] and not doc["unavailable"] and
                            not any(r["lag"] for r in doc["partitions"]),"Final lag or alerts")
                    break
                time.sleep(max(.2,5-(time.monotonic()-start)))
        del admin
    done("closed",cluster=cluster,samples=seq,positions=len(doc["partitions"]),lag=0)


if __name__=="__main__":
    run()
