"""Replay the M17 multi-cursor failure on a new broker. No production records or offsets."""
from confluent_kafka import Producer
from M17 import monitor
from .live import isolated,commit,ROUTES,NAME,HOST
from .common import check,done,require,prior


def run():
    prior("12-verify")
    with isolated() as (admin,readers,cluster,_):
        require(cluster!=prior("cluster")["cluster"],"Reused broker")
        writer = Producer({"bootstrap.servers":HOST,"enable.idempotence":True,"acks":"all"})
        ack = []
        def success(err,msg):
            if not err:
                ack.append((msg.topic(),msg.partition(),msg.offset()))
        for topic in NAME.values():
            for p in range(3):
                for i in range(16):
                    writer.produce(topic,value=str(i).encode(),partition=p,on_delivery=success)
        require(not writer.flush(30) and len(set(ack))==192,"Unacknowledged probe")
        windows = []
        for step in (1,4,7,16):
            for index,(branch,route) in enumerate(ROUTES.items()):
                pos = min(16,step+index)
                commit(readers[route.group_id],branch,[pos]*3)
            rows = monitor.partitions(admin)
            require(len(rows)==24 and all(not r["alerts"] and r["end"]==16 and
                    r["committed"]==min(16,step+list(ROUTES).index(r["branch"])) and
                    (not r["lag"] or r["oldest_unread_ms"] is not None) for r in rows),"Unmeasured lag")
            windows.append(rows)
            print("M17",step,sum(r["lag"] for r in rows))
        del writer,admin
    check()
    done("probe",cluster=cluster,windows=windows,events=len(ack),closed=True)


if __name__=="__main__":
    run()
