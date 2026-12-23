"""Offline Fintraffic measurement test only. Never join station 101 to Madrid."""
from collections import defaultdict
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import tempfile
import time

SHA = '6d6adcd64fed7f3855ab34d74537b74f29baeb95c3a183bf1db39be2024e965d'


def minutes(data):
    if hashlib.sha256(data).hexdigest() != SHA:
        raise ValueError('Unexpected Fintraffic input')
    bins = defaultdict(list)
    for line in data.decode().splitlines():
        row = line.split(';')
        if row[:3] != ['101', '17', '32']:
            raise ValueError('Wrong station or day')
        h, m = map(int, row[3:5])
        if 8 <= h < 11 and row[12] == '0':
            bins[(h-8)*60+m].append(int(row[11]))
    if set(bins) != set(range(180)):
        raise ValueError('Missing measurements')
    start = datetime(2017, 2, 1, 6, tzinfo=timezone.utc)
    return [(start+timedelta(minutes=i), len(bins[i]), round(sum(bins[i])/len(bins[i])))
            for i in range(180)]


def run():
    if (not __debug__ or os.environ.get('WSL_DISTRO_NAME') != 'GO-MO-R1-LAB'
            or not os.path.samefile('/proc/self/ns/net', '/run/netns/r1isolated')):
        raise RuntimeError('Requires LAB isolation and assertions')
    from lambda2.p8.transport import broker, HOST, Producer, Consumer, TopicPartition, NewTopic
    from M12.clients import Route
    from M13.events import event, encode, instant
    from M14.clean import clean
    from M14.windows import quarter
    from M17 import monitor
    import hive_batch

    def guard():
        if int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0]) < 1800000:
            raise RuntimeError('RAM reserve')

    rows = minutes(Path('/root/lamraw_101_17_32.csv').read_bytes())
    ing = datetime.now(timezone.utc).isoformat()
    raw = [dict(event('sensor','fi101',101,t,1,[n*60,None,s],'N','0'),ingested_at=ing)
           for t,n,s in rows]
    route = Route('M14','lab.fi101.clean','lab.fi101.raw')
    monitor.GROUPS = {'G02':route}
    monitor.BOOTSTRAP = HOST
    with tempfile.TemporaryDirectory() as tmp, broker(Path(tmp),guard) as (admin,folder,_):
        monitor.unread_bytes = lambda t,p,n: sum(f.stat().st_size for f in
                                                (folder/(t+'-'+str(p))).glob('*.log'))
        admin.create_topics([NewTopic(route.topic,3,1)])[route.topic].result(timeout=20)
        assert not any(monitor.kafka.offsets(admin,route,initialize=True).values())
        prod = Producer({'bootstrap.servers':HOST,'enable.idempotence':True})
        for d in raw:
            prod.produce(route.topic,key=b'101',value=encode(d))
        assert prod.flush(20)==0
        c = Consumer({'bootstrap.servers':HOST,'group.id':route.group_id,'enable.auto.commit':False})
        c.assign([TopicPartition(route.topic,p,0) for p in range(3)])
        try:
            packets = c.consume(180,timeout=10)
            assert len(packets)==180 and all(not m.error() for m in packets)
            data = [clean(json.loads(m.value()),m.key()) for m in packets]
            assert [d['event_id'] for d in data]==[d['event_id'] for d in raw]
            for i in range(0,180,15):
                items = [dict(eid=d['event_id'],sid=101,flow=d['traffic_intensity'],
                              occ=None,speed=d['avg_speed'],step=1) for d in data[i:i+15]]
                q = quarter('sensor_fi101',int(instant(data[i]['event_time']).timestamp())//60,items,.8)
                assert q['traffic_intensity']==4*sum(n for _,n,_ in rows[i:i+15])
            guard()
            job = hive_batch.start([(b'101',encode(d)) for d in raw],[encode(d) for d in data])
            def lag():
                parts = monitor.partitions(admin)
                assert len(parts)==3 and not any(p['alerts'] for p in parts)
                return sum(x['lag'] for x in parts)
            pending = lag()
            assert pending==180 and job[0].poll() is None
            time.sleep(8)
            assert lag()==180 and job[0].poll() is None
            result = c.commit(asynchronous=False)
            assert result and all(not p.error for p in result)
            assert lag()==0 and job[0].poll() is None
            job[0].wait(timeout=180)
            print(json.dumps(dict(vehicles=sum(n for _,n,_ in rows),minutes=180,quarters=12,
                                  lag=[pending,0],batch=hive_batch.verify(job),production='HOLD')))
        finally:
            c.close()
            del prod


if __name__=='__main__':
    run()
