import os,sys,json,time
assert os.environ.get('WSL_DISTRO_NAME')=='GO-MO-P0'
sys.path.insert(0,'/opt/gomo/kafka-python/lib/python3.10/site-packages')
from confluent_kafka import ConsumerGroupTopicPartitions,TopicPartition
from confluent_kafka.admin import AdminClient,OffsetSpec
a=AdminClient({'bootstrap.servers':'127.0.0.1:9092','client.id':'read-only-offset-audit'})
groups=['gomo-'+n for n in ['raw-archive','cleaning','statistics','aggregation','inference','forecast-serving','forecast-archive']]+['gomo-v2-g%02d'%i for i in range(1,9)]
def snap():
 rows=[];start=time.time()
 for g in groups:
  xs=a.list_consumer_group_offsets([ConsumerGroupTopicPartitions(g)],request_timeout=6)[g].result().topic_partitions
  for x in xs:
   assert not x.error
   rows.append([g,x.topic,x.partition,x.offset])
 assert len(rows)==45 and all(sorted(r[2] for r in rows if r[0]==g)==[0,1,2] for g in groups)
 ends=a.list_offsets({TopicPartition(t,p):OffsetSpec.latest() for g,t,p,n in rows},request_timeout=8)
 for g,t,p,n in rows:
  end=ends[TopicPartition(t,p)].result().offset
  yield [g,t,p,n,end,end-n]
at=time.time();one=sorted(snap());two=sorted(snap())
print(json.dumps(dict(at=at,elapsed=time.time()-at,scope='GO-MO-P0 paused routes',positions=one,repeat=two,stable=one==two,aligned=sum(x[3]>=0 and x[-1]==0 for x in one))))
