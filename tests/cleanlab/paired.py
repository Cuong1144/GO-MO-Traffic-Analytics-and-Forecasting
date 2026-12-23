import faulthandler
faulthandler.enable()
if not __debug__:
 raise RuntimeError("Validation requires Python assertions")
import os,sys,sqlite3,time,subprocess,json,socket,hashlib,threading,tempfile
from pathlib import Path
assert os.environ['WSL_DISTRO_NAME']=='GO-MO-R1-LAB' and [x[1] for x in socket.if_nameindex()]==['lo']
from lambda2.p8.transport import broker,HOST,Producer,Consumer,TopicPartition,NewTopic
from M12.clients import Route,GROUPS,RAW,CLEAN,QUARTER,FORECAST
from M13.events import history,HEADER,instant,encode
from M14.clean import clean
from M14.windows import quarter
from M10.inference import Predictor,DEFAULT_CHECKPOINT
from M11 import store
from M15.window import Network
from M16 import forecast
from M17 import monitor
import pyarrow as pa,pyarrow.orc as orc
import torch
torch.set_num_threads(1)
clock=time.monotonic
begin=clock()
def log(stage,**kw):
 print(json.dumps(dict(stage=stage,s=round(clock()-begin,3),**kw)),flush=True)
def guard():
 available=int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])
 if available<=1800000:
  raise RuntimeError('Insufficient memory: %s KiB available' % available)
src=Path('/root/traffic.csv').read_bytes()
csv=Path('/tmp/history.csv')
csv.write_bytes((','.join(HEADER)+'\n').encode()+src)
model=Predictor.load(DEFAULT_CHECKPOINT,'cpu')
from datetime import datetime,timezone
ing=datetime.now(timezone.utc).isoformat()
raw=[(str(x['sensor_id']).encode(),encode(dict(x,ingested_at=ing))) for x in history(csv,'r1lab')]
assert len(raw)==53016 and len(model.sensor_ids)==4439
log('input',rows=len(raw),source=hashlib.sha256(src).hexdigest(),model=model.version)
routes={}
for v in (1,2):
 for g,r in GROUPS.items():
  label='v%d.'%v
  routes[label+g]=Route(r.module,label+r.group_id,label+r.topic)
routes['v2.G08']=Route('Batch','v2.g08','v2.'+QUARTER)
monitor.GROUPS=routes
monitor.BOOTSTRAP=HOST
with tempfile.TemporaryDirectory(dir='/tmp') as tmp,broker(Path(tmp),guard) as (admin,folder,cluster):
 log('broker',cluster=cluster)
 monitor.unread_bytes=lambda t,p,n:sum(f.stat().st_size for f in (folder/(t+'-'+str(p))).glob('*.log'))
 for task in admin.create_topics([NewTopic(t,3,1) for t in sorted(set(r.topic for r in routes.values()))]).values():task.result(timeout=20)
 cfg={'bootstrap.servers':HOST,'allow.auto.create.topics':False}
 prod=Producer({'bootstrap.servers':HOST,'enable.idempotence':True})
 common_ms=int(time.time()*1000)
 def send(t,rows):
  guard()
  log('send',topic=t)
  errs=[]
  def cb(e,m):
   if e:errs.append(str(e))
  for i,(k,x) in enumerate(rows):
   prod.produce(t,key=k,value=x,on_delivery=cb,**({'timestamp':common_ms} if t.endswith(QUARTER) else {}))
   if i%500==0:prod.poll(0)
  assert prod.flush(25)==0 and not errs,errs
 def pull(group,n,handle):
  guard()
  route=routes[group];t=route.topic
  c=Consumer(dict(cfg,**{'group.id':route.group_id,'enable.auto.commit':False}))
  c.assign([TopicPartition(t,p,0) for p in range(3)])
  pos=[0]*3;deadline=clock()+120
  try:
   while sum(pos)<n:
    assert clock()<deadline
    for m in c.consume(1500,timeout=.2):
     assert not m.error() and pos[m.partition()]==m.offset()
     handle(m);pos[m.partition()]+=1
   assert sum(pos)==n
   result=c.commit(offsets=[TopicPartition(t,p,x) for p,x in enumerate(pos)],asynchronous=False)
   assert all(not x.error for x in result)
  finally:c.close()
  log(group,counts=pos)
 def sample(phase):
  log('sampling',phase=phase,available_kib=int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0]))
  data=monitor.partitions(admin)
  assert len(data)==45
  log(phase,positions=[[x['branch'],x['partition'],x['committed'],x['end'],x['lag']] for x in data],alerts=[x['alerts'] for x in data if x['alerts']])
  return data
 def trace(fn,name):
  def call(*a,**k):
   log(name)
   return fn(*a,**k)
  return call
 for method in ('describe_configs','list_consumer_groups','list_consumer_group_offsets','list_offsets'):
  setattr(admin,method,trace(getattr(admin,method),method))
 monitor.oldest=trace(monitor.oldest,'oldest')
 for r in routes.values():
  assert all(x==0 for x in monitor.kafka.offsets(admin,r,initialize=True).values())
 for v in ('v1.','v2.'):send(v+RAW,raw)
 sample('raw')
 results=[];identities=[];n=len(raw)
 for v in ('v1.','v2.'):
  from collections import Counter
  ref=Counter(raw)
  def checkraw(m):ref[(m.key(),m.value())]-=1
  pull(v+'G01',n,checkraw);assert all(not x for x in ref.values())
  cleanrows=[]
  pull(v+'G02',n,lambda m:cleanrows.append((m.key(),encode(clean(json.loads(m.value()),m.key())))))
  send(v+CLEAN,cleanrows)
  stats=Counter()
  def observe(m):
   d=json.loads(m.value());assert not d['w1_eligible'];stats[d['event_time']]+=1
  pull(v+'G03',n,observe);assert len(stats)==12
  quarters=[]
  def close(m):
   d=json.loads(m.value());t=int(instant(d['event_time']).timestamp())//60
   item=dict(eid=d['event_id'],sid=d['sensor_id'],flow=d['traffic_intensity'],occ=d['sensor_occupancy'],speed=d['avg_speed'],step=15)
   q=quarter(d['stream_id'],t,[item],.8)
   quarters.append((m.key(),encode(q)))
  pull(v+'G04',n,close)
  send(v+QUARTER,quarters)
  if v=='v2.': del raw,ref
  db=sqlite3.connect(':memory:')
  from M17 import state
  db.executescript(store.SCHEMA+state.SCHEMA)
  forecast.initialize(db); net=Network(db,model)
  def stage(m):net.stage(json.loads(m.value()),m.key(),m.partition(),m.timestamp()[1])
  if v=='v2.':
   qrows=[]
   pull(v+'G08',n,lambda m:qrows.append(m.value()))
   assert Counter(qrows)==Counter(q for _,q in quarters)
   use_hive = os.environ.get('LAB_HIVE') == '1'
   if use_hive:
    import hive_batch
    job=hive_batch.start(cleanrows,qrows)
    del cleanrows,qrows,quarters
    batch=job[0]
   else:
    table=pa.table({'body':[x.decode() for x in qrows]})
    orc.write_table(table,'/tmp/batch.orc')
    assert orc.ORCFile('/tmp/batch.orc').read().equals(table)
    env=dict(os.environ,HOME='/tmp',PIG_HEAPSIZE='384',HADOOP_LOG_DIR='/tmp',JAVA_TOOL_OPTIONS='-XX:ActiveProcessorCount=2 -Xmx512m')
    script=str(Path('M05/check_pig.pig').resolve())
    f=open('/tmp/pig.log','w')
    batch=subprocess.Popen(['/opt/gomo/pig/bin/pig','-x','local','-param','input=file:///tmp/batch.orc',script],env=env,cwd='/tmp',stdout=f,stderr=f)
   log('batch-start')
   snap=sample('during-batch')
   assert batch.poll() is None
  with db:pull(v+'G05',n,stage)
  if v=='v2.' and batch.poll() is None:sample('batch-after-g05')
  runs=list(net.advance('history_r1lab',0,through=1641168000))
  log('inference',last=runs[-1])
  assert len(runs)==12 and runs[-1]['state']=='queued'
  fid=runs[-1]['forecast_id']
  identities.append(fid)
  parts=[(k.encode(),bytes(x)) for k,x in db.execute('SELECT k,payload FROM g05_out ORDER BY id')]
  send(v+FORECAST,parts)
  for branch in ('G06','G07'):
   with db:pull(v+branch,len(parts),lambda m:forecast.stage(db,branch,json.loads(m.value())))
   manifest,grid=forecast.assemble(db,branch,fid,model)
   assert grid.num_rows==53268
   if branch=='G06':
    assert store.apply_forecast(db,'kafka:'+fid,manifest,grid,store.utc_now())
    previous=db.row_factory
    db.row_factory=sqlite3.Row
    served=store.forecast(db,1001,release_id=fid,stream='history_r1lab')
    assert served['release']['id']==fid and served['release']['rows']==53268
    assert db.execute('select count(*) from forecast_point where id=?',(fid,)).fetchone()[0]==53268
    log('M11',version=v,rows=served['release']['rows'],fid=fid)
    db.row_factory=previous
   if branch=='G07':
    orc.write_table(grid,'/tmp/'+v+'forecast.orc')
    assert grid.equals(orc.ORCFile('/tmp/'+v+'forecast.orc').read())
   results.append(grid)
  db.close()
  if v=='v2.':
   if use_hive:
    deadline=clock()+210
    while batch.poll() is None:
     guard()
     if clock()>deadline:
      batch.terminate()
      raise TimeoutError('Hive')
     sample('hive-in-progress')
     time.sleep(3)
    log('hive-match',**hive_batch.verify(job))
   else:
    rc=batch.wait(timeout=75);f.close()
    piglog=Path('/tmp/pig.log').read_text(errors='replace')
    assert rc==0 and '(53016)' in piglog,piglog[-1800:]
   log('batch-verified',rows=53016)
  log('grid',version=v,sha=hashlib.sha256(Path('/tmp/'+v+'forecast.orc').read_bytes()).hexdigest())
  sample(v+'done')
 assert all(g.equals(results[0]) for g in results)
 final=sample('final')
 assert all(x['committed']==x['end'] and not x['alerts'] for x in final)
 assert len(set(identities))==1
 log('matched-id',fid=identities[0],quarter_timestamp_ms=common_ms)
 log('PASS',points=53268,matched=4,production='HOLD')
