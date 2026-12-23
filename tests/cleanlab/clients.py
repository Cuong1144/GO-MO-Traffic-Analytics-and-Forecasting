import os,sys,json,subprocess,time,ipaddress
assert os.environ.get("WSL_DISTRO_NAME")=="GO-MO-P0"
sys.path.insert(0,"/opt/gomo/kafka-python/lib/python3.10/site-packages")
from confluent_kafka.admin import AdminClient
a=AdminClient({'bootstrap.servers':'127.0.0.1:9092','client.id':'read-only-review'})
l=a.list_consumer_groups(request_timeout=10).result()
assert not l.errors
names=sorted(x.group_id for x in l.valid)
out={}
if names:
 for name,f in a.describe_consumer_groups(names,request_timeout=10).items():
  v=f.result()
  out[name]=dict(state=v.state.name,members=len(v.members),nonlocal_count=sum(x.host.strip('/') not in ('localhost','127.0.0.1','::1') for x in v.members))
print(json.dumps(dict(at=time.time(),scope='GO-MO-P0',groups=out),indent=2))
