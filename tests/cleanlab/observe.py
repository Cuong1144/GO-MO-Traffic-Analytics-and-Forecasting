import os,collections,time,json,re,subprocess,ipaddress
from urllib.request import urlopen
assert os.environ['WSL_DISTRO_NAME']=='GO-MO-P0'
def read(p):
 with urlopen('http://127.0.0.1:'+p,timeout=6) as r:return r.read()
def listing(p):
 return [x['pathSuffix'] for x in json.loads(read('19870/webhdfs/v1/gomo/'+p+'?op=LISTSTATUS&user.name=gomo'))['FileStatuses']['FileStatus']]
for path in ['stream','raw/traffic','m11_demo','simulation']:
 try:
  l=listing(path);print(json.dumps(dict(path=path,total=len(l),examples=l[:12])))
 except Exception as e:print(json.dumps(dict(path=path,error=str(e))))
ports={8767,18767,28880,10000,9092,19000,13306,11000,9870,19870}
for i in range(20):
 page=read('10002/').decode()
 hive=[int(x) for x in re.findall('Total number of (?:sessions|queries): ([0-9]+)',page)]
 assert len(hive)>=2
 c=collections.Counter()
 for line in subprocess.check_output(['ss','-Hnt','state','established'],text=True).splitlines():
  a,b=line.split()[2:4]
  port=int(a.rsplit(':',1)[1])
  if port not in ports:continue
  ip=ipaddress.ip_address(b.rsplit(':',1)[0].strip('[]'))
  ip=getattr(ip,'ipv4_mapped',None) or ip
  c[str(port)+(' local' if ip.is_loopback else ' other')]+=1
 print(json.dumps(dict(t=time.time(),hive=hive,clients=c)),flush=True)
 if i<19:time.sleep(10)
