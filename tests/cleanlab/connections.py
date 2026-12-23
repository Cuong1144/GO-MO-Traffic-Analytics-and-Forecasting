import os,ipaddress,subprocess,collections,json,time
assert os.environ['WSL_DISTRO_NAME']=='GO-MO-P0'
ports={8767,18767,28880,10000,9092,19000,13306,11000,9870}
def check():
 rows=collections.Counter()
 for line in subprocess.check_output(['ss','-Hnt','state','established'],text=True).splitlines():
  a,b=line.split()[2:4]
  port=int(a.rsplit(':',1)[1])
  if port not in ports:continue
  ip=ipaddress.ip_address(b.rsplit(':',1)[0].strip('[]'))
  ip=getattr(ip,'ipv4_mapped',None) or ip
  rows[(port,ip.is_loopback)]+=1
 return dict(at=time.time(),sockets=[[port,local,n] for (port,local),n in rows.items()])
for i in range(4):
 print(json.dumps(check()),flush=True)
 if i<3:time.sleep(2)
