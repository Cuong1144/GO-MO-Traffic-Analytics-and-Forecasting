import json,os,subprocess as sp,ipaddress,time,collections
from urllib.request import urlopen
from pathlib import Path
assert os.environ['WSL_DISTRO_NAME']=='GO-MO-P0'
def get(url):
 with urlopen('http://127.0.0.1:'+url,timeout=7) as f:return json.load(f)
def local(ip):
 try:
  addr=ipaddress.ip_address(str(ip).strip('/'))
  return 'loopback' if (getattr(addr,'ipv4_mapped',None) or addr).is_loopback else 'other'
 except ValueError:return 'unknown'
out={'at':time.time(),'scope':'GO-MO-P0'}
for p in ['/gomo','/gomo/raw','/gomo/v2','/gomo/simulation','/gomo/clean']:
 try:
  items=get('19870/webhdfs/v1'+p+'?op=LISTSTATUS&user.name=gomo')['FileStatuses']['FileStatus']
  out[p]=dict(total=len(items),directories=[r['pathSuffix'] for r in items if r['type']=='DIRECTORY'][:35])
 except Exception as e:out[p]=str(e)
for q in ('sessions','queries/active','queries/historical'):
 try:
  rows=get('10002/api/v1/'+q)
  out[q]=dict(count=len(rows),clients=dict(collections.Counter(local(x.get('ipAddress',x.get('clientAddress'))) for x in rows)),fields=list(rows[0]) if rows else [])
 except Exception as e:out[q]=str(e)
for label,sql in [('mysql_clients','SELECT IF(HOST IN ("localhost","127.0.0.1","::1"),"local",IF(HOST IS NULL,"unknown","other")),SUM(CURRENT_CONNECTIONS),SUM(TOTAL_CONNECTIONS) FROM performance_schema.hosts GROUP BY 1'),('mysql_logging','SELECT @@general_log,@@performance_schema'),('mysql_remote_grants','SELECT count(*) FROM mysql.user WHERE host NOT IN ("localhost","127.0.0.1","::1")'),('hive_tables','SELECT TBL_TYPE, COUNT(*) FROM gomo_metastore.TBLS GROUP BY TBL_TYPE')]:
 p=sp.run(['mysql','-NB','-e',sql],capture_output=True,text=True,timeout=8)
 out[label]=p.stdout.splitlines() if p.returncode==0 else 'unavailable'
out['hive_op_files']=sum(p.is_file() for p in Path('/tmp/gomo/operation_logs').rglob('*'))
print(json.dumps(out,indent=2))
