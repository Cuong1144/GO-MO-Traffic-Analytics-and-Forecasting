from urllib.request import urlopen
import json,hashlib,xml.etree.ElementTree as ET,time,pathlib,collections
out=pathlib.Path("tests/runtime/lab/observations")
out.mkdir(parents=True,exist_ok=True)
ids=set(json.loads(pathlib.Path('tests/runtime/lambda2_a18/e2e2/axis.json').read_bytes())['ids'])
assert len(ids)==4439
url='https://informo.madrid.es/informo/tmadrid/pm.xml'
t=time.monotonic()
for i in range(12):
 time.sleep(max(0,t+60*i-time.monotonic()))
 try:
  with urlopen(url,timeout=16) as r:
   data=r.read(10000000)
   stamp=r.headers.get('Last-Modified')
  root=ET.fromstring(data);rows=root.findall('pm');key=hashlib.sha256(data).hexdigest()
  assert len(rows)>0
  file=out/(key+'.xml')
  if not file.exists():file.write_bytes(data)
  s={int(x.findtext('idelem')) for x in rows};a=[x for x in rows if int(x.findtext('idelem')) in ids]
  report=dict(url=url,at=time.time(),modified=stamp,madrid=root.findtext('fecha_hora'),sha=key,rows=len(rows),distinct=len(s),match=len(ids&s),missing=len(ids-s),other=len(s-ids),fields=collections.Counter(k.tag for x in a for k in x if k.text),flags=collections.Counter(x.findtext('error') for x in a))
 except Exception as e:report=dict(at=time.time(),error=str(e))
 with (out/'measure.jsonl').open('a') as f:print(json.dumps(report),file=f)
 print(i,report.get('madrid'),report.get('match'),report.get('error'),flush=True)
