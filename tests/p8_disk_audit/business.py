from inspect_ext import *
paths,desc,extent=walk(False,True)
def inode(i):
 g,k=divmod(i-1,8192)
 n=u(desc,64*g+8)+k//16
 return block(n,False)[(k%16)*256:][:256]
def collect(i):
 r=inode(i)
 size=u(r,4)+u(r,108)*2**32
 if not size:return b''
 data=bytearray()
 for a,l,unwritten in extent(r[40:100],i):
  for n in range(a,a+l):
   data.extend(block(n,False))
 return data[:size]

import tempfile,sqlite3
from contextlib import closing
proof=json.loads((B/"p0/restore.json").read_bytes())["db"]
report={}
for p,i in paths.items():
 name=p.split("/")[-1]
 if not p.startswith(('/var/lib/gomo/m14/','/var/lib/gomo/m16/')) or name not in proof:continue
 check(p+"-wal" not in paths and name not in report)
 with tempfile.TemporaryDirectory() as tmp:
  current=Path(tmp)/name
  r=inode(i)
  with current.open("xb") as out:
   for start,count,unwritten in extent(r[40:100],i):
    check(not unwritten)
    for n in range(start,start+count):out.write(block(n,False))
  check(current.stat().st_size==u(r,4)==proof[name]["bytes"])
  baseline=(B/"p0"/name).resolve()
  info=dict(path=p,changed_tables=[],checked=[],inode=i)
  def hashed(f):
   with f.open("rb") as src:return hashlib.file_digest(src,"sha256").hexdigest()
  info["sha256"]=hashed(current)
  check(hashed(baseline)==proof[name]["sha256"])
  with closing(sqlite3.connect(current.as_uri()+"?mode=ro&immutable=1",uri=True)) as db:
   db.execute("PRAGMA trusted_schema=OFF")
   check(db.execute("PRAGMA quick_check").fetchall()==[("ok",)])
   db.execute("ATTACH DATABASE ? AS ref",(baseline.as_uri()+"?mode=ro&immutable=1",))
   def schema(which):return db.execute("SELECT name,sql FROM "+which+".sqlite_schema WHERE type='table' ORDER BY name").fetchall()
   check(schema("main")==schema("ref"))
   for t,_ in schema("main"):
    q='"'+t.replace('"','""')+'"'
    same=True;count=0
    cursors=[db.execute("SELECT * FROM "+w+"."+q+" NOT INDEXED") for w in ["main","ref"]]
    while True:
     left,right=[c.fetchmany(1024) for c in cursors]
     if not left and not right:break
     count+=len(left)
     if left!=right:same=False
    if not same:info["changed_tables"].append(t)
    info["checked"].append([t,count])
   report[name]=info
   print(name,len(info["checked"]),info["changed_tables"],flush=True)
check(len(report)==5)
raw=collect(paths["/var/lib/gomo/kafka/recovery-point-offset-checkpoint"]).decode().splitlines()
ends={(topic,int(p)):int(end) for topic,p,end in (s.split() for s in raw[2:])}
positions=json.loads((B/"p0/shutdown.json").read_bytes())["positions"]
topics=["gomo.traffic.raw"]*2+["gomo.traffic.clean"]*2+["gomo.traffic.15m"]+["gomo.forecast"]*2
check(len(positions)==21 and all(n==end==ends[topics[int(g[1:])-1],p] for g,p,n,end in positions))
check(live.stat().st_mtime_ns==meta["mtime_ns"])
(output/"p8-business-compare.json").write_text(json.dumps(dict(databases=report,aligned=21,checkpoint=raw[2:],production="HOLD"),indent=1))

def vint():
 global off
 val=0
 for i in range(10):
  x=d[off];off+=1;val|=(x&127)<<(i*7)
  if x<128:return (val>>1)^-(val&1)
 raise ValueError()
def take(n):
 global off
 off+=n
 return d[off-n:off]
offsets={};types=collections.Counter()
for p,i in paths.items():
 if '/__consumer_offsets-' not in p or not p.endswith('.log'):continue
 d=collect(i)
 off=0
 while off<len(d):
  end=off+12+int.from_bytes(d[off+8:off+12],"big")
  check(d[off+16]==2 and not d[off+22]&7)
  count=int.from_bytes(d[off+57:off+61],"big")
  off+=61
  for _ in range(count):
   length=vint();finish=off+length
   take(1);vint();vint()
   k=take(vint());size=vint()
   v=take(max(0,size));off=finish
   version=int.from_bytes(k[:2],"big")
   types[version]+=1
   if version not in (0,1):continue
   j=4+int.from_bytes(k[2:4],"big");group=bytes(k[4:j]).decode()
   m=j+2+int.from_bytes(k[j:j+2],"big")
   topic=bytes(k[j+2:m]).decode()
   part=int.from_bytes(k[m:m+4],"big")
   offsets[group,topic,part]=int.from_bytes(v[2:10],"big") if size>=10 else None
  check(off==end)

names=["gomo-"+s for s in ("raw-archive","cleaning","statistics","aggregation","inference","forecast-serving","forecast-archive")]
baseline=json.loads((B/"p0/shutdown.json").read_bytes())["positions"]
committed=[]
for group,p,expected,end in baseline:
 name=names[int(group[1:])-1]
 (topic,n),=[(t,val) for (g,t,k),val in offsets.items() if g==name and k==p]
 committed.append(dict(group=group,name=name,topic=topic,partition=p,next=n,baseline=expected))
print(len(committed),[x for x in committed if x["next"]!=x["baseline"]])
(output/"p8-kafka-committed.json").write_text(json.dumps(committed,indent=1))

import hashlib
out={}
for p,i in paths.items():
 name=p.split("/")[-1]
 if not p.startswith(('/var/lib/gomo/m14/','/var/lib/gomo/m16/')) or not (B/"p0"/name).is_file() or not name.endswith(".sqlite"): continue
 with (B/"p0"/name).open("rb") as ref:
  pages=0;changed=0; fields=[];h=hashlib.sha256()
  for start,count,unwritten in extent(inode(i)[40:100],i):
   check(not unwritten)
   for n in range(start,start+count):
    actual=block(n,False);h.update(actual)
    expected=ref.read(4096);check(len(expected)==4096)
    if actual!=expected:
     changed+=1
     if pages==0:fields=[j for j in range(4096) if expected[j]!=actual[j]][:24]
    pages+=1
  check(not ref.read(1))
  out[name]=dict(pages=pages,different=changed,first_page_bytes=fields,digest=h.hexdigest())
(output/"p8-sqlite-pages.json").write_text(json.dumps(out,indent=1))
if r1:
 for name in ("p8-business-compare.json","p8-kafka-committed.json","p8-sqlite-pages.json"):
  check(json.loads((output/name).read_bytes())==json.loads((B/name).read_bytes()))
 check(len(committed)==21 and all(x["next"]==x["baseline"] for x in committed))
 check(not any(v["changed_tables"] for v in report.values()))
 check(not results["restored"]["needs_recovery"] and results["restored"]["clean"]==1)
 check(live.stat().st_mtime_ns==meta["mtime_ns"])
 print("PASS R1 business readback")
print([(name,info["different"],info["first_page_bytes"]) for name,info in out.items()])
