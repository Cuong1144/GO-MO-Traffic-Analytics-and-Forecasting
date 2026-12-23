from pathlib import Path
import gzip,hashlib,struct,json,time
b=Path("tests/runtime/lambda2_a18")
meta=json.loads((b/"cold.json").read_bytes())
live=Path("M00/runtime/wsl/ext4.vhdx")
stat=live.stat()
M=1<<20
def req(ok):
 if not ok: raise ValueError("Unexpected VHDX layout or changed file")
def table(head):
 req(head[:8]==b"vhdxfile" and head[2*M:2*M+8]==b"metadata" and struct.unpack_from("<Q",head,196640)[0]==3*M)
 mapping={}; flags=bytearray()
 for index,(v,) in enumerate(struct.iter_unpack("<Q",head[3*M:])):
  flags.append(v&7)
  if v&7==6:
   k=v>>20
   req(k>=12 and k not in mapping)
   mapping[k]=index
 return mapping,flags
with gzip.open(b/"cold.vhdx.gz","rb") as src,live.open("rb") as cur:
 old=src.read(12*M);now=cur.read(12*M)
 m1,f1=table(old);m2,f2=table(now)
 rev={v:k for k,v in m2.items()}
 req(f1==f2 and len(m1)==len(m2)==18531)
 h=hashlib.sha256(old);g=hashlib.sha256(now)
 index=12;changed=[];moved=0;delta=[];full=hashlib.sha256(now)
 req(old[2*M:3*M]==now[2*M:3*M] and m1==m2)
 req(not any(f1[i]==6 for i in range(4096,len(f1),4097)))
 diff=(b/"p8-old-blocks.tmp").open("xb")
 while data:=src.read(M):
  h.update(data)
  current=cur.read(M);full.update(current)
  if index in m1:
   idx=m1[index]; dest=rev[idx]
   moved+=dest!=index
   req(dest==index and len(current)==M)
   if data!=current:
    changed.append(idx)
    for j in range(256):
     a=data[j*4096:(j+1)*4096]; c=current[j*4096:(j+1)*4096]
     if a!=c:
      delta.append((idx-idx//4097)*256+j)
      diff.write(a)
  index+=1
 diff.close()
 req(index*M==meta["size"] and h.hexdigest()==meta["sha256"] and index>max(m1))
 req(stat.st_size==live.stat().st_size and stat.st_mtime_ns==live.stat().st_mtime_ns)
 doc=dict(changed_bat=changed,blocks=delta,current_sha256=full.hexdigest(),p0_sha256=h.hexdigest(),current_size=stat.st_size,mtime_ns=stat.st_mtime_ns,
    raw_header_sha256=g.hexdigest(),allocated_blocks=len(m1),moved=moved,different=len(changed),first_changes=changed[:20],
    same_metadata=old[2*M:3*M]==now[2*M:3*M],same_log=old[M:2*M]==now[M:2*M],replayed_log=False,production="HOLD")
 (b/"p8-sector-map.json").write_text(json.dumps(doc,indent=2))
 print(len(delta),changed,doc["current_sha256"])
