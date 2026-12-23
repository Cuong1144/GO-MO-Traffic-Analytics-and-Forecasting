"""Read-only GO-MO P0 comparison for this specific VHDX and ext4 layout."""
from pathlib import Path
import struct,json,hashlib,datetime,bisect,collections
B=Path("tests/runtime/lambda2_a18")
live=Path("M00/runtime/wsl/ext4.vhdx")
meta=json.loads((B/"p8-sector-map.json").read_bytes())
def check(ok):
    if not ok: raise ValueError("Unexpected image layout or source changed")
def u(b,p,n=4):return int.from_bytes(b[p:p+n],"little")
def dt(x):return str(datetime.datetime.fromtimestamp(x,datetime.timezone(datetime.timedelta(hours=7))))
file=live.open("rb")
header=file.read(12<<20)
check(hashlib.sha256(header).hexdigest()==meta["raw_header_sha256"])
check(live.stat().st_size==meta["current_size"])
blocks=sorted(meta["blocks"])
diff=(B/"p8-old-blocks.tmp").read_bytes()
check(len(diff)==4096*len(blocks))
old={n:diff[i*4096:i*4096+4096] for i,n in enumerate(meta["blocks"])}
def block(n,prev):
    if prev and n in old:return old[n]
    index=n//256
    v=u(header,3*1048576+8*(index+index//4096),8)
    if (v&7) in (0,2,3):return bytes(4096)
    check(v&7==6)
    file.seek((v>>20)*1048576+n%256*4096)
    d=file.read(4096);check(len(d)==4096)
    return d

import tempfile,subprocess,os
check(os.getenv("WSL_DISTRO_NAME")=="GO-MO-P0")
with tempfile.TemporaryDirectory(dir="/dev/shm",prefix="p0-jbd-") as tmp:
 path=Path(tmp)/"metadata.img"
 with path.open("xb") as dest:
  dest.truncate(1<<40)
  for start,end in [(0,76),(524159,524288),(524288,524352),(532512,533408)]:
   for i in range(start,end):
    v=u(header,3*1048576+8*(i+i//4096),8)
    if v&7!=6:continue
    file.seek((v>>20)*1048576)
    data=file.read(1<<20)
    if data.count(b'\0')!=len(data):
     dest.seek(i<<20);dest.write(data)
  for n,row in old.items():
   dest.seek(n*4096);dest.write(row)
 with path.open("rb") as probe:
  for n in (9345,134184959,134184960,136414652):
   probe.seek(n*4096);check(probe.read(4096)==block(n,True))
 print("scratch MiB",path.stat().st_blocks//2048,flush=True)
 proc=subprocess.run(["/usr/sbin/e2fsck","-E","journal_only","-y",str(path)],capture_output=True,timeout=120,text=True)
 print(proc.returncode,proc.stdout[:220],proc.stderr[:300])
 check(proc.returncode in (0,1))
 def get(n):
  f.seek(n*4096);return f.read(4096)
 with path.open("rb") as f:
  check(int.from_bytes(get(134184960)[28:32],"big")==0)
  rem=[n for n in blocks if get(n)!=block(n,False)]
  # Compare every populated scratch data range to the source, including transient differences.
  ranges=set();present=set()
  pos=0
  import errno
  while pos < 1<<40:
   try: a=os.lseek(f.fileno(),pos,os.SEEK_DATA)
   except OSError as e:
    if e.errno==errno.ENXIO:break
    raise
   pos=os.lseek(f.fileno(),a,os.SEEK_HOLE)
   present.update(range(a//4096,pos//4096))
   ranges.update(range(a>>20,((pos-1)>>20)+1))
  extra=[]
  with path.open("rb") as rd:
   for i in sorted(ranges):
    v=u(header,3*1048576+8*(i+i//4096),8)
    rd.seek(i<<20);actual=rd.read(1<<20)
    if v&7==6:
     file.seek((v>>20)*1048576);expected=file.read(1<<20)
    else:expected=bytes(1<<20)
    if actual!=expected:
     for j in range(256):
      n=i*256+j
      if n in present and n not in old and actual[j*4096:j*4096+4096]!=expected[j*4096:j*4096+4096]:
       extra.append(n)
  print('extra',len(extra),extra[:12])
  f.seek(0)
  (B/"p8-replayed.tmp").write_bytes(b"".join(get(n) for n in sorted(blocks+extra)))
  print("remaining",len(rem),rem[:16])
  roles=json.loads((B/"p8-ext4-map.json").read_bytes())["current"]["roles"]
  print(collections.Counter(roles[str(n)][0][0] for n in rem))
  print("orphan",u(get(0),1024+232),"journal",get(134184960)[:32].hex())
  (B/"p8-journal-check.json").write_text(json.dumps(dict(rc=proc.returncode,extra=extra,remaining=rem,orphans=u(get(0),1024+232),journal_start=int.from_bytes(get(134184960)[28:32],"big"),scratch_only=True)))
