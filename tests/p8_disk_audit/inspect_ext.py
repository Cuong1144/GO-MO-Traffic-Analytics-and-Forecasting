"""Read-only GO-MO P0 comparison for this specific VHDX and ext4 layout."""
from pathlib import Path
import struct,json,hashlib,datetime,bisect,collections,sys
B=Path("tests/runtime/lambda2_a18")
r1=sys.argv[1:2]==["--r1"]
output=B/"p0-r1" if r1 else B
live=Path(sys.argv[2]) if r1 else Path("M00/runtime/wsl/ext4.vhdx")
meta=json.loads((B/"p8-sector-map.json").read_bytes())
def check(ok):
    if not ok: raise ValueError("Unexpected image layout or source changed")
def u(b,p,n=4):return int.from_bytes(b[p:p+n],"little")
def dt(x):return str(datetime.datetime.fromtimestamp(x,datetime.timezone(datetime.timedelta(hours=7))))
if r1:
    restore=json.loads((output/"restore.json").read_bytes())
    check(live.name.startswith("gomo-r1-") and restore["status"]=="PASS")
    check(restore["sha256"]==meta["current_sha256"] and live.stat().st_size==restore["size"])
    meta["mtime_ns"]=live.stat().st_mtime_ns
file=live.open("rb")
header=file.read(12<<20)
check(hashlib.sha256(header).hexdigest()==meta["raw_header_sha256"])
check(live.stat().st_mtime_ns==meta["mtime_ns"])
post="--post" in sys.argv
blocks=sorted(meta["blocks"]+(json.loads((B/"p8-journal-check.json").read_bytes())["extra"] if post else []))
if r1:
    blocks=[]
    meta["blocks"]=[]
diff=b"" if r1 else (B/("p8-replayed.tmp" if post else "p8-old-blocks.tmp")).read_bytes()
check(len(diff)==4096*len(blocks))
old={n:diff[i*4096:i*4096+4096] for i,n in enumerate(blocks if post else meta["blocks"])}
def block(n,prev):
    if prev and n in old:return old[n]
    index=n//256
    v=u(header,3*1048576+8*(index+index//4096),8)
    if (v&7) in (0,2,3):return bytes(4096)
    check(v&7==6)
    file.seek((v>>20)*1048576+n%256*4096)
    d=file.read(4096);check(len(d)==4096)
    return d
def walk(prev,files_only=False):
    read=lambda n:block(n,prev)
    sb=read(0)[1024:]
    check((u(sb,56,2),u(sb,24),u(sb,32),u(sb,40),u(sb,88,2),u(sb,254,2))==(0xef53,2,32768,8192,256,64))
    desc=b"".join(read(i) for i in range(1,129))
    roles={n:[] for n in blocks}
    def match(a,size):
        return blocks[bisect.bisect_left(blocks,a):bisect.bisect_left(blocks,a+size)]
    def mark(start,length,kind,ino=0):
        for n in match(start,length):roles[n].append((kind,ino))
    mark(0,1,"superblock");mark(1,128,"groups")
    owners={2:"/",8:"[ext4 journal]",7:"[resize inode]"}
    entries={}
    nodes={}
    changed={}
    def extent(e,ino,depth=0):
        check(u(e,0,2)==0xf30a and depth<7)
        for i in range(u(e,2,2)):
            p=12+i*12
            if u(e,6,2):
                pos=u(e,p+4)+65536**2*u(e,p+8,2)
                mark(pos,1,"extent-index",ino)
                yield from extent(read(pos),ino,depth+1)
            else:
                size=u(e,p+4,2)
                yield u(e,p+8)+65536**2*u(e,p+6,2),size if size<=32768 else size-32768,size>32768
    for g in range(8192):
        bb,ib,it,_,unused=struct.unpack_from("<IIIHH",desc,64*g)
        mark(bb,1,"block-bitmap");mark(ib,1,"inode-bitmap");mark(it,512,"inode-table")
        if unused==8192:continue
        used=int.from_bytes(read(ib)[:1024],"little")
        check(used.bit_count()==8192-unused)
        for j in range(512):
            mask=(used>>(16*j))&65535
            if not mask: continue
            d=read(it+j)
            other=block(it+j,not prev) if it+j in old else d
            for k in range(16):
                if not mask&(1<<k): continue
                ino=1+8192*g+j*16+k
                r=d[k*256:k*256+256];o=other[k*256:k*256+256]
                typ=u(r,0,2)>>12
                if r!=o:
                    changed[ino]=dict(block=it+j,size=u(r,4)+u(r,108)*2**32,mtime=dt(u(r,16)),ctime=dt(u(r,12)),atime=dt(u(r,8)),type=typ,fields=[x for x in range(0,256,4) if r[x:x+4]!=o[x:x+4]])
                if u(r,104):mark(u(r,104),1,"xattr",ino)
                if not u(r,32)&0x80000:continue
                for start,count,unwritten in extent(r[40:100],ino):
                    mark(start,count,"journal" if ino==8 else "directory" if typ==4 else "reserved" if unwritten else "payload",ino)
                    if typ!=4 or unwritten:continue
                    for b in range(start,start+count):
                        buf=read(b);p=0
                        while p+8<=4096:
                            child,length,l,kind=struct.unpack_from("<IHBB",buf,p)
                            if length<8 or p+length>4096:break
                            name=buf[p+8:p+8+l].decode(errors="replace")
                            if child and name not in (".",".."):
                                entries.setdefault(child,[]).append((ino,name))
                            p+=length
    def path(i,depth=0):
        if i in owners:return owners[i]
        if i not in entries or depth>60:return "[inode "+str(i)+"]"
        parent,name=entries[i][0]
        owners[i]=path(parent,depth+1).rstrip("/")+"/"+name
        return owners[i]
    for i,v in changed.items():v["path"]=path(i)
    report={}
    for n,items in roles.items():
        if not items:
            bb=u(desc,n//32768*64)
            items=[("unresolved" if read(bb)[n%32768//8]&(1<<(n%8)) else "free",0)]
        report[n]=[(role,i,path(i) if i else "") for role,i in items]
    if files_only:return {path(i):i for i in entries},desc,extent
    counts=collections.Counter()
    for i in entries:
        p=path(i)
        if p.startswith(("/var/lib/gomo/","/var/lib/mysql/","/opt/gomo/")):
            counts["/".join(p.split("/")[:5])]+=1
    return dict(counts=counts,mount=dt(u(sb,44)),write=dt(u(sb,48)),clean=u(sb,58,2),needs_recovery=bool(u(sb,96)&4),roles=report,changed=changed)
results={"restored":walk(False)} if r1 else {k:walk(prev) for k,prev in [("p0",True),("current",False)]}
check(live.stat().st_mtime_ns==meta["mtime_ns"])
(output/("p8-post-map.json" if post else "p8-ext4-map.json")).write_text(json.dumps(results,indent=1))
for key,doc in results.items():
    print(key,doc["mount"],doc["write"],doc["clean"],doc["needs_recovery"],len(doc["changed"]),collections.Counter(a for v in doc["roles"].values() for a,i,p in v))
