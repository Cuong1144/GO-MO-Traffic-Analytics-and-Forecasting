"""Read the restored VHDX from GO-MO-P0, rebuild each SQLite store in private RAM."""
from pathlib import Path
from contextlib import closing
import os,sys,sqlite3,tempfile,hashlib,shutil
from r1_image import read,save,require,M,R,B

def rebuild(image):
    require(os.getenv("WSL_DISTRO_NAME")=="GO-MO-P0","Clone only")
    require(image.parent.resolve()==Path("/mnt/c/Users/cuong/AppData/Local/Temp")
            and image.name.startswith("gomo-r1-"),"Only the trial image")
    manifest=read(R/"manifest.json")
    require(image.stat().st_size==manifest["size"] and
            read(R/"restore.json")["sha256"]==manifest["sha256"],"Image mismatch")
    require(shutil.disk_usage("/dev/shm").free>1200*M,"RAM scratch unavailable")
    stores=read(B/"p8-business-compare.json")["databases"]
    result={}
    def number(buf,index,size=4):
        return int.from_bytes(buf[index:index+size],"little")
    with image.open("rb") as src:
        header=src.read(12*M)
        require(hashlib.sha256(header).hexdigest()==read(B/"p8-sector-map.json")["raw_header_sha256"],"Wrong BAT")
        def blocks(start,count):
            while count:
                index,offset=divmod(start,256)
                entry=number(header,3*M+8*(index+index//4096),8)
                step=min(count,256-offset)
                if entry&7==6:
                    src.seek((entry>>20)*M+offset*4096)
                    data=src.read(step*4096)
                    require(len(data)==step*4096,"Short read")
                    yield data
                else:
                    require(entry&7 in (0,2,3),"Unexpected allocation")
                    yield bytes(step*4096)
                start+=step
                count-=step
        def page(n):
            return next(blocks(n,1))
        def extents(root,depth=0):
            require(depth<=5 and number(root,0,2)==0xf30a,"Not ext4 extents")
            for i in range(number(root,2,2)):
                pos=12+12*i
                if number(root,6,2):
                    child=number(root,pos+4)+(number(root,pos+8,2)<<32)
                    yield from extents(page(child),depth+1)
                else:
                    size=number(root,pos+4,2)
                    require(0<size<=32768,"Unused extent")
                    yield number(root,pos),number(root,pos+8)+(number(root,pos+6,2)<<32),size
        for name,record in stores.items():
            require(Path(name).name==name and name.endswith(".sqlite"),"Invalid store")
            group,k=divmod(record["inode"]-1,8192)
            base=number(page(1+group//64),64*(group%64)+8)
            inode=page(base+k//16)[(k%16)*256:][:256]
            h=hashlib.sha256()
            with tempfile.TemporaryDirectory(dir="/dev/shm") as tmp:
                path=Path(tmp)/name
                with path.open("xb") as dst:
                    for logical,start,count in extents(inode[40:100]):
                        require(dst.tell()==logical*4096,"Hole or overlap")
                        for buf in blocks(start,count):
                            dst.write(buf)
                            h.update(buf)
                require(h.hexdigest()==record["sha256"] and path.stat().st_size==number(inode,4),"Store mismatch")
                with closing(sqlite3.connect(path.as_uri()+"?mode=ro&immutable=1",uri=True)) as db:
                    db.execute("PRAGMA trusted_schema=OFF")
                    require(db.execute("PRAGMA quick_check").fetchall()==[("ok",)],"Bad store")
                    counts=[[t,db.execute('SELECT count(*) FROM "'+t.replace('"','""')+'"').fetchone()[0]]
                            for t, in db.execute("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")]
                    require(counts==record["checked"],"Row parity")
                result[name]=dict(sha256=h.hexdigest(),tables=len(counts),rows=sum(n for _,n in counts))
                print("PASS",name,result[name]["rows"],flush=True)
    require(len(result)==5,"Missing store")
    save(R/"clone-stores.json",dict(distro="GO-MO-P0",status="PASS",image=manifest["sha256"],stores=result))

if __name__=="__main__":
    rebuild(Path(sys.argv[1]))
