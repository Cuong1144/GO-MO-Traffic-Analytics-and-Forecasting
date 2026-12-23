"""P0-R1 uses the immutable P0 image plus replacement blocks and the final size."""
import gzip,hashlib,json,os,shutil,sys,time,zipfile,subprocess
from pathlib import Path

B=Path("tests/runtime/lambda2_a18")
R=B/"p0-r1"
P0=B/"cold.vhdx.gz"
V1=Path("M00/runtime/wsl/ext4.vhdx")
M=1<<20

def require(value,why):
    if not value:
        raise ValueError(why)

def digest(path):
    h=hashlib.sha256()
    with path.open("rb") as f:
        for data in iter(lambda:f.read(4*M),b""):
            h.update(data)
    return h.hexdigest()

def read(path):
    return json.loads(path.read_bytes())

def save(path,value):
    with path.open("x",encoding="utf8") as f:
        json.dump(value,f,indent=2)

def stopped():
    data=subprocess.check_output(["wsl.exe","-l","--running","-q"]).replace(b"\x00",b"").decode()
    names=[n.strip() for n in data.splitlines()]
    require("GO-MO" not in names and "GO-MO-P0" in names,"WSL isolation")

def capture():
    stopped()
    audit=read(B/"p8-v1-reconciliation.json")
    cold=read(B/"cold.json")
    mapping=read(B/"p8-sector-map.json")
    st=V1.stat()
    require(st.st_mtime_ns==mapping["mtime_ns"] and st.st_size==mapping["current_size"] and
            audit["data_equivalence"]=="PASS" and cold["sha256"]==audit["baseline"],"Unverified baseline")
    require(len(cold["files"])==248 and all(digest(Path(p))==sha for p,sha in cold["files"].items()),"Source drift")
    require(shutil.disk_usage(B).free>27*1024*M,"Insufficient space")
    R.mkdir()
    archive=R/"delta.zip"
    h0=hashlib.sha256()
    h1=hashlib.sha256()
    ids=[]
    with gzip.open(P0,"rb") as base,V1.open("rb") as current,zipfile.ZipFile(archive,"x",zipfile.ZIP_DEFLATED,compresslevel=1) as dest:
        for i in range((cold["size"]+M-1)//M):
            if i%4096==0:
                print("MiB",i,flush=True)
            old=base.read(M)
            data=current.read(M)
            h0.update(old)
            h1.update(data)
            if data and data!=old[:len(data)]:
                ids.append(i)
                dest.writestr(str(i),data)
        require(not base.read(1) and not current.read(1),"Length")
    require(h0.hexdigest()==cold["sha256"] and h1.hexdigest()==audit["source"],"Image digest")
    stopped()
    require(V1.stat().st_mtime_ns==st.st_mtime_ns and V1.stat().st_size==st.st_size,"V1 changed")
    result=dict(name="P0-R1",captured=time.time(),size=st.st_size,source_mtime_ns=st.st_mtime_ns,
                sha256=h1.hexdigest(),parent=h0.hexdigest(),cold_manifest=digest(B/"cold.json"),
                evidence=digest(B/"p8-v1-reconciliation.json"),delta=digest(archive),blocks=ids,
                files=cold["files"],production="HOLD")
    save(R/"manifest.json",result)
    print(result["sha256"],len(ids),archive.stat().st_size)

def restore(path):
    native=os.name=="nt"
    if native:
        stopped()
    else:
        require(os.environ.get("WSL_DISTRO_NAME")=="GO-MO-P0","Wrong distro")
    temp=Path("C:/Users/cuong/AppData/Local/Temp" if native else "/mnt/c/Users/cuong/AppData/Local/Temp")
    require(path.parent.resolve()==temp and
            path.name.startswith("gomo-r1-") and path.name.endswith(".vhdx"),"Only temporary image")
    doc=read(R/"manifest.json")
    require(doc["parent"]==read(B/"cold.json")["sha256"] and digest(R/"delta.zip")==doc["delta"],"Chain")
    require(shutil.disk_usage(path.parent).free>doc["size"]+10*1024*M,"C reserve")
    h0=hashlib.sha256()
    h1=hashlib.sha256()
    with gzip.open(P0,"rb") as base,zipfile.ZipFile(R/"delta.zip") as delta,path.open("xb") as out:
        require(delta.namelist()==list(map(str,doc["blocks"])),"Unexpected blocks")
        i=0
        while data:=base.read(M):
            h0.update(data)
            if i*M<doc["size"]:
                chunk=delta.read(str(i)) if i in doc["blocks"] else data
                chunk=chunk[:doc["size"]-i*M]
                h1.update(chunk)
                out.write(chunk)
            if i%4096==0: print("Restored MiB",i,flush=True)
            i+=1
        out.flush()
        os.fsync(out.fileno())
    require(path.stat().st_size==doc["size"] and h0.hexdigest()==doc["parent"] and
            h1.hexdigest()==doc["sha256"]==digest(path),"Restored image differs")
    if native:
        stopped()
        subprocess.run(["wsl.exe","-d","GO-MO-P0","-u","root","--","python3","-B",
                        "tests/p8_disk_audit/r1_image.py","check-clone",
                        "/mnt/c/Users/cuong/AppData/Local/Temp/"+path.name],check=True)
    save(R/"restore.json",dict(status="PASS",sha256=h1.hexdigest(),parent=h0.hexdigest(),
          size=doc["size"],distro="GO-MO-P0",readback=True,booted=False,production="HOLD",
          reconstruction="Windows" if native else "GO-MO-P0"))
    print("RESTORED",h1.hexdigest())

if __name__=="__main__":
    if sys.argv[1:] == ["capture"]: capture()
    elif len(sys.argv)==3 and sys.argv[1]=="restore": restore(Path(sys.argv[2]))
    elif len(sys.argv)==3 and sys.argv[1]=="check-clone":
        require(os.environ.get("WSL_DISTRO_NAME")=="GO-MO-P0","Wrong distro")
        path=Path(sys.argv[2])
        doc=read(R/"manifest.json")
        require(path.stat().st_size==doc["size"] and digest(R/"delta.zip")==doc["delta"],"Size or delta")
        with path.open("rb") as f,zipfile.ZipFile(R/"delta.zip") as delta:
            require(f.read(8)==b"vhdxfile","Header")
            for i in doc["blocks"]:
                f.seek(i*M)
                require(f.read(M)==delta.read(str(i)),"Clone block mismatch")
        save(R/"clone-check.json",dict(blocks=len(doc["blocks"]),distro="GO-MO-P0",status="PASS"))
    else: raise SystemExit("capture | restore TEMP_PATH")
