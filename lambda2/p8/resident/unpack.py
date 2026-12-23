"""Unpack a trusted, digest-pinned clone bundle into empty paths only."""
from pathlib import Path
import argparse,gzip,hashlib,json,os,shutil,sqlite3,subprocess,tarfile,tempfile
from contextlib import closing

def check(ok,message):
    if not ok:
        raise RuntimeError(message)

def digest(path):
    h=hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda:f.read(1048576),b""):
            h.update(chunk)
    return h.hexdigest()

def install(archive,sha,test):
    check(os.getenv("WSL_DISTRO_NAME")=="GO-MO-P0" and os.geteuid()==0,"Clone only")
    check(len(sha)==64 and digest(archive)==sha,"Archive digest")
    app=Path("/opt/gomo-p8")
    state=Path("/var/lib/gomo-p8")
    work=Path("/var/lib/gomo/v2")
    units=Path("/tmp/units" if test else "/etc/systemd/system")
    if test:
        for p in (app,state,work,Path("/tmp")):
            check(p.is_mount() and (p==Path("/tmp") or not any(p.iterdir())),"Missing isolated mount "+str(p))
        units.mkdir()
    else:
        check(not app.exists() and not state.exists() and not list(units.glob("gomo-p8-*")),"Existing installation")
        check(min(shutil.disk_usage(p).free for p in ("/var","/mnt/d"))>=27*2**30,"Disk reserve")
    os.umask(0o077)
    with tempfile.TemporaryDirectory() as t:
        temp=Path(t)
        with tarfile.open(archive,"r:gz") as pkg:
            for member in pkg:
                name=Path(member.name)
                check(not name.is_absolute() and ".." not in name.parts and name.parts[0] in ("app","units","seed"),"Path")
                if member.isdir():
                    continue
                check(member.isfile(),"Non-file")
                dest=temp/name
                dest.parent.mkdir(parents=True,exist_ok=True)
                with dest.open("xb") as out:
                    shutil.copyfileobj(pkg.extractfile(member),out)
        seed=temp/"seed"
        proof=json.loads((seed/"manifest.json").read_bytes())
        run=proof["run"]
        check(run.isalnum() and run.startswith("e2e") and proof["production"]=="HOLD","Seed")
        data=work/run
        check(not data.exists(),"Existing data")
        for name,item in proof["files"].items():
            check(Path(name).name==name and digest(seed/name)==item["sha256"],"Seed hash")
        for name in ("queue.db","speed.sqlite"):
            with gzip.open(seed/(name+".gz"),"rb") as src,(temp/name).open("xb") as dest:
                shutil.copyfileobj(src,dest)
            check(digest(temp/name)==proof["files"][name+".gz"]["raw"],"Database digest")
            with closing(sqlite3.connect((temp/name).as_uri()+"?mode=ro",uri=True)) as db:
                check(db.execute("PRAGMA quick_check").fetchall()==[("ok",)],"Database integrity")
                if name=="queue.db":
                    check(db.execute("SELECT run FROM queue ORDER BY rowid DESC LIMIT 1").fetchone()==(run,)
                          and db.execute("SELECT COUNT(*) FROM queue WHERE state!='done'").fetchone()[0]==0,"Unfinished input")
                else:
                    check(db.execute("SELECT COUNT(*) FROM forecast_point WHERE id=?",(proof["forecast"],)).fetchone()[0]==53268,"Forecast")
        data.mkdir(parents=True)
        state.mkdir(exist_ok=test)
        for name in ("preview.json","status.json"):
            shutil.copyfile(seed/name,data/name)
        shutil.move(temp/"speed.sqlite",data/"speed.sqlite")
        shutil.move(temp/"queue.db",state/"queue.db")
        shutil.copytree(temp/"app",app,dirs_exist_ok=test)
        for unit in (temp/"units").iterdir():
            check(unit.name.startswith("gomo-p8-"),"Unit")
            with (units/unit.name).open("xb") as out:
                out.write(unit.read_bytes())
        print("Installed",run,flush=True)
    if not test:
        subprocess.run(["systemctl","daemon-reload"],check=True)
        subprocess.run(["systemctl","enable","--now","gomo-p8-feed.service","gomo-p8-worker.service",
                        "gomo-p8-serve.service","gomo-p8-watch.timer"],check=True)

if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("archive",type=Path)
    p.add_argument("sha")
    p.add_argument("--isolated-test",action="store_true")
    args=p.parse_args()
    install(args.archive,args.sha,args.isolated_test)
