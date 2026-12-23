"""Online SQLite backup, isolated restore, generation verification and HTTP readback."""
from contextlib import closing
from pathlib import Path
from hashlib import sha256
import gzip,json,shutil,sqlite3,time,os
from urllib.request import urlopen
from M11 import store
from lambda2.p2 import http_drill as hd, schema, serve, sync
from lambda2.p6.proxy import serve as listen
from ..limits import require
from .inspect_service import report,read,base,state

def hashfile(path):
    h=sha256()
    with path.open("rb") as f:
        for block in iter(lambda:f.read(1048576),b""):
            h.update(block)
    return h.hexdigest()

def trial():
    before=report()
    run=before["run"]
    require(before["runtime"]["stage"]=="idle" and not before["runtime"]["failed"]
            and all(row[2]=="done" for row in before["queue"]),"Queue not settled")
    require(os.path.ismount("/tmp") and shutil.disk_usage("/mnt/d").free>18.5*2**30,"Reserve")
    work=Path("/var/lib/gomo/v2")/run
    proof=base/run
    target=state/("restore-"+str(time.time_ns()))
    target.mkdir(mode=0o700)
    files={}
    for path in (state/"queue.db",work/"speed.sqlite"):
        copy=Path("/tmp")/path.name
        with closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True)) as source,closing(sqlite3.connect(copy)) as dest:
            source.backup(dest,pages=512)
        compressed=target/(path.name+".gz")
        with copy.open("rb") as src,gzip.open(compressed,"xb",compresslevel=1) as out:
            shutil.copyfileobj(src,out,1024*1024)
        expected=hashfile(copy)
        restored=Path("/tmp")/("restored-"+path.name)
        with gzip.open(compressed,"rb") as src,restored.open("xb") as out:
            shutil.copyfileobj(src,out,1024*1024)
        require(hashfile(restored)==expected,"Restore digest")
        with closing(sqlite3.connect(restored.as_uri()+"?mode=ro",uri=True)) as db:
            require(db.execute("PRAGMA integrity_check").fetchall()==[("ok",)],"SQLite integrity")
            if path.name=="queue.db":
                require(db.execute("SELECT * FROM queue ORDER BY rowid").fetchall()==before["queue"],"Queue drift")
        files[compressed.name]=dict(sha256=hashfile(compressed),raw=expected,size=compressed.stat().st_size)
        print("Restored",path.name)
    for path in [work/"preview.json",work/"status.json",proof/"sealed.json",proof/"09-sql.json",proof/"05-sinks.json"]:
        shutil.copyfile(path,target/path.name)
        files[path.name]=dict(sha256=hashfile(target/path.name))
    verify_reader(restored,target,before)
    doc=dict(run=run,forecast=before["forecast"],tables=14,files=files,path=str(target),production="HOLD")
    (target/"manifest.json").write_text(json.dumps(doc,indent=2))
    print("RESTORED",json.dumps(doc))

def verify_reader(restored,target,before):
    from itertools import product
    from lambda2.p2.verify import stable,difference
    from lambda2.p6.candidate import Snapshot
    hd.trial.STATE=hd.a.STATE=hd.WORK/"stores"
    hd.trial.select_trial()
    schema.SOCKET=hd.SOCKET
    serve.CONFIG,serve.STATE=hd.a.STATE/"readers.json",hd.a.STATE
    with hd.mysql(),closing(store.connect(restored)) as db:
        hd.setup()
        serve.routes(["mysql"]*3)
        with schema.connect("load") as writer,writer.cursor() as c:
            c.execute("INSERT INTO generations(cut,stage) VALUES (%s,'loading')",(json.dumps(sync.cut(db)),))
            gen=c.lastrowid
            sync.sql_load(db,writer,gen)
            tables=sync.compare(db,writer,gen)
            require(len(tables)==14 and tables==read(target/"09-sql.json")["tables"],"Table hashes")
            c.execute("UPDATE generations SET stage='verified' WHERE gen=%s",(gen,))
            sync.promote(writer,gen,0)
        stream=before["runtime"]["published"]
        args=(restored,(hd.a.STATE/"read.secret").read_text(),gen,stream,1001,1001,None,stream)
        reference=stable(serve.render(dict.fromkeys(serve.FEATURES,"sqlite"),*args))
        with closing(Snapshot()) as reader:
            for modes in product(("mysql","sqlite"),repeat=3):
                cfg=dict(zip(serve.FEATURES,modes))
                difference(reference,stable(serve.render(cfg,*args)),str(modes))
                difference(reference,stable(reader(cfg,*args)),str(modes))
            require(reader.reads==1,"Unexpected snapshot count")
        with listen(28886,serve.handler(None,(hd.a.STATE/"read.secret").read_text(),gen)):
            def fetch(port):
                with urlopen(f"http://127.0.0.1:{port}/api/status?sensor=1001&forecast_sensor=1001",timeout=8) as f:
                    d=json.load(f)
                return [d["observed"]["stream"],d["observed"]["revision"],d["forecast"]["release"]["id"],
                        d["forecast"]["sensor"]["points"],d["comparisons"]]
            require(fetch(28886)==fetch(28880),"Restored HTTP differs")
    after=report()
    require(all(before[k]==after[k] for k in ("run","queue","forecast","runtime","points")),"Live state changed")

def recheck(source):
    before=report()
    saved,=[json.loads(line[9:]) for line in (source.parent/"p8-restore-trial.log").read_text().splitlines()
            if line.startswith("RESTORED ")]
    target=Path(saved["path"])
    require(target.resolve()==target and target.parent==state and read(target/"manifest.json")==saved
            and before["forecast"]==saved["forecast"],"Snapshot identity")
    restored=Path("/tmp/reader.sqlite")
    with gzip.open(target/"speed.sqlite.gz","rb") as src,restored.open("xb") as dest:
        shutil.copyfileobj(src,dest,1024*1024)
    require(hashfile(restored)==saved["files"]["speed.sqlite.gz"]["raw"],"Snapshot digest")
    verify_reader(restored,target,before)
    print("READERS",json.dumps(dict(forecast=before["forecast"],modes=8,tables=14,http=True)))
