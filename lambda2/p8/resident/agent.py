"""Durable one-at-a-time clone replay queue. Never adopts an interrupted namespace."""
import json,os,sys,time,subprocess,secrets,sqlite3,shutil
from pathlib import Path
from contextlib import closing
from urllib.request import urlopen
from capacity import budget

ROOT=Path("/opt/gomo-p8")
BASE=ROOT/"tests/runtime/lambda2_a18"
STATE=Path("/var/lib/gomo-p8")
WORK=Path("/var/lib/gomo/v2")
SCRIPT=["bash","lambda2/p8/e2e/run.sh"]
if os.environ.get("WSL_DISTRO_NAME")!="GO-MO-P0" or Path.cwd()!=ROOT:
    raise RuntimeError("Wrong deployment")


def write(name,value):
    tmp=STATE/(name+".new")
    tmp.write_text(json.dumps(value))
    tmp.replace(STATE/name)


def process(run,feed):
    out=BASE/run
    out.mkdir()
    config=json.loads((BASE/"e2e2/host.json").read_bytes())
    if feed:
        config["feed"]=feed
    (out/"host.json").write_text(json.dumps(dict(config,run=run,nonce=secrets.token_hex(4))))
    def step(name):
        write("progress",dict(run=run,stage=name,at=time.time()))
        subprocess.run(SCRIPT+[run,name],check=True,timeout=900)
    step("sensors")
    with subprocess.Popen(SCRIPT+[run,"live"]) as monitor:
        try:
            for i in range(180):
                if monitor.poll() is not None:
                    raise RuntimeError("Broker exited")
                if (out/"cluster.json").exists():
                    break
                time.sleep(1)
            else:
                raise TimeoutError("cluster")
            for name in ("route","cleaner","stream","bus","archive","ages","clock"):
                step(name)
            write("progress",dict(run=run,stage="publication",at=time.time()))
            subprocess.run(["systemd-run","--wait","--collect","--pipe","--quiet",
                "--working-directory="+str(ROOT),"--setenv=WSL_DISTRO_NAME=GO-MO-P0",
                "-p","TemporaryFileSystem=/tmp:size=1600M,mode=1777","-p","InaccessiblePaths=/run/mysqld",
                "-p","MemoryMax=3100M","-p","CPUQuota=130%","-p","RuntimeMaxSec=360",
                "/bin/bash",SCRIPT[1],run,"publish"],check=True)
            if monitor.wait(timeout=50)!=0:
                raise RuntimeError("Monitor failed")
        finally:
            if monitor.poll() is None:
                (out/"stop").touch()
                monitor.terminate()
    step("verify")
    step("seal")


def worker(db):
    while True:
        row=db.execute("SELECT name,attempts FROM queue WHERE state='pending' ORDER BY rowid LIMIT 1").fetchone()
        if not row:
            write("progress",dict(stage="idle",at=time.time()))
            time.sleep(5)
            continue
        space=budget(min(shutil.disk_usage(p).free for p in (STATE,"/mnt/d")),retry=row[1]>0)
        if not space["ready"]:
            write("progress",dict(stage="disk reserve",at=time.time(),**space))
            time.sleep(60)
            continue
        key,n=row
        if n>=3:
            db.execute("UPDATE queue SET state='failed' WHERE name=?",(key,))
            continue
        run="e2e"+str(1000+secrets.randbelow(9000))
        if (BASE/run).exists() or (WORK/run).exists():
            continue
        if any(subprocess.call(["systemctl","is-active","--quiet","gomo-"+unit])
               for unit in ("namenode","datanode","kafka","metastore","hiveserver2")):
            time.sleep(15)
            continue
        feed=None
        if key.startswith("sensor:"):
            feed=dict(start=int(key.split(":")[1]),sha=db.execute("SELECT sha FROM feeds WHERE name=?",(key,)).fetchone()[0])
        db.execute("UPDATE queue SET attempts=attempts+1,run=? WHERE name=?",(run,key))
        process(run,feed)
        db.execute("UPDATE queue SET state='done' WHERE name=?",(key,))


with closing(sqlite3.connect(STATE/"queue.db",isolation_level=None)) as db:
    db.execute("CREATE TABLE IF NOT EXISTS queue(name TEXT PRIMARY KEY,attempts INTEGER,state TEXT,run TEXT)")
    mode=sys.argv[1]
    if mode=="worker":
        worker(db)
    elif mode=="submit":
        db.execute("INSERT OR IGNORE INTO queue VALUES(?,0,'pending',NULL)",(sys.argv[2],))
    elif mode=="serve":
        os.execv(sys.executable,[sys.executable,"-B","-u","lambda2/p8/resident/gateway.py"])
    elif mode=="watch":
        row=db.execute("SELECT run FROM queue WHERE state='done' ORDER BY rowid DESC LIMIT 1").fetchone()
        run=row[0] if row else "e2e2"
        try:
            with urlopen("http://127.0.0.1:28880/api/status?sensor=1001",timeout=8) as f:
                d=json.load(f)
            if d["observed"]["stream"]!=json.loads((BASE/run/"04-speed.json").read_bytes())["stream"]:
                print("Waiting for verified reader",run)
        except Exception:
            age=int(subprocess.check_output(["systemctl","show","gomo-p8-serve","-p","ActiveEnterTimestampMonotonic","--value"]))
            if age and time.monotonic()-age/1e6>420:
                subprocess.run(["systemctl","restart","gomo-p8-serve"],check=True)
    print(db.execute("SELECT * FROM queue").fetchall())
