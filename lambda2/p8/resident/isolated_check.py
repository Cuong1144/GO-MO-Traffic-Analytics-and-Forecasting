"""Execute only inside a network- and mount-isolated transient unit."""
from pathlib import Path
from contextlib import ExitStack
from urllib.request import urlopen
import json,os,sys,subprocess,time,re
from unpack import install,check

here=Path(__file__).resolve().parent
manifest=json.loads((here/"p8-offline.json").read_bytes())
check(os.getenv("WSL_DISTRO_NAME")=="GO-MO-P0" and not Path("/mnt/d/ML").exists(),"Workspace visible")
import socket
check([name for _,name in socket.if_nameindex()]==["lo"],"Network not isolated")
install(here/manifest["bundle"],manifest["sha256"],True)
root=Path("/opt/gomo-p8")
os.chdir(root)
sys.path.insert(0,str(root/"lambda2/p8/resident"))
from gateway import verify
from inspect_service import read,state,base
import sqlite3
from contextlib import closing
with closing(sqlite3.connect((state/"queue.db").as_uri()+"?mode=ro",uri=True)) as db:
    run=db.execute("SELECT run FROM queue WHERE state='done' ORDER BY rowid DESC LIMIT 1").fetchone()[0]
log=Path("/tmp/log")
with ExitStack() as stack:
    output=stack.enter_context(log.open("wb"))
    def start(args):
        child=subprocess.Popen(args,stdout=output,stderr=subprocess.STDOUT,env=dict(os.environ,PYTHONPROFILEIMPORTTIME="1"))
        def close():
            if child.poll() is None:
                child.terminate()
                child.wait(timeout=20)
        stack.callback(close)
        return child
    children=[start(["python3","-B","lambda2/p8/resident/feed.py"]),
              start(["python3","-B","lambda2/p8/resident/agent.py","worker"]),
              start(["bash","lambda2/p8/e2e/run.sh",run,"serve"])]
    for _ in range(150):
        if any(c.poll()!=None for c in children):
            print(log.read_text(errors="replace")[-1300:])
            raise RuntimeError("Worker or reader stopped")
        try:
            if verify(28880,run):
                break
        except OSError:
            pass
        time.sleep(1)
    else:
        raise TimeoutError("Private reader")
    with urlopen("http://127.0.0.1:28880/api/runtime",timeout=5) as r:
        runtime=json.load(r)
    check(runtime["stage"]=="idle" and runtime["failed"]==0 and (state/"inbox").is_dir(),"Runtime")
    with urlopen("http://127.0.0.1:28880/",timeout=5) as r:
        check(b"showRuntime" in r.read(),"Dashboard")
    imports=sorted(set(re.findall(r"\|\s+(M[01][0-9](?:\.\w+)*)$",log.read_text(errors="replace"),re.M)))
    check("M11.realtime" in imports,"Missing import trace")
    probe=subprocess.run(["bash","lambda2/p8/resident/probe_feed.sh"],capture_output=True,text=True,timeout=100)
    check(probe.returncode==0,probe.stderr[-800:])
    kafka=json.loads(probe.stdout.splitlines()[-1])
    check(kafka["delivery"]["acknowledged"]==8878 and verify(28880,run),"Kafka or API")
    check(all(p.poll() is None for p in children),"Unexpected exit")
    print(json.dumps(dict(status="PASS",bundle=manifest["sha256"],runtime=runtime,imports=imports,
                          kafka=kafka,network="loopback",workspace=False,systemd_activation=False,production="HOLD")),flush=True)
