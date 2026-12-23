from pathlib import Path
import os, sqlite3, subprocess, shutil
root=Path("/opt/gomo-p8")
state=Path("/var/lib/gomo-p8")
units=Path("/etc/systemd/system")
if os.getenv("WSL_DISTRO_NAME")!="GO-MO-P0" or os.geteuid()!=0 or not root.exists():
    raise RuntimeError("Wrong host")
db=sqlite3.connect((state/"queue.db").as_uri()+"?mode=ro",uri=True)
if db.execute("SELECT count(*) FROM queue WHERE state='pending'").fetchone()[0]:
    raise RuntimeError("Busy")
backup=state/"pre-gateway"
backup.mkdir(mode=0o700)
def deploy(src,dest):
    if dest.exists():
        saved=backup/dest.relative_to("/")
        saved.parent.mkdir(parents=True,exist_ok=True)
        shutil.copy2(dest,saved)
    shutil.copyfile(src,dest)
for name in ("resident/agent","resident/inspect_service","resident/feed","resident/gateway","resident/serving",
             "e2e/common","e2e/ingest","e2e/verify","e2e/acceptance"):
    src=Path("lambda2/p8")/(name+".py")
    deploy(src,root/src)
deploy(Path("lambda2/p8/resident/serving.py"),root/"lambda2/p8/e2e/serving.py")
unit=units/"gomo-p8-serve.service"
shutil.copy2(unit,backup/unit.name)
unit.write_text("".join(l for l in unit.read_text().splitlines(True) if not l.startswith(("TemporaryFileSystem","InaccessiblePaths"))))
feed=units/"gomo-p8-feed.service"
with feed.open("x") as f:
    f.write((units/"gomo-p8-worker.service").read_text().replace("agent.py worker","feed.py").replace("clone worker","clone feed"))
def ctl(*args):
    subprocess.run(["systemctl",*args],check=True)
ctl("daemon-reload")
ctl("enable","--now",feed.name)
ctl("restart","gomo-p8-worker.service",unit.name)
