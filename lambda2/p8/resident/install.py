"""Install a new clone-only release. Refuse to adopt existing state."""
from pathlib import Path
import shutil,os,subprocess,json,hashlib
import argparse,tempfile
parser=argparse.ArgumentParser()
parser.add_argument("--stage-only",action="store_true")
parser.add_argument("--bundle",action="store_true")
parser.add_argument("--offline",action="store_true")
args=parser.parse_args()
stage=args.stage_only or args.bundle or args.offline
if os.getenv("WSL_DISTRO_NAME")!="GO-MO-P0" or os.geteuid()!=0:
    raise RuntimeError("Wrong host")
root=Path("/opt/gomo-p8")
state=Path("/var/lib/gomo-p8")
units=Path("/etc/systemd/system")
deploy_root=root
if stage:
    staging=tempfile.TemporaryDirectory(prefix="gomo-package-")
    folder=Path(staging.name)
    root,state,units=folder/"app",folder/"state",folder/"units"
    units.mkdir()
src=Path("tests/runtime/lambda2_a18")
if root.exists() or state.exists() or list(units.glob("gomo-p8-*")):
    raise RuntimeError("Existing deployment")
os.umask(0o077)
root.mkdir()
state.mkdir()
base=root/src
def copy(source,target):
    target.parent.mkdir(parents=True,exist_ok=True)
    shutil.copyfile(source,target)
for name,sha in json.loads((src/"cold.json").read_bytes())["files"].items():
    path=src/"v1"/name
    if not path.resolve().is_relative_to((src/"v1").resolve()) or hashlib.sha256(path.read_bytes()).hexdigest()!=sha:
        raise ValueError(name)
    copy(path,root/path)
for pattern in ["cold.json","p2/*.whl","p2/04-sync.json","p2/05-api.json","p2/02-catalog.json",
                "p3/04-history.json","p3/06-audit.json","p4/06-audit.json","p5/06-audit.json",
                "p6/fast.jsonl","p6/02-routing.json","e2e2/*.json"]:
    for f in src.glob(pattern):
        copy(f,root/f)
for f in Path("lambda2").rglob("*"):
    if f.is_file() and f.suffix in (".sh",".py",".hql"):
        copy(f,root/f)
copy(Path("data/traffic_sensors.csv"),root/"data/traffic_sensors.csv")
copy(Path("lambda2/p8/resident/serving.py"),root/"lambda2/p8/e2e/serving.py")
copy(Path("lambda2/p8/resident/keep.sh"),root/"keep.sh")
for mode in ("serve","worker","watch","feed"):
    kind="oneshot" if mode=="watch" else "simple"
    unit=f"""[Unit]
Description=GO-MO P8 clone {mode}
After=network.target gomo-kafka.service gomo-namenode.service
StartLimitIntervalSec=0
[Service]
Type={kind}
WorkingDirectory={deploy_root}
Environment=WSL_DISTRO_NAME=GO-MO-P0
ExecStart=/usr/bin/python3 -B -u lambda2/p8/resident/agent.py {mode}
Nice=12
MemoryMax=3200M
CPUQuota=150%
IOWeight=10
UMask=0077
"""
    if mode=="feed":
        unit=unit.replace("agent.py feed","feed.py")
    if mode!="watch":
        unit+="Restart=always\nRestartSec=8\n[Install]\nWantedBy=multi-user.target\n"
    (units/f"gomo-p8-{mode}.service").write_text(unit)
(units/"gomo-p8-watch.timer").write_text("""[Unit]
Description=GO-MO P8 health check
[Timer]
OnActiveSec=60
OnUnitInactiveSec=30
AccuracySec=2
[Install]
WantedBy=timers.target
""")
enabled=["gomo-p8-"+name+".service" for name in ("worker","feed","serve")]+["gomo-p8-watch.timer"]
if stage:
    for name in enabled+["gomo-p8-watch.service"]:
        if not (units/name).is_file():
            raise ValueError(name)
    for path in root.rglob("*.py"):
        if path.is_relative_to(root/"lambda2"):
            compile(path.read_bytes(),str(path),"exec")
    def hashes(folder):
        return {str(p.relative_to(folder)):hashlib.sha256(p.read_bytes()).hexdigest()
                for p in sorted(folder.rglob("*")) if p.is_file()}
    if args.offline:
        seed=folder/"seed"
        proof=json.loads((src/"p8-handover.json").read_bytes())["restore"]
        backup=Path(proof["path"])
        if backup.resolve()!=backup or backup.parent!=Path("/var/lib/gomo-p8") or json.loads(
                (backup/"manifest.json").read_bytes())!=proof:
            raise ValueError("Backup mismatch")
        for name in ["manifest.json",*proof["files"]]:
            if Path(name).name!=name:
                raise ValueError("Bad seed")
            copy(backup/name,seed/name)
        run=proof["run"]
        if not run.isalnum() or not run.startswith("e2e"):
            raise ValueError("Run")
        saved=deploy_root/src/run
        for name in ("host","06-g07","04-speed","05-sinks","sealed","09-sql"):
            copy(saved/(name+".json"),base/run/(name+".json"))
        if json.loads((base/run/"05-sinks.json").read_bytes())["fid"]!=proof["forecast"]:
            raise ValueError("Forecast mismatch")
    manifest=hashes(root)
    changed=[]
    absent=[]
    for name,sha in manifest.items():
        deployed=deploy_root/name
        if not deployed.is_file():
            absent.append(name)
        elif hashlib.sha256(deployed.read_bytes()).hexdigest()!=sha:
            changed.append(name)
    result=dict(enabled=enabled,units=hashes(units),files=manifest,changed=changed,
                absent=absent,production="HOLD")
    if args.bundle or args.offline:
        import tarfile,time
        archive=src/(("p8-offline-" if args.offline else "p8-clone-")+str(time.time_ns())+".tar.gz")
        with tarfile.open(archive,"x:gz") as tar:
            tar.add(root,arcname="app")
            tar.add(units,arcname="units")
            if args.offline:
                tar.add(seed,arcname="seed")
        expected={prefix+"/"+key:value for prefix,files in (("app",manifest),("units",result["units"]))
                  for key,value in files.items()}
        if args.offline:
            expected.update({"seed/"+k:v for k,v in hashes(seed).items()})
        with tarfile.open(archive,"r:gz") as tar:
            actual={m.name:hashlib.sha256(tar.extractfile(m).read()).hexdigest() for m in tar if m.isfile()}
        if actual!=expected:
            raise ValueError("Bundle drift")
        result.update(bundle=archive.name,sha256=hashlib.sha256(archive.read_bytes()).hexdigest())
    print(json.dumps(result,indent=2))
    staging.cleanup()
else:
    subprocess.run(["systemctl","daemon-reload"],check=True)
    subprocess.run(["systemctl","enable","--now",*enabled],check=True)
