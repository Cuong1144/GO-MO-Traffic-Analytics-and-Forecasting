"""Windows launcher. Request unattended AC runtime only while this isolated trial is active."""
import ctypes
import json
import re
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
BASE = ROOT/"tests/runtime/lambda2_a18"


def wait_w1(out):
    started = time.monotonic()
    while time.monotonic()-started<4800:
        if (out/"stop").exists():
            raise RuntimeError("Local stop")
        path = out/"02-w1.json"
        if path.exists():
            doc = json.loads(path.read_bytes())
            if (doc["clock"]!="wall" or doc["run"]!=out.name or doc["status"]!="PASS" or
                    doc["observed_s"]<3600 or doc["minutes"]<60 or doc["errors"] or
                    not doc["hour_boundary"] or (out/"02-aligned.json").exists()):
                raise ValueError("Invalid W1 gate")
            return
        if (out/"http.jsonl").exists() and time.time()-(out/"http.jsonl").stat().st_mtime>20:
            raise RuntimeError("W1 exited without acceptance")
        time.sleep(4)
    raise TimeoutError("W1 did not qualify")


def run(trial,follow=False):
    if not re.fullmatch("p7[a-z][a-z0-9]{0,6}",trial):
        raise ValueError("Invalid trial")
    if follow and re.fullmatch("p7s[0-9]+",trial):
        raise ValueError("Laptop W1 ends after one hour. Use lambda2.p7.short_review for the replay.")
    out = BASE/trial
    if follow:
        if not out.is_dir():
            raise ValueError("Unknown observation")
        wait_w1(out)
    else:
        out.mkdir()
    mode = "follow" if follow else "wall"
    cap = 27*3600 if follow else 4800
    api = ctypes.WinDLL("kernel32",use_last_error=True)
    request = api.SetThreadExecutionState
    request.argtypes = (ctypes.c_uint32,)
    request.restype = ctypes.c_uint32
    def ac():
        status = ctypes.create_string_buffer(12)
        return api.GetSystemPowerStatus(status) and status.raw[0]==1
    if not ac() or not request(0x80000001):
        raise RuntimeError("AC power and temporary idle prevention required")
    try:
        args = ["wsl.exe","-d","GO-MO-P0","-u","root","--","systemd-run","--wait","--collect",
                "--unit=gomo-v2-"+trial+"-"+mode,"--working-directory=/mnt/d/ML/BTLBigdata",
                "--setenv=WSL_DISTRO_NAME=GO-MO-P0","--setenv=P7_RUN="+trial,"--setenv=P7_CLOCK=wall",
                "--property=CPUQuota=55%","--property=IOWeight=15","--property=MemoryMax=1550M",
                "--property=RuntimeMaxSec="+str(cap),"/bin/bash","lambda2/p7/"+mode+".sh"]
        start = time.time()
        with (out/("follow.log" if follow else "host.log")).open("xb") as log:
            proc = subprocess.Popen(args,cwd=ROOT,stdout=log,stderr=subprocess.STDOUT)
            while proc.poll() is None:
                if not ac() or time.time()-start>cap:
                    (out/"stop").touch()
                    raise RuntimeError("Power lost or observation timeout")
                time.sleep(5)
            if proc.returncode or not (out/("09-rehearsal.json" if follow else "02-w1.json")).is_file():
                raise RuntimeError("Observation incomplete, see systemd journal")
    finally:
        request(0x80000000)


if __name__=="__main__":
    if len(sys.argv)!=2 and not (len(sys.argv)==3 and sys.argv[2]=="--follow"):
        raise SystemExit("observe.py p7NAME [--follow]")
    if len(sys.argv)==3 and re.fullmatch("p7s[0-9]+",sys.argv[1]):
        raise SystemExit("No overnight follow-up for a laptop W1 run")
    try:
        run(sys.argv[1],len(sys.argv)==3)
    except Exception as exc:
        if re.fullmatch("p7[a-z][a-z0-9]{0,6}",sys.argv[1]):
            out = BASE/sys.argv[1]
            if out.is_dir():
                with (out/"interruptions.jsonl").open("a") as fp:
                    print(json.dumps(dict(at=time.time(),follow=len(sys.argv)==3,reason=str(exc))),file=fp)
        raise
