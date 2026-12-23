"""Temporary Windows AC lid policy for the p6f/p7e trial. Never write a DC setting."""
import ctypes
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

BASE = Path(__file__).resolve().parents[2]/"tests/runtime/lambda2_a18"
OUT = BASE/"p6f"
PLAN = "6fecc5ae-f350-48a5-b669-b472cb895ccf"
BACKUP = OUT/"power-before.json"


def powercfg(*args):
    return subprocess.check_output([str(Path(os.environ["SystemRoot"])/"System32/powercfg.exe"),*args],
            timeout=15,creationflags=subprocess.CREATE_NO_WINDOW).decode("ascii","replace")


def current():
    return re.search(r"[0-9a-fA-F-]{36}",powercfg("/getactivescheme")).group().lower()


def lid():
    values = re.findall(r"0x([a-fA-F0-9]+)",powercfg("/qh",PLAN,"SUB_BUTTONS","LIDACTION"))
    if len(values)!=2:
        raise RuntimeError("Cannot verify both power settings")
    return [int(v,16) for v in values]


def set_ac(value):
    powercfg("/setacvalueindex",PLAN,"SUB_BUTTONS","LIDACTION",str(value))
    if current()==PLAN:
        powercfg("/setactive",PLAN)
    if lid()[0]!=value:
        raise RuntimeError("Lid setting was not saved")


def event(kind,**info):
    with (OUT/"power.jsonl").open("a") as f:
        print(json.dumps(dict(at=time.time(),event=kind,pid=os.getpid(),**info)),file=f,flush=True)


def restore():
    before = json.loads(BACKUP.read_bytes())
    if before["plan"]!=PLAN or before["lid"]!=[1,1]:
        raise RuntimeError("Unexpected power backup")
    if lid()[0]==0:
        set_ac(before["lid"][0])
    event("restored_or_user_override",lid=lid(),active=current())


def run():
    api = ctypes.WinDLL("kernel32",use_last_error=True)
    request = api.SetThreadExecutionState
    request.argtypes = [ctypes.c_uint32]
    request.restype = ctypes.c_uint32
    def plugged():
        buf = ctypes.create_string_buffer(12)
        return bool(api.GetSystemPowerStatus(buf) and buf.raw[0]==1)
    if not plugged() or current()!=PLAN or lid()!=[1,1]:
        raise RuntimeError("Verify AC, active plan and lid settings first")
    with BACKUP.open("x") as f:
        json.dump(dict(plan=PLAN,lid=lid(),at=time.time()),f)
    try:
        if not request(0x80000001):
            raise RuntimeError("Idle prevention unavailable")
        set_ac(0)
        if current()!=PLAN or lid()!=[0,1]:
            raise RuntimeError("Effective power policy mismatch")
        event("active",ac=True,lid=lid(),active=PLAN)
        start = last = time.time()
        previous = True
        deadline = start+30*3600
        while time.time()<deadline:
            if (OUT/"release-power").exists():
                break
            p7 = BASE/"p7e"
            if (OUT/"07-audit.json").is_file() and any((p7/k).is_file() for k in
                    ("09-rehearsal.json","interruptions.jsonl")):
                break
            ac = plugged()
            if ac!=previous:
                if not request(0x80000001 if ac else 0x80000000):
                    raise RuntimeError("Cannot update idle prevention")
                event("power_source",ac=ac)
                previous = ac
            if time.time()-last>=60:
                last = time.time()
                plan,values = current(),lid()
                event("heartbeat",active=plan,ac=ac,lid=values,
                      protected=ac and plan==PLAN and values==[0,1])
                if plan!=PLAN or values!=[0,1]:
                    event("policy_changed",active=plan,lid=values)
                    break
            time.sleep(5)
    finally:
        request(0x80000000)
        restore()


if __name__=="__main__":
    if sys.argv[1:]==["restore"]:
        (OUT/"release-power").touch()
        restore()
    elif sys.argv[1:]==["guard"]:
        run()
    else:
        raise SystemExit("guard | restore")
