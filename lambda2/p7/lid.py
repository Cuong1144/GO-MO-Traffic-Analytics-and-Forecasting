"""Passive Windows lid observation. No writes to power settings or trial stores."""
import ctypes as ct
import json
import os
from pathlib import Path
from queue import SimpleQueue,Empty
import sys
import time
from uuid import UUID

BASE = Path(__file__).resolve().parents[2]/"tests/runtime/lambda2_a18"
OUT = BASE/"lid-p6f-p7e"
T,P = BASE/"p6f",BASE/"p7e"
GUID = UUID("ba3e0f4d-b817-4094-a2d1-d56379e6a0f3").bytes_le


def read(path,tail=False):
    try:
        with path.open("rb") as f:
            if tail:
                f.seek(max(0,f.seek(0,2)-32768))
                data = f.read().split(b"\n")[:-1]
                return json.loads(data[-1]) if data else {}
            return json.load(f)
    except (OSError,ValueError):
        return {}


def sample():
    live = read(T/"live.jsonl",True)
    probe = read(T/"watch.jsonl",True)
    w1 = read(P/"progress.json")
    stage = read(P/"batch-progress.json")
    return dict(minute=live.get("i",-1)+1,probe=probe.get("t"),probe_error=probe.get("error"),
                w1=w1.get("minutes"),requests=w1.get("http"),errors=w1.get("errors"),
                forecast=read(P/"forecasts.jsonl",True).get("fid"),batch=stage.get("hours"),
                batch_requests=stage.get("requests"),batch_errors=stage.get("errors"),
                power=read(T/"power.jsonl",True).get("protected"))


def watch():
    if read(P/"00-preflight.json").get("trial")!="p6f" or OUT.resolve()!=OUT:
        raise RuntimeError("Unexpected scope")
    OUT.mkdir(exist_ok=True)
    queue = SimpleQueue()
    callback = ct.WINFUNCTYPE(ct.c_ulong,ct.c_void_p,ct.c_ulong,ct.c_void_p)
    class Subscription(ct.Structure):
        _fields_ = [("callback",callback),("context",ct.c_void_p)]
    @callback
    def changed(context,kind,ptr):
        if ptr and kind==0x8013 and ct.string_at(ptr,16)==GUID and ct.c_uint32.from_address(ptr+16).value==4:
            value = ct.c_uint32.from_address(ptr+20).value
            if value in (0,1):
                queue.put((time.time(),("closed","open")[value]))
        return 0
    params = Subscription(changed,None)
    guid = (ct.c_ubyte*16).from_buffer_copy(GUID)
    handle = ct.c_void_p()
    dll = ct.WinDLL("PowrProf.dll")
    register = dll.PowerSettingRegisterNotification
    register.argtypes = [ct.c_void_p,ct.c_ulong,ct.c_void_p,ct.POINTER(ct.c_void_p)]
    register.restype = ct.c_ulong
    code = register(ct.byref(guid),2,ct.byref(params),ct.byref(handle))
    if code:
        raise ct.WinError(code)
    state = "unknown"
    deadline = read(T/"power-before.json")["at"]+30*3600
    try:
        with (OUT/"lid.jsonl").open("x",encoding="utf8") as f:
            while time.time()<deadline and not (OUT/"stop").exists():
                try:
                    at,state = queue.get(timeout=10 if state=="closed" else 30)
                    event = "sensor"
                except Empty:
                    at,event = time.time(),"sample"
                print(json.dumps(dict(at=at,observed=time.time(),pid=os.getpid(),event=event,
                                      lid=state,**sample())),file=f,flush=True)
                if (T/"07-audit.json").exists() and any((P/k).exists() for k in
                        ("09-rehearsal.json","interruptions.jsonl")):
                    break
    finally:
        dll.PowerSettingUnregisterNotification(handle)


if __name__=="__main__":
    if sys.argv[1:]==["--watch"]:
        watch()
    else:
        print(json.dumps(read(OUT/"lid.jsonl",True)))
