import json,time,os,subprocess
from pathlib import Path
from urllib.request import urlopen
if os.getenv("WSL_DISTRO_NAME")!="GO-MO-P0":
    raise RuntimeError("Clone only")
def slot():
    return [p for p in [28881,28882] if subprocess.call(["systemctl","is-active","--quiet",f"gomo-p8-slot-{p}"])==0]
def request():
    with urlopen("http://127.0.0.1:28880/api/status?sensor=1001&forecast_sensor=1001",timeout=6) as f:
        payload=json.load(f)
        if payload["forecast"]["release"]["rows"]!=53268 or [x["delta"] for x in payload["comparisons"]]!=[0]*3:
            raise ValueError("Incomplete")
        return payload["observed"]["stream"]
old=slot()
expected=request()
if len(old)!=1:
    raise RuntimeError(old)
Path("/var/lib/gomo-p8/reload").touch()
t=time.monotonic()
lat=[]
while time.monotonic()-t<180:
    start=time.monotonic()
    if request()!=expected:
        raise ValueError("Drift")
    lat.append((time.monotonic()-start)*1000)
    new=slot()
    if len(new)==1 and old!=new:
        print(json.dumps(dict(old=old,new=new,reads=len(lat),max_ms=max(lat),elapsed=time.monotonic()-t,stream=request())))
        break
    time.sleep(.45)
else:
    raise TimeoutError("No switch")
