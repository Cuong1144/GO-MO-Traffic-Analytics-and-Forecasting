"""Watch the API while a new generation is being loaded."""
import json
import time
import subprocess
from .common import api, guard, OUT, passed, require

guard()
start = time.monotonic()
data = []
while time.monotonic()-start<240:
    preview = api(18767)["raw_preview"]
    stream = preview["event"]["stream_id"]
    require(stream.startswith("sim_p2_"),"Expected a P2 replay")
    query = ("SELECT gen,(SELECT MAX(gen) FROM generations) FROM publication WHERE slot=1")
    def current():
        return tuple(map(int,subprocess.check_output(["mysql","-BN","gomo_serving_v2","-e",query]).split()))
    before = current()
    view = api(18767,"stream="+stream)["observed"]
    after = current()
    if before!=after:
        continue
    visible = view.get("stream")==stream and bool(view.get("latest"))
    data.append(dict(t=time.time(),active=before[0],loading=before[1],visible=visible))
    require(visible==(before[0]==before[1]),"Partial data exposed")
    if visible:
        break
    time.sleep(2)
require(len(data)>=2 and data[-1]["visible"] and not data[0]["visible"],"Incomplete interval")
passed("publication",stream=stream,checks=len(data),first=data[0],last=data[-1])
