"""Probe M11 and Kafka independently from loading, replay and V2 API work."""
from .common import OUT, OLD, api, guard, require, save, stack
from M12 import admin, clients
import json
import time

guard()
stack.configure_g01()
baseline = stack.inspect()
require(baseline["ready"],baseline["issues"])
client = admin.connect()
names = [r.group_id for r in clients.GROUPS.values()]
reference = json.loads((OUT.parent.parent/"e2e_20261215/final.json").read_bytes())


def state():
    data = api(8767,"stream="+OLD+"&forecast_id="+reference["forecast_id"])
    report = data["monitor"]
    require(not report["stale"] and not report["alerts"] and len(report["partitions"])==21,"M17")
    groups = client.describe_consumer_groups(names,request_timeout=5)
    return dict(members={g:[f.result().state.name,sorted(m.member_id for m in f.result().members)]
                         for g,f in groups.items()}, minute=data["observed"]["latest"]["checksum"],
                forecast=data["forecast"]["release"]["id"],network=data["forecast"]["network"],
                offsets=sorted((r["branch"],r["partition"],r["committed"],r["end"]) for r in report["partitions"]))


expected = state()
save("before",expected)
with (OUT/"watch.jsonl").open("a") as f:
    while not (OUT/"finish").exists():
        start = time.monotonic()
        record = dict(t=time.time())
        try:
            require(state()==expected,"V1 mismatch")
            record["ms"] = (time.monotonic()-start)*1000
        except Exception as exc:
            record["error"] = str(exc)
        print(json.dumps(record),file=f,flush=True)
        time.sleep(2)
save("after",state())
final = stack.inspect()
save("final",final)
require(final["ready"] and final["services"]==baseline["services"] and state()==expected,"V1 changed")
