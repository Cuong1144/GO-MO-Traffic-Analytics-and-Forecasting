"""Offline cross-check for the short P8 profile. Never enables a cut or retirement."""
import argparse
from hashlib import sha256
import json
from statistics import median
from lambda2.p6.review import BASE, read, percentile
from lambda2.p7.ledger import STEPS
from .preflight import inputs,scope
from .limits import require,number,one_change
from .drill import simulate

ORDER = ("start","kafka","orc","r0","r1","r2","r3","r4","finish")


def check_stage(doc,run,stage,baseline,prior):
    t,end = doc["start"],doc["end"]
    samples = doc["samples"]
    require(doc["stage"]==stage and doc["run"]==run and doc["status"]=="PASS" and doc["promote"] is False
            and doc["before"]==baseline==doc["after"],"Changed baseline or scope "+stage)
    events = doc["memory_events"]
    require(doc["cpu"]==(.65 if stage=="r1" else 1) and
            doc["mem_mib"]=={"kafka":1536,"r3":768}.get(stage,1024) and
            events["oom"]==events["oom_kill"]==0,"Caps or OOM")
    require(prior<=t<end and len(samples)>=2 and t<=samples[0]<samples[-1]<=end and
            all(0<b-a<=60 for a,b in zip([t]+samples,samples+[end])),"Probe coverage")


def transport(data):
    rows = data["rows"]
    require(len(rows)==7 and data["closed"] is True and data["cluster"] and
            data["decision"]=="KEEP_DEFAULTS","Missing Kafka control")
    versions = rows[0]["w1"]
    require(len(set(versions))==3,"W1 coverage")
    for i,(r,batch) in enumerate(zip(rows,(10000,32,10000,64,10000,10000,10000))):
        if i:
            one_change(rows[i-1]["settings"],r["settings"])
        require(r["settings"]=={"batch.num.messages":batch,"compression.type":"lz4" if i==5 else "none"}
                and r["ack"]==17756 and r["offsets"]==[6060,6060,5636] and r["flushes"]==3 and
                r["w1"]==versions and len(r["commit_s"])==3 and all(0<x<5 for x in r["commit_s"]) and
                len(r["log_bytes"])==3 and min(r["log_bytes"])>0 and
                r["payload_bytes"]==rows[0]["payload_bytes"] and abs(r["rps"]*r["send_s"]-17756)<1e-5,
                "Incomplete or different M13 replay")
    require(len(data["sensor"])==3 and all(s["ack"]==sum(s["offsets"])==64 and s["flushes"]==65
            and s["settings"]==rows[i]["settings"] for i,s in enumerate(data["sensor"])),"Sensor flush")
    control = (sum(rows[4]["log_bytes"])+sum(rows[6]["log_bytes"]))/2
    return dict(messages=sum(r["ack"] for r in rows),sensor=192,w1=versions,
                control_bytes=control,lz4_bytes=sum(rows[5]["log_bytes"]),
                lz4_saving_pct=100*(1-sum(rows[5]["log_bytes"])/control),
                commit_p95_s=percentile([v for r in rows for v in r["commit_s"]]))


def resources(profiles,version):
    require(len(profiles)==5,"Missing profiles")
    ref = read(BASE/"p6perf2/readiness.json")["modes"]["batch"]
    for r in profiles:
        require(r["api"]["pilot"]==ref["api"]["pilot"] and r["w1"]["version"]==version==ref["worker"]["w1"]["version"]
                and r["w1"]["keys"]==4439 and r["batch"]==ref["worker"]["batch"] and
                len(r["http_ms"])==3 and len(r["sqlite_begin_s"])==8 and
                all(number(x) for x in [*r["http_ms"],*r["sqlite_begin_s"],r["cpu_s"],r["peak_kib"]])
                and 0<r["live_s"]<5 and min(r["view_s"],r["batch_s"])>0,"Profile output")
    return dict(control_live_s=median(profiles[i]["live_s"] for i in (0,2,4)),cpu65_live_s=profiles[1]["live_s"],
                mem768_live_s=profiles[3]["live_s"],max_begin_ms=max(max(r["sqlite_begin_s"]) for r in profiles)*1000,
                http_samples=15,changed=0)


def finish(r):
    ref = read(BASE/"p6sc1/result.json")
    require(r["proof"]==ref["proofs"]["control"]==ref["proofs"]["recovered"] and
            r["history_id"]==ref["forecast_id"] and r["restore_s"]>0 and
            all(r[k] is True for k in ("lost_ack_idempotent","late_rejected","conflict_rejected")) and
            r["expiry"]==simulate("scope",65,100) and r["scale"] is False and
            all(len(r["members"][g])==1 for g in ("G02","G03","G04","G05")),"Unsafe recovery")
    ledger = r["ledger"]
    require(ledger["pending_rejected"] is True and ledger["checkpoints"]==7 and ledger["scope"]=="replay"
            and [(s["feature"],s["owner"],s["gen"]) for s in ledger["steps"]]==
            [(f,"v2" if i<=7 else "v1",i) for i,f in enumerate(STEPS+STEPS[::-1],1)],"Rollback order")


def schedule_check(before,after,detail):
    require(detail["retire"] is False and before["retire"] is False and after["retire"] is False,
            "Retirement is out of scope")
    expected = {v["coordJobId"] for v in before["coordinators"]}
    jobs = detail["jobs"]
    require(len(expected)==len(jobs)==before["running"]["coord"]==after["running"]["coord"] and
            expected=={v["coordJobId"] for v in after["coordinators"]}=={v["id"] for v in jobs},
            "Missing or changed coordinator")
    for job in jobs:
        counts = job["states"]
        require(all(type(n) is int and n>0 for n in counts.values()) and
                sum(counts.values())==job["returned"]<job["limit"] and
                0<=job["waiting_with_missing_input"]<=counts.get("WAITING",0),"Action coverage")


def certify(run):
    folder = scope(run)
    require(not (folder/"stop").exists() and not list(folder.glob("*-failed.json")),"Interrupted")
    hashes = {}
    def get(name):
        path = folder/(name+".json")
        require(path.is_file() and path.resolve()==path,"Missing or redirected "+name)
        body = path.read_bytes()
        hashes[name] = sha256(body).hexdigest()
        return json.loads(body.decode("utf-8-sig"))
    host = get("host")
    current = inputs()
    require(host["run"]==run and {**host,"checked":current["checked"]}==dict(current,run=run),"Host drift")
    tasks = get("tasks")
    require(tasks["scanned"]>0 and isinstance(tasks["matches"],list),"Task inventory")
    baseline = read(BASE/"p6sb2/before.json")
    stages = {}
    prior = probes = 0
    for name in ORDER:
        doc = get(name)
        check_stage(doc,run,name,baseline,prior)
        prior = doc["end"]
        probes+=len(doc["samples"])
        stages[name] = doc["result"]
    msg = transport(stages["kafka"])
    orc = stages["orc"]
    require(orc["decision"]=="SKIP_SINGLE_FILE" and len(orc["hours"])==3 and
            [r["hour"] for r in orc["hours"]]==sorted(map(int,read(BASE/"p5/02-clean.json")["hours"]))
            and len({r["schema"] for r in orc["hours"]})==1 and
            all(r["files"]==1 and r["rows"]==17756 and r["bytes"]>0 for r in orc["hours"]),"ORC")
    cpu = resources([stages["r"+str(i)] for i in range(5)],msg["w1"][0])
    end = stages["finish"]
    finish(end)
    schedule_check(stages["start"]["schedules"],end["schedules"],read(folder/"coordinator.json"))
    return dict(run=run,scope="GO-MO-P0 laptop",stages=list(ORDER),probes=probes,positions=45,pids=21,
                transport=msg,orc=orc,resources=cpu,restored=end["proof"]["keys"]["n"],rollback=STEPS[::-1],
                windows=tasks,schedules=end["schedules"],original=host["gates"]["P6_other"]["evidence"]["original"],
                sha256=hashes,keep=list(host["inventory"]["components"]),short="PASS",production="HOLD",
                authority="V1",promote=False,retire=False,delete=False,scale=False,observed_post_cut_week=False)


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run")
    parser.add_argument("--save",action="store_true")
    args = parser.parse_args()
    doc = certify(args.run)
    receipt = scope(args.run)/"audit.json"
    if receipt.exists():
        require(read(receipt)==json.loads(json.dumps(doc,allow_nan=False)),"Saved receipt differs")
    if args.save:
        with receipt.open("x",encoding="utf8") as f:
            json.dump(doc,f,indent=2,allow_nan=False)
    print(args.run,doc["short"],"production",doc["production"],"M17 probes",doc["probes"])
