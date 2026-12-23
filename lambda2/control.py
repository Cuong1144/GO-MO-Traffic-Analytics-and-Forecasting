"""P1 profile manager. Never manages external infrastructure or calls the V1 stack."""
import argparse
from contextlib import redirect_stdout
import fcntl
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import time
from urllib.request import urlopen

from M12 import admin, clients
from lambda2 import task
from lambda2.routing import (BASE, GROUP_IDS, HDFS, LIMITS, MODES, ORDER, PORT, STATUS,
                             STOP, TOPICS, owns, refs, state, unit)

ROOT = Path(__file__).resolve().parents[1]
PLAN = BASE/"modes.json"
OWNER = BASE/"owner.json"
DESCRIPTION = "GO-MO sandbox "+ROOT.name


def save(path, data):
    temp = path.with_suffix(".new")
    temp.write_text(json.dumps(data, indent=2))
    temp.replace(path)


def units():
    result = subprocess.check_output(["systemctl","show","-p","Id,ActiveState,MainPID,Description,ActiveEnterTimestampMonotonic",
                                      *(unit(n) for n in (*STOP,"publish"))], text=True, timeout=10)
    by_id = {}
    for block in result.strip().split("\n\n"):
        props = dict(line.split("=",1) for line in block.splitlines())
        if props["ActiveState"]!="inactive" and props["Description"]!=DESCRIPTION:
            raise RuntimeError("Foreign unit: "+props["Id"])
        by_id[props["Id"]] = dict(pid=int(props.get("MainPID",0)), state=props["ActiveState"],
                                 since=int(props.get("ActiveEnterTimestampMonotonic",0)))
    return {n: by_id[unit(n)] for n in (*STOP,"publish")}


def port(number):
    try:
        with socket.create_connection(("127.0.0.1",number),timeout=1):
            return True
    except OSError:
        return False


def provision(recover_empty=False):
    client = admin.connect()
    cluster = client.list_topics(timeout=5)
    names = set(TOPICS.values())
    if OWNER.exists():
        info = json.loads(OWNER.read_bytes())
        if info["cluster"]!=cluster.cluster_id or names-set(cluster.topics):
            raise RuntimeError("Lost topic or wrong broker. Restore first.")
        admin.check_topics(client,clients.TOPICS)
        return
    if set(GROUP_IDS.values()) & set(admin.group_states(client)) or any(BASE.rglob("*.sqlite")):
        raise RuntimeError("Do not adopt existing data or consumer groups")
    if names & set(cluster.topics):
        if not recover_empty or names-set(cluster.topics):
            raise RuntimeError("V2 topics already exist without an owner")
        admin.check_topics(client,clients.TOPICS)
        if any(admin.end_offsets(client,names).values()):
            raise RuntimeError("Never adopt nonempty topics")
    from M00.webhdfs import request, LOCAL_ENDPOINT
    roots = request(LOCAL_ENDPOINT,"/gomo","LISTSTATUS",user="gomo")["FileStatuses"]["FileStatus"]
    if any("/gomo/"+r["pathSuffix"]==HDFS for r in roots):
        raise RuntimeError("HDFS namespace occupied")
    # KRaft can advertise the first leader before the offset API is ready.
    from confluent_kafka import KafkaError, KafkaException
    for attempt in range(6):
        try:
            admin.provision(client)
            break
        except KafkaException as exc:
            if attempt==5 or exc.args[0].code()!=KafkaError.NOT_LEADER_FOR_PARTITION:
                raise
            time.sleep(1)
    save(OWNER,dict(cluster=cluster.cluster_id, release=ROOT.name))


def launch(name, *args):
    command = ["systemd-run","--collect","--uid=gomo","--working-directory="+str(ROOT),
               "--unit="+unit("G08" if name=="timer" else name),"--description="+DESCRIPTION,
               "--setenv=WSL_DISTRO_NAME=GO-MO-P0", *("--property="+s for s in LIMITS)]
    if name=="timer":
        command += ["--on-calendar=hourly","--timer-property=Persistent=true"]
    if name=="publish":
        command += ["--wait","--pipe"]
    command += ["/bin/bash","lambda2/run.sh","task","G08" if name=="timer" else name,*args]
    subprocess.run(command, check=True, timeout=120, stdout=sys.stderr)


def reconcile(modes):
    needed = refs(modes)
    current = units()
    if current["publish"]["pid"]:
        raise RuntimeError("Producer still active")
    if "M11" in needed and not current["M11"]["pid"] and port(PORT):
        raise RuntimeError("V2 API port occupied")
    if "kafka" in needed:
        if not OWNER.exists():
            raise RuntimeError("Provision the replay namespace first")
        client = admin.connect()
        cluster = client.list_topics(timeout=5)
        if (cluster.cluster_id != json.loads(OWNER.read_bytes())["cluster"]
                or set(TOPICS.values())-set(cluster.topics)):
            raise RuntimeError("Missing replay topics or wrong broker")
    save(PLAN, dict(modes=sorted(modes), release=ROOT.name))
    for n in STOP:
        if n in needed or (n=="G08" and "timer" in needed):
            continue
        if n=="G08":
            current = units()
        if current[n]["state"]!="inactive":
            subprocess.run(["systemctl","stop",unit(n)], check=True,timeout=100)
            if units()[n]["pid"]:
                raise RuntimeError("Unfinished worker: "+n)
    for n in ORDER:
        if n in needed and current[n]["state"]!="active":
            launch(n)


def report(modes, hive_port=10000):
    from confluent_kafka.admin import AdminClient
    wanted = refs(modes)
    actual = units()
    active = {k for k,v in actual.items() if v["state"]=="active"}
    api = None
    if "M11" in active:
        try:
            with urlopen(f"http://127.0.0.1:{PORT}/api/status",timeout=3) as response:
                api = json.load(response)
        except (OSError, ValueError):
            pass
    snapshot = {}
    if "M17" in active and STATUS.exists():
        snapshot = json.loads(STATUS.read_bytes())
    elif OWNER.exists() and port(9092) and "M17" not in wanted and not modes:
        # Retention budgets continue to shrink even with every consumer off.
        try:
            snapshot = task.sample(AdminClient({"bootstrap.servers":clients.BOOTSTRAP}))
        except Exception as exc:
            snapshot = dict(unavailable=["kafka"], alerts=[str(exc)])
    rows = snapshot.get("partitions",[])
    fresh = time.time()*1000-snapshot.get("at_ms",0) < 15000
    complete = len(rows)==24 and {(r["branch"],r["partition"]) for r in rows} == {
                (g,p) for g in GROUP_IDS for p in range(3)}
    hive = port(hive_port)
    hdfs = port(19870) and port(19000)
    groups = {}
    verified = {}
    running = active.intersection(GROUP_IDS)
    if running and fresh and complete:
        client = AdminClient({"bootstrap.servers":clients.BOOTSTRAP})
        futures = client.describe_consumer_groups([GROUP_IDS[g] for g in running],request_timeout=5)
        for g in running:
            try:
                verified[g] = owns(futures[GROUP_IDS[g]].result(),g,actual[g]["pid"])
            except Exception:
                verified[g] = False
    for g in GROUP_IDS:
        parts = [r for r in rows if r["branch"]==g]
        warming = not api or not any(w.get("state")=="published" for w in api.get("w3",[]))
        degraded = (g=="G07" and not hive) or (g in ("G01","G07","G08") and not hdfs)
        label = state(g, wanted, g in active, parts, warming, degraded)
        failed = any(f["branch"]==g for f in snapshot.get("faults",[]))
        if actual[g]["state"]=="failed" or failed:
            label = "error"
        elif g in active and not verified.get(g):
            age = time.monotonic()-actual[g]["since"]/1e6
            label = "starting" if 0 <= age < 15 and not any(r["alerts"] for r in parts) else "error"
        groups[g] = label
    ok = {g for g,label in groups.items() if label in ("ready","catching_up","warming_w3")}
    if api is not None:
        ok.add("M11")
    if "M17" in active and fresh and complete and not snapshot.get("unavailable"):
        ok.add("M17")
    if ("timer" in active and hdfs and groups["G08"]!="error"
            and not any(r["alerts"] for r in rows if r["branch"]=="G08")):
        ok.add("timer")
    readiness = {name: set(MODES[name]) <= ok for name in sorted(modes)}
    return dict(modes=sorted(modes), refs=dict(wanted), units=actual, groups=groups, ownership=verified, partitions=rows,
                ready=readiness, hive=hive, hdfs=hdfs, api=api is not None,
                forecast_serving={"M11","M17","G02","G04","G05","G06"} <= ok,
                live_serving={"M11","M17","G02","G03","G04"} <= ok,
                can_publish={"M17","G02","G03","G04"} <= ok and bool(modes & {"live","recovery","full"}),
                alerts=snapshot.get("alerts",[]), unavailable=snapshot.get("unavailable",[]))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action",choices=["init","start","stop","resume","status","tick","publish"])
    parser.add_argument("mode",nargs="?",choices=MODES)
    parser.add_argument("--no-hive",action="store_true",help="Probe closed port 1 on V2 only")
    parser.add_argument("--recover-empty",action="store_true",help="Finish failed init with five empty topics")
    parser.add_argument("--stream",default="shadow")
    parser.add_argument("--minutes",type=int,default=32)
    args = parser.parse_args()
    if (args.action in ("start","stop")) != bool(args.mode) or (args.no_hive and args.action!="status"):
        parser.error("Pass a mode only to start/stop. Fault probes require status.")
    task.check_scope()
    if os.geteuid()!=0 or ROOT.parent!=Path("/opt/gomo-v2"):
        parser.error("Run the installed release as root in the P0 clone")
    with open("/run/lock/gomo-v2.lock","a") as lock, redirect_stdout(sys.stderr):
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        saved = json.loads(PLAN.read_bytes()) if PLAN.exists() else dict(modes=[])
        modes = set(saved["modes"])
        if modes and saved["release"]!=ROOT.name:
            raise RuntimeError("Stop other V2 release first")
        if args.action=="init":
            provision(args.recover_empty)
        if args.action in ("start","stop","resume"):
            if args.action=="start":
                modes.add(args.mode)
            elif args.action=="stop":
                modes.discard(args.mode)
            reconcile(modes)
        result = report(modes,1 if args.no_hive else 10000)
        if args.action=="tick":
            if "timer" not in result["refs"] or not result["hdfs"]:
                raise RuntimeError("Batch not enabled")
            subprocess.run(["systemctl","start",unit("G08")],check=True,timeout=15)
        if args.action=="publish":
            if (not result["can_publish"] or not re.fullmatch("[A-Za-z0-9_-]{1,60}",args.stream)
                    or not 1<=args.minutes<=180):
                raise RuntimeError("Unsafe replay request")
            launch("publish",args.stream,str(args.minutes))
        if args.action in ("start","resume"):
            deadline = time.monotonic()+90
            while not all(result["ready"].values()) and time.monotonic()<deadline:
                time.sleep(2)
                result = report(modes)
    print(json.dumps(result, indent=2))
    return int(args.action in ("start","resume") and not all(result["ready"].values()))


if __name__=="__main__":
    sys.exit(main())
