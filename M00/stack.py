"""Operate the single-host GO-MO installation. Run via M00/stack.sh as root."""
import argparse
import fcntl
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import time
from urllib.request import urlopen

from confluent_kafka.admin import AdminClient

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from M12.clients import BOOTSTRAP, GROUPS, PARTITIONS

BASE = "/var/lib/gomo"
DASH = BASE + "/m16/dashboard.sqlite"
SAMPLE = BASE + "/m17/status.json"
PREVIEW = BASE + "/m17/preview.json"
DB = dict(G01=BASE+"/m16/raw.sqlite", G02=BASE+"/m14/clean.sqlite", G03=DASH,
          G04=BASE+"/m14/aggregation.sqlite", G05=DASH, G06=DASH, G07=BASE+"/m16/archive.sqlite")
CORE = ["mysql"] + ["gomo-"+name for name in (
    "namenode", "datanode", "resourcemanager", "nodemanager", "historyserver",
    "metastore", "hiveserver2", "oozie", "kafka")]
COMMANDS = {code: [route.module+"/run.sh", *([] if code=="G05" else [code]), "--db", DB[code]]
            for code,route in GROUPS.items()}
COMMANDS["M11"] = ["M11/run.sh","--read-only","--auto-m08","--db",DASH,"--port","8767",
                   "--monitor",SAMPLE,"--raw-preview",PREVIEW]
COMMANDS["M17"] = ["M17/run.sh","watch","--out",SAMPLE,"--interval","5"]
UNITS = {code:"gomo-stack-"+code.lower() for code in COMMANDS}


def configure_g01():
    profile = json.loads((ROOT/"M00/g01.json").read_bytes())
    COMMANDS["G01"] = ["M16/run.sh", "G01", "--db", DB["G01"],
                       "--flume-stream", profile["flume_stream"], "--sensor-ids", profile["sensor_ids"],
                       "--snapshot", profile["snapshot"]]
    return profile


def matches_g01(pid):
    argv = Path(f"/proc/{pid}/cmdline").read_bytes().decode().rstrip("\0").split("\0")
    expected = COMMANDS["G01"][1:]
    return argv[-len(expected):] == expected


def run(*cmd):
    subprocess.run(cmd, check=True, stdout=sys.stderr)


def services():
    result = subprocess.check_output(["systemctl","show","-p","Id,ActiveState,MainPID",
                                      *CORE,*UNITS.values()],text=True)
    values = {}
    for block in result.strip().split("\n\n"):
        props = dict(line.split("=",1) for line in block.splitlines())
        values[props["Id"].removesuffix(".service")] = dict(
            state=props["ActiveState"], pid=int(props["MainPID"]))
    return values


def read(url):
    with urlopen("http://127.0.0.1:"+url,timeout=3) as response:
        return json.load(response)


def infrastructure():
    bean = read("19870/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo")["beans"][0]
    if bean["Safemode"] or not json.loads(bean["LiveNodes"]):
        raise RuntimeError("HDFS safe mode or no live DataNode")
    if not read("18088/ws/v1/cluster/metrics")["clusterMetrics"]["activeNodes"]:
        raise RuntimeError("No YARN NodeManager")
    if read("11000/oozie/v2/admin/status?user.name=gomo")["systemMode"] != "NORMAL":
        raise RuntimeError("Oozie not ready")
    for port in (19083,10000,9092):
        with socket.create_connection(("127.0.0.1",port),timeout=2):
            pass


def inspect(since=0):
    units = services()
    issues = [name for name,s in units.items() if s["state"]!="active" or not s["pid"]]
    result = dict(services=units, issues=issues, groups={}, databases=DB, dashboard=DASH)
    pid = units[UNITS["G01"]]["pid"]
    if pid:
        try:
            if not matches_g01(pid):
                issues.append("G01 profile differs from active worker")
        except OSError as exc:
            issues.append(str(exc))
    try:
        infrastructure()
    except (OSError,RuntimeError,ValueError,KeyError,IndexError) as exc:
        issues.append(str(exc))
    if units["gomo-kafka"]["state"]=="active":
        try:
            admin = AdminClient({"bootstrap.servers":BOOTSTRAP,"log_level":0})
            futures = admin.describe_consumer_groups([r.group_id for r in GROUPS.values()],request_timeout=5)
            for code,route in GROUPS.items():
                group = futures[route.group_id].result()
                clients = [m.client_id for m in group.members]
                parts = sorted((p.topic,p.partition) for m in group.members
                               for p in m.assignment.topic_partitions)
                pid = units[UNITS[code]]["pid"]
                valid = (group.state.name=="STABLE" and clients==[f"gomo-{code}-{pid}"]
                         and parts==[(route.topic,p) for p in range(PARTITIONS)])
                result["groups"][code] = dict(state=group.state.name, members=clients, topic=route.topic,
                                              partitions=[p for _,p in parts], ok=valid)
                if not valid:
                    issues.append(code)
        except Exception as exc:
            issues.append(f"Kafka: {exc}")
    try:
        api = read("8767/api/status")
        sample = api["monitor"]
        rows = sample["partitions"]
        result.update(m17_ms=sample["at_ms"], partitions=rows, streams=api["observed"]["streams"],
                      alerts=sample["alerts"], unavailable=sample["unavailable"])
        expected = {(g,p) for g in GROUPS for p in range(PARTITIONS)}
        if (sample["stale"] or sample["at_ms"] < since or sample["unavailable"]
                or len(rows)!=len(expected) or {(r["branch"],r["partition"]) for r in rows}!=expected
                or sample.get("faults") or any(a in ("retention_gap","offset_ahead","state_behind")
                                               for r in rows for a in r["alerts"])):
            issues.append("M17 incomplete, stale or unsafe")
    except (OSError,KeyError,ValueError) as exc:
        issues.append(f"M11/M17: {exc}")
    return dict(result,ready=not issues)


def launch():
    run("systemctl","start",*CORE)
    run("runuser","-u","gomo","--","bash","M12/run.sh","provision")
    current = services()
    since = time.time_ns()//1000000
    for code,cmd in COMMANDS.items():
        unit = UNITS[code]
        if current[unit]["state"]=="active":
            if code != "G01" or matches_g01(current[unit]["pid"]):
                continue
            run("systemctl","stop",unit)
        run("systemd-run","--collect","--unit="+unit,"--uid=gomo","--working-directory="+str(ROOT),
            "--property=TimeoutStopSec=300","--property=KillMode=mixed","--property=SendSIGKILL=no",
            "/bin/bash",*cmd)
    deadline = time.monotonic()+180
    while True:
        report = inspect(since)
        if report["ready"] or time.monotonic()>=deadline:
            return report
        time.sleep(2)


def stop(keep=()):
    def stop_units(names):
        selected = [name for name in names if name not in keep]
        if selected:
            run("systemctl","stop",*selected)

    # Finish in-flight worker transactions and leave the broker available for commits.
    for names in (["G01","G02"],["G03","G04"],["G05"],["G06","G07"],["M11","M17"]):
        current = services()
        active = [UNITS[n] for n in names if current[UNITS[n]]["state"]!="inactive"]
        stop_units(active)
    current = services()
    if any(current[u]["pid"] for u in UNITS.values() if u not in keep):
        raise RuntimeError("Workers still running, keeping infrastructure up")
    stop_units(["gomo-oozie","gomo-hiveserver2","gomo-kafka"])
    stop_units(["gomo-metastore","gomo-historyserver","gomo-nodemanager"])
    stop_units(["gomo-resourcemanager","gomo-datanode"])
    stop_units(["gomo-namenode","mysql"])
    # JVM launchers exit with 128 + SIGTERM on an intentional systemctl stop.
    for name,s in services().items():
        if name not in keep and name in CORE and name.startswith("gomo-") and s==dict(state="failed",pid=0):
            code = subprocess.check_output(["systemctl","show","-p","ExecMainStatus","--value",name],text=True)
            if code.strip()=="143":
                run("systemctl","reset-failed",name)
    final = services()
    stopped = all(s["state"]=="inactive" for name,s in final.items() if name not in keep)
    if keep:
        return 0 if stopped else 1
    print(json.dumps(dict(stopped=stopped,services=final),indent=2))
    return 0 if stopped else 1


def publisher(producer):
    return ["runuser","-u","gomo","--","bash","M13/run.sh", *producer,"--preview",PREVIEW]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action",choices=["start","status","stop","publish"])
    parser.add_argument("producer",nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if os.geteuid()!=0:
        parser.error("Run in GO-MO as root")
    if args.action=="publish":
        if not args.producer or args.producer[0] not in ("simulate","replay","sensor"):
            parser.error("publish requires M13 simulate, replay or sensor arguments")
    elif args.producer:
        parser.error("Unexpected arguments")
    with open("/run/lock/gomo-stack.lock","a") as lock:
        if args.action!="status":
            try:
                fcntl.flock(lock,fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                parser.error("Another stack command is active. Finish the current producer or operation first.")
        if args.action=="stop":
            return stop()
        profile = configure_g01()
        report = launch() if args.action=="start" else inspect()
        report["g01"] = profile
        if args.action=="publish" and report["ready"]:
            return subprocess.call(publisher(args.producer))
        print(json.dumps(report,indent=2))
        return 0 if report["ready"] else 1


if __name__=="__main__":
    sys.exit(main())
