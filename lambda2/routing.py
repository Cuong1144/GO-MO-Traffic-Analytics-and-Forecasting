"""Deployment boundary for P1. All destinations are fixed to the replay sandbox."""
from collections import Counter
from pathlib import Path

BASE = Path("/var/lib/gomo/v2")
PORT = 18767
HDFS = "/gomo/v2"
HIVE = "gomo_v2"
TOPICS = {k: "gomo.v2."+v for k, v in dict(RAW="traffic.raw", CLEAN="traffic.clean",
          QUARTER="traffic.15m", FORECAST="forecast", DLQ="dlq").items()}
INPUTS = dict(G01="RAW", G02="RAW", G03="CLEAN", G04="CLEAN", G05="QUARTER",
              G06="FORECAST", G07="FORECAST", G08="QUARTER")
GROUP_IDS = {g: "gomo-v2-"+g.lower() for g in INPUTS}
DASH = BASE/"serving/dashboard.sqlite"
DB = {g: DASH if g in ("G03", "G05", "G06") else BASE/g/"state.sqlite" for g in INPUTS}
STATUS = BASE/"m17/status.json"
PREVIEW = BASE/"m13/preview.json"
MODES = dict(view=("M11",), live=("M11","M17","G01","G02","G03","G04"),
             forecast=("M11","M17","G02","G04","G05","G06","G07"),
             batch=("M17","timer"), recovery=("M17","G02","G03","G04"))
MODES["full"] = tuple(dict.fromkeys(x for mode in MODES.values() for x in mode))
# Broker and Hadoop services are external. The v2 manager may only observe them.
NEEDS = dict(G01=("kafka","hdfs"), G07=("kafka","hdfs","hive"),
             timer=("kafka","hdfs"), G08=("kafka","hdfs"), M11=(), M17=("kafka",))
ORDER = ("M17","M11","G07","G06","G05","G04","G03","G02","G01","timer")
STOP = ("timer","G08","G01","G02","G03","G04","G05","G06","G07","M11","M17")
LIMITS = ("CPUQuota=75%", "MemoryMax=1024M", "IOWeight=20", "Nice=10", "TimeoutStopSec=90",
          "KillMode=mixed", "SendSIGKILL=no", "NoNewPrivileges=yes", "ProtectSystem=strict",
          "ReadWritePaths="+str(BASE), "PrivateTmp=yes", "UMask=0027")


def refs(modes):
    counts = Counter(task for name in set(modes) for task in MODES[name])
    for task in list(counts):
        counts.update(NEEDS.get(task, ("kafka",)))
    return counts


def unit(name):
    if name not in STOP and name != "publish":
        raise ValueError(name)
    return "gomo-v2-g08.timer" if name=="timer" else "gomo-v2-"+name.lower()+".service"


def state(branch, wanted, active, rows, warming=False, degraded=False):
    if branch not in wanted and not active:
        return "scheduled" if branch=="G08" and "timer" in wanted else "off"
    if not active or len(rows)!=3 or any(set(r["alerts"]) & {
            "retention_gap","offset_ahead","state_behind","local_ahead","missing_commit"} for r in rows):
        return "error"
    if degraded or any(r["alerts"] for r in rows):
        return "degraded"
    if any(r["lag"] for r in rows):
        return "catching_up"
    if branch=="G05" and warming:
        return "warming_w3"
    return "ready"


def owns(group, branch, pid):
    if group.state.name!="STABLE" or len(group.members)!=1:
        return False
    owner = group.members[0]
    parts = sorted((p.topic,p.partition) for p in owner.assignment.topic_partitions)
    return (pid > 0 and owner.client_id==f"gomo-{branch}-{pid}" and
            parts==[(TOPICS[INPUTS[branch]],p) for p in range(3)])


def bind(clients):
    """Called before importing the worker, M12.admin or M17.monitor."""
    old = clients.GROUPS
    policies = {key: clients.TOPICS[getattr(clients, key)] for key in TOPICS}
    for key, topic in TOPICS.items():
        setattr(clients, key, topic)
    clients.TOPICS = {topic: policies[key] for key, topic in TOPICS.items()}
    clients.GROUPS = {g: clients.Route(old[g].module if g in old else "lambda2",
                        GROUP_IDS[g], TOPICS[key]) for g,key in INPUTS.items()}
    original = clients.producer
    class SandboxWriter:
        def __init__(self):
            self.writer = original()

        def produce(self, topic, **kwargs):
            if topic not in TOPICS.values():
                raise ValueError("Write outside V2")
            return self.writer.produce(topic, **kwargs)

        def poll(self, timeout):
            return self.writer.poll(timeout)

        def flush(self, timeout):
            return self.writer.flush(timeout)
    clients.producer = SandboxWriter
