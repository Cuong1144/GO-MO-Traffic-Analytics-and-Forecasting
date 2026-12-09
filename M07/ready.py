"""Publish UTC readiness keys for registered GO-MO Flume hours in Madrid time."""
from datetime import datetime, timezone
import fcntl
import subprocess
from uuid import uuid4
from zoneinfo import ZoneInfo

from M05.clean import command, hive, partition

READY = "/gomo/oozie/m07/ready"
RAW = "/gomo/raw/traffic"
MADRID = ZoneInfo("Europe/Madrid")


def utc_hours(local):
    """Return both UTC keys when an offset-less GO-MO hour occurs twice."""
    instants = {local.replace(tzinfo=MADRID, fold=fold).astimezone(timezone.utc) for fold in (0, 1)}
    return sorted(utc for utc in instants if utc.astimezone(MADRID).replace(tzinfo=None) == local)


def hdfs(*args):
    return command("hdfs", "dfs", *args)


def exists(path):
    return subprocess.run(["hdfs", "dfs", "-test", "-e", path], check=False).returncode == 0


def publish(local):
    part = partition(local.date(), f"{local.hour:02d}", "/")
    raw = f"{RAW}/{part}"
    if not exists(f"{raw}/traffic-flume.csv"):
        raise ValueError(f"Flume file is missing for {raw}")
    instants = utc_hours(local)
    if not instants:
        print(f"No UTC instant for nonexistent Madrid clock hour {local.isoformat()}", flush=True)
    for utc in instants:
        root = f"{READY}/{partition(utc.date(), f'{utc.hour:02d}', '/')}"
        marker = f"{root}/_READY"
        if exists(marker):
            if hdfs("-cat", marker).strip() != raw:
                raise RuntimeError(f"Readiness marker conflicts with {raw}: {marker}")
            continue
        hdfs("-mkdir", "-p", root)
        stage = f"{root}/.writing-{uuid4().hex}"
        subprocess.run(["hdfs", "dfs", "-put", "-", stage], input=raw + "\n", encoding="utf-8", check=True)
        hdfs("-mv", stage, marker)
        print(f"READY\t{utc.isoformat()}\t{raw}", flush=True)


def sync(day):
    spec = partition(day, "00", ",").rsplit(", ", 1)[0]
    with open("/var/lib/gomo/m02.lock", "a", encoding="utf-8") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        for part in hive(f"SHOW PARTITIONS gomo_raw.traffic PARTITION ({spec});").splitlines():
            if exists(f"{RAW}/{part}/traffic-flume.csv"):
                publish(datetime.combine(day, datetime.strptime(part.rsplit("=", 1)[1], "%H").time()))
