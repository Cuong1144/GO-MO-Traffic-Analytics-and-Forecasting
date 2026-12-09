"""Submit a simulated window through the real Coordinator and check Fork/Join."""
import argparse
from collections import Counter
from datetime import datetime, timedelta
from email.utils import parsedate_to_datetime
from hashlib import sha256
import json
from pathlib import Path
import re
from time import monotonic, sleep

from M05.clean import command
from M07.control import status
from M07.ready import utc_hours

ROOT = Path(__file__).resolve().parents[1]


def check(start, work, minutes):
    landing = f"/gomo/simulation/{work.name}/minute"
    minute_rows = command("hdfs", "dfs", "-cat", f"{landing}/*.csv").splitlines()
    expected_ids = set(map(str, range(800001, 800101)))
    batches = {}
    for line in minute_rows:
        sensor, stamp, *_ = line.split(",")
        batches.setdefault(stamp, Counter())[sensor] += 1
    expected_times = {(start + timedelta(minutes=i)).isoformat(sep=" ") for i in range(minutes)}
    if set(batches) != expected_times or any(set(ids) != expected_ids or set(ids.values()) != {1}
                                             for ids in batches.values()):
        raise RuntimeError("Minute landing does not contain exactly 100 unique sensors per expected timestamp")
    print(f"PASS landing\t{len(batches)} batches\t{len(minute_rows)} records", flush=True)

    snapshot = "sqoop_" + sha256((work / "sensors.csv").read_bytes()).hexdigest()[:24]
    utc, = utc_hours(start.replace(minute=0))
    nominal = utc + timedelta(hours=1)
    response = command("bash", str(ROOT / "M07/run.sh"), "coordinator", "--version", "v3",
                       "--snapshot", snapshot, "--start", nominal.strftime("%Y-%m-%dT%H:%MZ"),
                       "--end", (nominal + timedelta(minutes=15)).strftime("%Y-%m-%dT%H:%MZ"))
    coordinator = re.search(r"(?m)^job: ([\w-]+-C)$", response)[1]
    print(f"COORDINATOR\t{coordinator}\t{nominal.isoformat()}\t{snapshot}", flush=True)
    deadline = monotonic() + 240
    while monotonic() < deadline:
        info = command("oozie", "job", "-info", coordinator, "-len", "1")
        action = re.search(r"(?m)^\S+@1\s+(\w+)\s+([\w-]+-W)", info)
        if action:
            workflow = action[2]
            break
        if re.search(r"(?m)^Status\s*:\s*(FAILED|KILLED|DONEWITHERROR)\s*$", info):
            raise RuntimeError(info)
        sleep(10)
    else:
        raise TimeoutError(f"Coordinator has not submitted workflow:\n{info}")
    print(f"WORKFLOW\t{workflow}", flush=True)
    print(command("python3", "-B", str(ROOT / "M07/check.py"), workflow, "--expect", "success"), flush=True)

    actions = {row["name"]: row for row in status(workflow)["actions"]}
    branches = ("hive-analytics", "pig-analytics")
    intervals = []
    for node in ("clean-traffic", "analytics-fork", *branches, "analytics-join", "verify-and-archive"):
        action = actions[node]
        start_at = parsedate_to_datetime(action["startTime"])
        end_at = parsedate_to_datetime(action["endTime"])
        print(f"ACTION\t{node}\t{start_at.isoformat()}\t{end_at.isoformat()}\t{action['externalId']}", flush=True)
        if node in branches:
            intervals.append((start_at, end_at))
    overlap = min(end for _, end in intervals) - max(start for start, _ in intervals)

    day = start.strftime("year=%Y/month=%m/day=%d")
    archive = f"/gomo/results/archive/{day}/run_id={workflow}"
    manifest = json.loads(command("hdfs", "dfs", "-cat", archive + "/manifest.json"))
    expected_clean_rows = minutes // 15 * len(expected_ids)
    if (sum(manifest["source_clean_hours"].values()) != expected_clean_rows
            or manifest["hive_rows"]["location_comparison"] != len(expected_ids)
            or manifest["pig_rows"]["sensor_groups"] != len(expected_ids)
            or manifest["pig_rows"]["traffic_variation"] != expected_clean_rows
            or set(manifest["sensor_snapshot_by_hour"].values()) != {snapshot}):
        raise RuntimeError(f"Unexpected results in {archive}")
    print(f"PASS archive\t{archive}\t{expected_clean_rows} Clean rows\toverlap_seconds={overlap.total_seconds():g}",
          flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", required=True, type=datetime.fromisoformat)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--minutes", type=int, default=15)
    args = parser.parse_args()
    if args.minutes not in range(15, 61, 15) or args.start.minute + args.minutes > 60:
        parser.error("the Coordinator check uses one Raw hour with complete 15-minute intervals")
    check(args.start, args.output, args.minutes)
