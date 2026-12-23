"""Read-only acceptance check for two completed M07 ticks on the same Raw hour."""
import argparse
from datetime import timedelta
from email.utils import parsedate_to_datetime
import json
from pathlib import Path
from xml.etree import ElementTree

from M00.webhdfs import LOCAL_ENDPOINT
from M07.check import check, require
from M07.control import ROOT, identifier, status
from M07.ready import MADRID, RAW, READY
from M10.inputs import WebReads, hour_partition


def inspect_pair(coordinator, first, reader):
    ticks = [status(f"{coordinator}@{n}") for n in (first, first + 1)]
    times = [parsedate_to_datetime(t["nominalTime"]) for t in ticks]
    require(times[1] - times[0] == timedelta(minutes=15), "Expected consecutive 15-minute ticks")
    hour = times[0].replace(minute=0, second=0) - timedelta(hours=1)
    ready = f"{READY}/{hour_partition(hour)}"
    raw = f"{RAW}/{hour_partition(hour.astimezone(MADRID))}"
    require(reader.read(f"{ready}/_READY").decode().strip() == raw, "Wrong UTC to Madrid mapping")
    jobs = []
    for tick in ticks:
        require(tick["status"] == "SUCCEEDED", f"{tick['id']} is {tick['status']}")
        job = status(tick["externalId"])
        conf = {p.findtext("name"): p.findtext("value") for p in ElementTree.fromstring(job["conf"])}
        require(job["parentId"] == tick["id"] and job["status"] == "SUCCEEDED", tick["id"])
        require(conf["window"].rstrip("/") == conf["nameNode"] + ready and conf["force"] == "false",
                f"{job['id']} was not triggered by {ready}")
        jobs.append(job)
    main, duplicate = jobs
    require(main["appPath"] == duplicate["appPath"] and
            parsedate_to_datetime(main["endTime"]) <= parsedate_to_datetime(duplicate["startTime"]),
            "Different applications or overlapping workflows")
    names = [a["name"] for job in jobs for a in job["actions"]]
    for name in ("clean-traffic", "verify-clean", "forecast-m10", "hive-analytics", "pig-analytics",
                 "verify-and-archive"):
        require(names.count(name) == 1, f"Expected one {name}, saw {names.count(name)}")
    decisions = {a["name"]: a for a in duplicate["actions"]}
    require(decisions["window-ready"]["transition"] == "done", "Second tick did not skip processing")

    run, reuse = main["id"], duplicate["id"]
    work, other = (f"{ROOT}/runs/{job}" for job in (run, reuse))
    window = json.loads(reader.read(f"{work}/window.json"))
    require(window == json.loads(reader.read(f"{other}/window.json")), "Raw or configuration changed")
    require(raw == f"{RAW}/{window['day_path']}/hour={window['hour']}", "Incorrect Raw partition")
    plan = json.loads(reader.read(f"{work}/analytics_plan.json"))
    receipt = json.loads(reader.read(plan["receipt"]))
    reused = json.loads(reader.read(f"{other}/reused_receipt.json"))
    archive = f"/gomo/results/archive/{window['day_path']}"
    require(reused == dict(receipt, receipt=plan["receipt"]) and receipt["run_id"] == run
            and receipt["archive"] == f"{archive}/run_id={run}" and receipt["analytics_version"] == plan["version"]
            and receipt["forecast"] == plan["forecast"], "Reused receipt differs from the first publication")
    for path in (f"{other}/_CLEAN_READY", f"{other}/forecast.json", f"{archive}/run_id={reuse}"):
        require(not reader.exists(path), f"Unexpected second publication at {path}")
    check(run, "success", 30)
    return dict(status="PASS", coordinator=coordinator, ticks=[t["id"] for t in ticks],
                ready=ready + "/_READY", raw=raw, processed=run, skipped=reuse, reused_receipt=reused)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("coordinator", type=identifier)
    parser.add_argument("--first", type=int, default=1, help="Action number of the processing tick")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    result = inspect_pair(args.coordinator, args.first, WebReads(LOCAL_ENDPOINT))
    report = json.dumps(result, indent=2) + "\n"
    if args.output:
        args.output.write_text(report, encoding="utf-8")
    print(report, end="")
