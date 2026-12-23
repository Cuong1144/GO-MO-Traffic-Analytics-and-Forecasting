"""Compare the recovered deployment with the saved pre-reboot inspection."""
from pathlib import Path
import json
import sys
from urllib.request import urlopen
from .inspect_service import report, read, base, get
from ..e2e.acceptance import monitor_check, timer_check, require


def check(before):
    after = report()
    after["queue"] = [list(row) for row in after["queue"]]
    for field in ("run", "forecast", "minutes", "points", "matched_hours", "queue"):
        require(before[field] == after[field], "Changed " + field)
    require(after["runtime"]["stage"] == "idle" and not after["runtime"]["failed"], "Not idle")
    directory = base / after["run"]

    def receipt(name):
        data = read(directory / (name + ".json"))
        require(data["run"] == after["run"] and data["stream"] == after["runtime"]["published"]
                and data["status"] == "PASS", name)
        return data

    def records(name):
        return [json.loads(line) for line in (directory / (name + ".jsonl")).read_bytes().splitlines()]

    schedule = receipt("schedule")
    timer_check(schedule, records("ticks"), receipt("clock"), receipt("08-batch"))
    sinks = receipt("05-sinks")
    cuts = dict(raw=receipt("02-raw")["offsets"], clean=receipt("g02")["offsets"],
                w2=sinks["w2_offsets"], forecast=sinks["forecast_offsets"])
    metrics = monitor_check(records("m17"), after["runtime"]["published"], cuts, receipt("ages")["recovered"])
    require(metrics == receipt("sealed")["metrics"], "Changed M17 evidence")
    with urlopen("http://127.0.0.1:28880/", timeout=8) as page:
        require(b"/api/runtime" in page.read(), "Missing dashboard")
    return dict(run=after["run"], jobs=len(schedule["jobs"]), duplicate=schedule["duplicate"],
                archived_monitor=metrics, alerts=get("status?sensor=1001")["monitor"]["alerts"],
                production=after["production"])


if __name__ == "__main__":
    print(json.dumps(check(json.loads(Path(sys.argv[1]).read_text(encoding="utf-8-sig"))), indent=2))
