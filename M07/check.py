"""Check terminal Oozie states, Fork/Join ordering and archived results."""
import argparse
from email.utils import parsedate_to_datetime
import json
import time

from M07.control import ROOT, status
from M06.pig.analytics import exists, hdfs


def require(condition, detail):
    if not condition:
        raise RuntimeError(detail)


def terminal(job_id, limit):
    deadline = time.monotonic() + limit
    last = None
    while time.monotonic() < deadline:
        job = status(job_id)
        actions = tuple((action["name"], action["status"]) for action in job["actions"])
        state = job["status"], actions
        if last != state:
            print(job_id, state[0], " ".join(f"{name}={value}" for name, value in actions), flush=True)
            last = state
        if job["status"] in ("SUCCEEDED", "KILLED", "FAILED", "SUSPENDED"):
            return job
        time.sleep(10)
    raise TimeoutError(f"Oozie job did not finish within {limit}s: {job_id}")


def check(job_id, expectation, limit):
    job = terminal(job_id, limit)
    actions = {row["name"]: row for row in job["actions"]}
    if expectation == "skipped":
        require(job["status"] == "SUCCEEDED" and "window-ready" in actions and "clean-traffic" not in actions, job)
        print(f"PASS duplicate window skipped: {job_id}")
        return
    work = f"{ROOT}/runs/{job_id}"
    replay = "prepare-window" not in actions and "select-input-mode" in actions
    plan = json.loads(hdfs("-cat", f"{work}/analytics_plan.json")) if exists(f"{work}/analytics_plan.json") else None
    if replay:
        from datetime import date
        from M06.shared import read_input
        from M08.results import date_parts

        value, _ = read_input(f"{work}/analytics_input", plan["version"])
        _, day_path = date_parts(date.fromisoformat(value["date_madrid"]))
        state = {"day_path": day_path}
    else:
        state = json.loads(hdfs("-cat", f"{work}/window.json"))
    ready = f"{work}/_CLEAN_READY"
    archive = f"/gomo/results/archive/{state['day_path']}/run_id={job_id}/manifest.json"
    if expectation == "clean-failure":
        require(job["status"] == "KILLED" and actions.get("verify-clean", {}).get("status") in ("ERROR", "FAILED")
                and "clean-verified" not in actions and "forecast-m10" not in actions and "plan-analytics" not in actions
                and not exists(ready) and not exists(archive), job)
        print(f"PASS Verify Clean rejected the run before Decision and publication: {job_id}")
        return
    if expectation == "failure":
        require(job["status"] == "KILLED" and actions.get("pig-analytics", {}).get("status") in ("ERROR", "FAILED")
                and "verify-and-archive" not in actions and not exists(archive), job)
        print(f"PASS Pig error killed workflow before archive: {job_id}")
        return
    required = ("plan-analytics", "analytics-fork", "hive-analytics", "pig-analytics", "analytics-join")
    if not replay:
        required = (*required, "prepare-window", "plan-clean", "clean-traffic")
    if "sensor_metadata" in state:
        from M05.clean import clean_version

        manifest = json.loads(hdfs("-cat", ready))
        require(manifest["run_id"] == job_id and manifest["sensor_snapshot_id"] == state["snapshot"]
                and manifest["sensor_metadata"] == state["sensor_metadata"] and set(manifest["partitions"]) == {state["hour"]}
                and clean_version(manifest) == manifest["clean_version"], manifest)
        required = (*required, "verify-clean", "choose-recovery" if "recovery" in state else "clean-verified")
        if state.get("forecast_checkpoint"):
            from M07.recovery import checked_forecast, read_json

            required = (*required, "forecast-m10")
            forecast = checked_forecast(job_id, state["forecast_checkpoint"],
                                        [{"marker": ready, "clean_version": manifest["clean_version"]}])
            action = actions["forecast-m10"]
            require(actions["verify-clean"]["transition"] == "forecast-m10"
                    and action["transition"] == "choose-recovery", action)
            captured = (action["data"] or "").replace("\\=", "=").splitlines()
            require(all(f"{key}={forecast[key]}" in captured for key in ("forecast_id", "forecast_ready")), captured)
            require(plan["forecast"] == read_json(plan["receipt"])["forecast"] == forecast, plan)
            print(f"PASS M10 {forecast['forecast_id']} {forecast['forecast_ready']}")
    final_action = "recover-publication" if expectation == "recovered" else "verify-and-archive"
    required = (*required, final_action)
    if expectation == "refresh":
        required = (*required, "refresh-sensors")
    require(job["status"] == "SUCCEEDED" and all(actions.get(name, {}).get("status") == "OK" for name in required), job)
    branches = [actions["hive-analytics"], actions["pig-analytics"]]
    started = [parsedate_to_datetime(row["startTime"]) for row in branches]
    ended = [parsedate_to_datetime(row["endTime"]) for row in branches]
    require(max(started) < min(ended), "The Hive and Pig action intervals did not overlap")
    require(parsedate_to_datetime(actions["verify-and-archive"]["startTime"]) >= max(ended), "Join released too early")
    manifest = json.loads(hdfs("-cat", archive))
    count = 6 if plan else 5
    require(manifest["status"] == "verified" and len(manifest["hive_rows"]) == len(manifest["pig_rows"]) == count, manifest)
    if plan:
        require(manifest["analytics_input_version"] == plan["version"], "Archive refers to another analytics manifest")
    if expectation == "recovered":
        original = actions["verify-and-archive"]
        recovery = actions["recover-publication"]
        require(original["status"] == "ERROR"
                and parsedate_to_datetime(recovery["startTime"]) >= parsedate_to_datetime(original["endTime"]),
                job)
        if plan:
            require(plan["receipt"] is None or exists(plan["receipt"]), plan)
        else:
            require(exists(state["receipt"]) and not exists(f"{work}/pig"), state)
        require(manifest["archive_run_id"] == job_id == manifest["pig_run_id"], manifest)
        require(all(sum(row["name"] == name for row in job["actions"]) == 1 for name in
                    (("hive-analytics", "pig-analytics") if replay else ("clean-traffic", "hive-analytics", "pig-analytics"))),
                "A completed step was repeated")
        print(f"PASS single-run publication recovery and receipt: {job_id}")
    print(f"PASS Fork overlap, Join after both, and {2 * count} archived outputs: {job_id}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job_id")
    parser.add_argument("--expect", choices=("success", "refresh", "failure", "clean-failure", "skipped", "recovered"), required=True)
    parser.add_argument("--timeout", type=int, default=900)
    args = parser.parse_args()
    check(args.job_id, args.expect, args.timeout)
