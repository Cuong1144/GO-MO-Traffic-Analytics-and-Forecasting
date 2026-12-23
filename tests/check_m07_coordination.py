"""Run and inspect one versioned M07 integration case on GO-MO."""
from datetime import datetime
from email.utils import parsedate_to_datetime
import json
from pathlib import Path
import subprocess
import sys
from time import monotonic, sleep
from uuid import uuid4

from M03.sensor_metadata import dfs, exists
from M06.shared import read_input
from M07 import analytics, recovery as coordination
from M07.control import ROOT, status
from M07.outcome import report
from M09.common import encoded


def submit(version, mode, evidence):
    fixture = json.loads(Path("M09/runtime/acceptance/request.json").read_bytes())
    recovery = ["--enable-recovery", "--model-version", fixture["model_version"],
                "--recovery-timeout", "1" if mode == "timeout" else "720"]
    if version == "v17-m10":
        recovery = ["@M07/recovery.args"]
        if mode == "timeout":
            recovery += ["--recovery-timeout", "1"]
    raw_hour = {"raw-prior": "02", "raw-day": "03", "receipt": "03", "clean-error": "03",
                "raw-enabled": "03", "out-of-order": "02"}.get(mode)
    if raw_hour:
        args = ["--window", f"year=2022/month=01/day=01/hour={raw_hour}"]
        if mode in ("raw-prior", "raw-day", "clean-error", "out-of-order"):
            args += ["--force"]
        if mode == "raw-day":
            args += ["--refresh-sensors"]
        if mode == "raw-enabled":
            args += recovery
        if mode == "clean-error":
            args += ["--failure", "clean-version"]
    else:
        day = fixture["target_start"][:10]
        target = dict(start=fixture["target_start"], end=fixture["target_end"], cutoff=fixture["cutoff"])
        if mode == "no-candidates":
            target.update(start=f"{day} 20:00:00", end=f"{day} 21:00:00")
        elif mode == "insufficient":
            target.update(start=f"{day} 20:00:00", end=f"{day} 21:00:00", cutoff=f"{day} 21:00:00")
        request = dict(date_madrid=day, clean=fixture["sources"], recovered=None, target=target)
        directory = "/gomo/m07_checks/coordination"
        location = f"{directory}/{mode}-{uuid4().hex}.json"
        dfs("-mkdir", "-p", directory)
        dfs("-put", "-", location, data=encoded(request))
        args = ["--analytics-request", location]
        if mode not in ("disabled", "pig-error"):
            args += recovery
        fail = {"child-error": "recovery-error", "wrong-version": "recovery-version",
                "pig-error": "pig"}.get(mode)
        if fail:
            args += ["--failure", fail]
        (evidence / f"{mode}-request.json").write_bytes(encoded(request))
    proc = subprocess.run(["bash", "M07/run.sh", "workflow", "--version", version, *args],
                          check=True, text=True, stdout=subprocess.PIPE)
    if not proc.stdout.startswith("job: "):
        raise RuntimeError(proc.stdout)
    return proc.stdout.strip().split()[-1]


def await_workflow(job):
    deadline = monotonic() + 1800
    last = None
    while monotonic() < deadline:
        record = status(job)
        state = (record["status"], " ".join(f"{a['name']}={a['status']}" for a in record["actions"]))
        if state != last:
            print(job, *state, flush=True)
            last = state
        if record["status"] not in ("PREP", "RUNNING", "SUSPENDED"):
            return record
        sleep(12)
    raise TimeoutError(job)


def check_late(evidence):
    job = (evidence / "timeout-id.txt").read_text().strip()
    work = f"{ROOT}/runs/{job}"
    plan = coordination.read_json(f"{work}/recovery_plan.json")
    location = f"{work}/analytics_input/meta/manifest.json"
    before = dfs("-cat", location)
    request_file = evidence / "late-m09-request.json"
    request_file.write_bytes(encoded(plan["request"]))
    result = subprocess.run(["bash", "M09/run.sh", "run", "--request", str(request_file),
                             "--root", f"{work}/recovered"], text=True, stdout=subprocess.PIPE, check=True)
    release = json.loads(result.stdout)
    finished = coordination.utc_now()
    assert release["status"] == "published" and release["rows"] == 8
    assert finished > datetime.fromisoformat(plan["deadline"])
    coordination.put_once(f"{work}/recovery_child.json",
                          dict(release, parent_run_id=job, finished_at=finished.isoformat()))
    coordination.accept(work, "ok")
    analytics.select(work, job, "none")
    assert before == dfs("-cat", location)
    assert json.loads(before)["recovery_outcome"]["reason"] == "recovery_timeout"
    (evidence / "late-release.json").write_bytes(encoded(release))
    print(f"PASS late publication after {job}: both branches retain their original manifest", flush=True)


def check_coordinator(version, evidence):
    result = subprocess.run(["bash", "M07/run.sh", "coordinator", "--version", version,
                             "--start", "2022-01-01T03:00Z", "--end", "2022-01-01T03:01Z"],
                            check=True, text=True, stdout=subprocess.PIPE)
    job = result.stdout.strip().split()[-1]
    (evidence / "coordinator-id.txt").write_text(job + "\n")
    verify_coordinator(job, evidence)


def verify_coordinator(job, evidence):
    until = monotonic() + 420
    while monotonic() < until:
        coord = status(job)
        if coord["total"]:
            action = status(job + "@1")
            workflow_id = action.get("externalId")
            if workflow_id and workflow_id.endswith("-W"):
                break
        sleep(10)
    else:
        raise TimeoutError(f"No workflow started from the historical tick: {job}")
    (evidence / "coordinator-actions.json").write_bytes(encoded(coord))
    (evidence / "coordinator-tick.json").write_bytes(encoded(action))
    workflow = await_workflow(workflow_id)
    (evidence / "coordinator-workflow.json").write_bytes(encoded(workflow))
    work = f"{ROOT}/runs/{workflow_id}"
    assert workflow["status"] == "SUCCEEDED"
    state = coordination.read_json(f"{work}/window.json")
    assert state["hour"] == "03"
    assert exists(f"{work}/reused_receipt.json")
    if state.get("forecast_checkpoint"):
        assert not any(a["name"] == "forecast-m10" for a in workflow["actions"])
        receipt = coordination.read_json(f"{work}/reused_receipt.json")
        forecast = receipt["forecast"]
        assert forecast["checkpoint_sha256"] == state["forecast_checkpoint"]
        assert forecast == coordination.read_json(f"{ROOT}/runs/{receipt['run_id']}/forecast.json")
        (evidence / "coordinator-receipt.json").write_bytes(encoded(receipt))
        print(f"PASS reused M10 {forecast['forecast_id']}", flush=True)
    print(f"PASS coordinator {job}: closed Raw hour 03 and reused verified receipt", flush=True)


def check(version, mode, evidence, job=None):
    job = job.strip() if job else None
    if mode == "late":
        return check_late(evidence)
    if mode == "coordinator":
        return verify_coordinator(job, evidence) if job else check_coordinator(version, evidence)
    job = job or submit(version, mode, evidence)
    (evidence / f"{mode}-id.txt").write_text(job + "\n")
    result = await_workflow(job)
    (evidence / f"{mode}-actions.json").write_bytes(encoded(result))
    actions = {action["name"]: action for action in result["actions"]}
    work = f"{ROOT}/runs/{job}"
    failed = mode in ("clean-error", "pig-error")
    assert result["status"] == ("KILLED" if failed else "SUCCEEDED"), [
        (a["name"], a.get("errorMessage")) for a in actions.values() if a["status"] in ("ERROR", "FAILED")]
    if failed:
        node = "verify-clean" if mode == "clean-error" else "pig-analytics"
        assert actions[node]["status"] in ("ERROR", "FAILED")
        assert "verify-and-archive" not in actions
        if mode == "clean-error":
            assert "forecast-m10" not in actions and "choose-recovery" not in actions and not exists(f"{work}/_CLEAN_READY")
        print(f"PASS {mode}: stopped at {node}", flush=True)
        return
    if mode == "receipt":
        assert "plan-clean" not in actions and "analytics-fork" not in actions
        receipt = dfs("-cat", f"{work}/reused_receipt.json")
        prior = (evidence / "raw-day-id.txt").read_text().strip()
        assert json.loads(receipt)["run_id"] == prior
        (evidence / "receipt.json").write_bytes(receipt)
        print(f"PASS reused receipt for {prior}", flush=True)
        return
    plan = json.loads(dfs("-cat", f"{work}/analytics_plan.json"))
    manifest, checksum = read_input(f"{work}/analytics_input", plan["version"])
    (evidence / f"{mode}-input.json").write_bytes(dfs("-cat", f"{work}/analytics_input/meta/manifest.json"))
    day_path = "/".join(f"{part}={value}" for part, value in zip(("year", "month", "day"), manifest["date_madrid"].split("-")))
    archive = json.loads(dfs("-cat", f"/gomo/results/archive/{day_path}/run_id={job}/manifest.json"))
    assert archive["analytics_input_version"] == checksum and len(archive["hive_rows"]) == len(archive["pig_rows"]) == 6
    assert actions["verify-and-archive"]["status"] == "OK"
    assert parsedate_to_datetime(actions["analytics-fork"]["startTime"]) >= parsedate_to_datetime(
        actions["plan-analytics"]["endTime"])
    assert parsedate_to_datetime(actions["verify-and-archive"]["startTime"]) >= max(
        parsedate_to_datetime(actions[name]["endTime"]) for name in ("hive-analytics", "pig-analytics"))
    scope = manifest["included_hours"].split(",")
    assert sorted(manifest["hour_selection"]) == scope
    expectation = {"success": None, "disabled": "recovery_disabled", "insufficient": "insufficient_context",
                   "no-candidates": "no_candidates", "child-error": "child_error", "timeout": "recovery_timeout",
                   "wrong-version": "invalid_recovery_publication", "raw-prior": "recovery_disabled",
                   "raw-day": "recovery_disabled", "out-of-order": "recovery_disabled",
                   "raw-enabled": "insufficient_context"}[mode]
    assert manifest["recovery_outcome"]["reason"] == expectation, manifest["recovery_outcome"]
    if version == "v17-m10":
        summary = report(job)
        assert summary["reason"] == expectation
        (evidence / f"{mode}-report.json").write_bytes(encoded(summary))
    if mode == "success":
        assert manifest["model_cells"] == 8 and sum(manifest["rows_by_hour"].values()) == 384
        assert [hour for hour in scope if manifest["hour_selection"][hour]["recovery_id"]] == ["21", "22"]
    else:
        assert not manifest["recovery_id"] and not manifest["model_cells"]
    if mode in ("success", "child-error", "timeout", "wrong-version", "no-candidates"):
        child = status(actions["recover"]["externalId"])
        (evidence / f"{mode}-child-actions.json").write_bytes(encoded(child))
        assert child["status"] == ("KILLED" if mode in ("child-error", "timeout") else "SUCCEEDED")
        if mode not in ("child-error", "timeout"):
            assert {a["name"] for a in child["actions"] if a["status"] == "OK"} >= {"prepare-grid", "infer", "verify-and-publish"}
    else:
        assert "recover" not in actions
    if mode in ("raw-day", "raw-enabled", "out-of-order"):
        assert "02" in scope and "03" in scope and manifest["rows_by_hour"]["03"] == 17672
    if mode == "raw-day":
        assert actions["refresh-sensors"]["status"] == "OK"
    print(f"PASS {mode}: {scope} / {manifest['model_cells']} cells / {expectation}", flush=True)


if __name__ == "__main__":
    check(sys.argv[1], sys.argv[2], Path(sys.argv[3]), *sys.argv[4:])
