"""Verify one new GO-MO batch through Flume, Oozie and HDFS Results."""
import csv
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
import json
from pathlib import Path
import re
import subprocess
import sys
from time import monotonic, sleep

from M03.sensor_metadata import dfs, exists
from M05.clean import clean_version, partition
from M06.shared import read_input
from M07.control import ROOT, SNAPSHOT, status
from M08.analytics import check_archive
from M08.results import ROOT as RESULTS
from M09.common import MADRID, digest, encoded

APP = re.compile(r"application_\d+_\d+")
APP_REF = re.compile(r"(?:application_|job_)(\d+_\d+)")


def write(directory, name, value):
    (directory / name).write_bytes(encoded(value))


def timestamp():
    return datetime.now(timezone.utc).isoformat()


def execute(args, logfile):
    begin, started = timestamp(), monotonic()
    with logfile.open("wb") as stream:
        result = subprocess.run(args, stdout=stream, stderr=subprocess.STDOUT)
    result.check_returncode()
    return dict(started_at=begin, finished_at=timestamp(), seconds=round(monotonic()-started, 3))


def submit(args, directory, name):
    proc = subprocess.run(["bash", "M07/run.sh", *args], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    (directory / f"{name}-submit.log").write_bytes(proc.stderr + proc.stdout)
    proc.check_returncode()
    match = re.fullmatch(r"job: (\S+)\s*", proc.stdout.decode())
    if not match:
        raise RuntimeError(f"Missing Oozie job ID in {name}-submit.log")
    job = match[1]
    (directory / f"{name}-id.txt").write_text(job + "\n")
    print(f"{name} {job}", flush=True)
    return job


def wait_workflow(job, directory, name):
    until = monotonic() + 1800
    previous = None
    while monotonic() < until:
        info = status(job)
        states = " ".join(f"{action['name']}={action['status']}" for action in info["actions"])
        state = (info["status"], states)
        if state != previous:
            print(job, *state, flush=True)
            previous = state
        if info["status"] not in ("PREP", "RUNNING", "SUSPENDED"):
            write(directory, f"{name}-actions.json", info)
            return info
        sleep(10)
    raise TimeoutError(f"Timed out waiting for {job}")


def timings(info, directory, name):
    def row(node, action):
        start = parsedate_to_datetime(action["startTime"]) if action.get("startTime") else None
        end = parsedate_to_datetime(action["endTime"]) if action.get("endTime") else None
        return [node, action.get("type", "workflow"), action["status"],
                start.isoformat() if start else "", end.isoformat() if end else "",
                (end-start).total_seconds() if start and end else "", action.get("externalId", "")]

    values = [row("WORKFLOW", info)] + [row(action["name"], action) for action in info["actions"]]
    with (directory / f"{name}-timings.csv").open("w", encoding="utf-8", newline="") as handle:
        out = csv.writer(handle)
        out.writerow(("action", "type", "status", "start_utc", "end_utc", "elapsed_seconds", "external_id"))
        out.writerows(values)
    return values[0][5]


def log_application(app, filename):
    proc = subprocess.run(["yarn", "logs", "-applicationId", app], stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    if proc.returncode == 0 and b"LogType:" in proc.stdout:
        filename.write_bytes(proc.stdout)
        return "aggregated"
    directory = Path("/var/log/gomo/containers") / app
    logs = [entry for entry in sorted(directory.glob("*/*")) if entry.is_file()
            and entry.name in ("stdout", "stderr", "syslog", "prelaunch.err", "prelaunch.out")]
    if not logs:
        filename.write_bytes(proc.stdout)
        raise RuntimeError(f"YARN log unavailable for {app}; details in {filename}")
    with filename.open("wb") as output:
        for log in logs:
            output.write(f"\n== {log.parent.name}/{log.name} ==\n".encode())
            output.write(log.read_bytes())
    return "node_manager"


def yarn_logs(workflows, directory, *, child_logs):
    log_dir = directory / "yarn"
    log_dir.mkdir(exist_ok=True)
    index = []
    related = {}
    hadoop_jobs = re.compile(rb"(?:Submitted application|Submitting application|The url to track the job:|Starting Job =|Running job:)[^\n]*?(?:application_|job_)(\d+_\d+)", re.I)
    for label, info in workflows:
        for action in info["actions"]:
            app = action.get("externalId") or ""
            if not APP.fullmatch(app):
                continue
            filename = log_dir / f"{label}-{action['name']}-{app}.log"
            source = log_application(app, filename)
            index.append(dict(workflow=info["id"], action=action["name"], application=app,
                              source=source, file=filename.name, sha256=digest(filename.read_bytes())))
            if child_logs:
                recorded = [f"application_{job}" for job in APP_REF.findall(action.get("externalChildIDs") or "")]
                submitted = [f"application_{job.decode()}" for job in hadoop_jobs.findall(filename.read_bytes())]
                for child in recorded + submitted:
                    related[child] = (info["id"], action["name"], label)
    for child, (job, action, label) in sorted(related.items()):
        if any(item["application"] == child for item in index):
            continue
        filename = log_dir / f"{label}-{action}-{child}.log"
        source = log_application(child, filename)
        index.append(dict(workflow=job, action=action, application=child, source=source,
                          file=filename.name, sha256=digest(filename.read_bytes())))
    write(directory, "yarn-index.json", index)
    return index


def coordinator(version, nominal, directory):
    start = nominal.strftime("%Y-%m-%dT%H:%MZ")
    end = (nominal + timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%MZ")
    cid = submit(["coordinator", "--version", version, "--start", start, "--end", end], directory, "coordinator")
    until = monotonic() + 420
    while monotonic() < until:
        info = status(cid)
        if info["total"]:
            tick = status(cid + "@1")
            job = tick.get("externalId")
            if job and job.endswith("-W"):
                (directory / "rerun-id.txt").write_text(job + "\n")
                return cid, job
        sleep(8)
    raise TimeoutError(f"No workflow from coordinator tick {cid}@1")


def main(directory, version, resume=False):
    source = json.loads((directory / "source-manifest.json").read_bytes())
    local = datetime.fromisoformat(source["start"])
    day, hour = local.date(), local.strftime("%H")
    closed = local.replace(tzinfo=MADRID).astimezone(timezone.utc)
    spec = partition(day, hour, "/")
    raw = f"/gomo/raw/traffic/{spec}/traffic-flume.csv"
    ready_dir = f"{ROOT}/ready/{partition(closed.date(), closed.strftime('%H'), '/')}"
    marker = f"{ready_dir}/_READY"
    batch = directory / source["extract"]
    assert digest(batch.read_bytes()) == source["sha256"]
    ingest_args = ["bash", "M02/run.sh", "--csv", str(batch), "--extract",
                   "--start", source["start"], "--end", source["end"], "--timeout", "180"]
    phase = {}
    if not resume:
        assert not exists(raw) and not exists(marker), f"Expected a new Raw window: {spec}"
        write(directory, "preflight.json", dict(raw=raw, ready=marker, raw_exists=False, ready_exists=False, at=timestamp()))
        phase["ingest"] = execute(ingest_args, directory / "ingest.log")
        (directory / "flume.log").write_bytes(Path("/var/lib/gomo/m02-last-flume.log").read_bytes())
        write(directory, "phase-timings.json", phase)
        assert "flume_batches=1 reused=0" in (directory / "ingest.log").read_text()
    else:
        phase_path = directory / "phase-timings.json"
        if phase_path.exists():
            phase = json.loads(phase_path.read_bytes())
    data = dfs("-cat", raw)
    assert (digest(data), len(data), len(data.splitlines())) == (source["sha256"], source["bytes"], source["rows"])
    ready = dfs("-cat", marker)
    assert ready.decode().strip() == raw.rsplit("/", 1)[0]
    (directory / "_READY").write_bytes(ready)
    path = directory / "first-id.txt"
    job = path.read_text().strip() if resume and path.exists() else submit(
        ["workflow", "--version", version, "--window", ready_dir, "--refresh-sensors"], directory, "first")
    first = wait_workflow(job, directory, "first")
    phase["workflow_seconds"] = timings(first, directory, "first")
    assert first["status"] == "SUCCEEDED", first["status"]
    actions = {action["name"]: action for action in first["actions"]}
    required = ("refresh-sensors", "clean-traffic", "verify-clean", "plan-analytics",
                "analytics-fork", "hive-analytics", "pig-analytics", "analytics-join", "verify-and-archive")
    assert all(actions[name]["status"] == "OK" for name in required)
    assert parsedate_to_datetime(actions["verify-and-archive"]["startTime"]) >= max(
        parsedate_to_datetime(actions[name]["endTime"]) for name in ("hive-analytics", "pig-analytics"))
    work = f"{ROOT}/runs/{job}"
    target = f"{RESULTS}/archive/{spec.rsplit('/', 1)[0]}/run_id={job}"
    for original, saved in (("_CLEAN_READY", "_CLEAN_READY.json"), ("analytics_plan.json", "analytics-plan.json"),
                            ("analytics_input/meta/manifest.json", "analytics-input.json"),
                            ("m08_publication.json", "publication-checkpoint.json")):
        (directory / saved).write_bytes(dfs("-cat", f"{work}/{original}"))
    for original, saved in (("manifest.json", "results-manifest.json"),
                            ("report/measurement_coverage.csv", "measurement-coverage.csv")):
        (directory / saved).write_bytes(dfs("-cat", f"{target}/{original}"))
    clean = json.loads((directory / "_CLEAN_READY.json").read_bytes())
    plan = json.loads((directory / "analytics-plan.json").read_bytes())
    assert clean["clean_version"] == clean_version(clean) and clean["run_id"] == job
    assert clean["sensor_snapshot_id"] == SNAPSHOT
    assert clean["partitions"][hour]["quality_counts"]["raw_rows"] == source["rows"]
    manifest, version_hash = read_input(f"{work}/analytics_input", plan["version"])
    assert manifest["hour_selection"][hour]["clean_version"] == clean["clean_version"]
    assert manifest["included_hours"] == hour and manifest["rows_by_hour"][hour] == source["rows"]
    assert manifest["recovery_outcome"]["reason"] == "recovery_disabled"
    saved = json.loads((directory / "results-manifest.json").read_bytes())
    assert saved["archive_run_id"] == job and saved["analytics_input_version"] == version_hash
    assert len(saved["hive_rows"]) == len(saved["pig_rows"]) == 6
    before_receipt = dfs("-cat", plan["receipt"])
    print(f"PASS HDFS Results {target}, {source['rows']} keys, manifest {version_hash}", flush=True)

    phase["ingest_rerun"] = execute(ingest_args, directory / "ingest-rerun.log")
    assert "flume_batches=0 reused=1" in (directory / "ingest-rerun.log").read_text()
    cid, duplicate = coordinator(version, closed + timedelta(hours=1), directory)
    repeated = wait_workflow(duplicate, directory, "rerun")
    phase["rerun_workflow_seconds"] = timings(repeated, directory, "rerun")
    assert repeated["status"] == "SUCCEEDED"
    tick = status(cid + "@1")
    write(directory, "coordinator-tick.json", tick)
    write(directory, "coordinator-actions.json", status(cid))
    assert tick["externalId"] == duplicate
    assert all(action["name"] not in required for action in repeated["actions"])
    reuse = dfs("-cat", f"{ROOT}/runs/{duplicate}/reused_receipt.json")
    (directory / "reused-receipt.json").write_bytes(reuse)
    assert json.loads(reuse) == dict(receipt=plan["receipt"], **json.loads(before_receipt))
    assert not exists(target.rsplit("/", 1)[0] + "/run_id=" + duplicate)
    assert before_receipt == dfs("-cat", plan["receipt"]) and data == dfs("-cat", raw)
    assert ready == dfs("-cat", marker)
    check_archive(target, saved, version_hash, saved["archived_hdfs_files"])
    write(directory, "phase-timings.json", phase)
    index = yarn_logs([("first", first), ("rerun", repeated)], directory, child_logs=True)
    write(directory, "result.json", dict(status="verified", app=version, workflow_id=job, rerun_id=duplicate,
          coordinator_id=cid, raw=raw, results=target, rows=source["rows"], raw_sha256=source["sha256"],
          analytics_version=version_hash, archived_outputs=12, yarn_logs=len(index), phases=phase))
    print(f"PASS end-to-end and receipt reuse. Saved {len(index)} YARN logs.", flush=True)


if __name__ == "__main__":
    main(Path(sys.argv[1]), sys.argv[2], "--resume" in sys.argv[3:])
