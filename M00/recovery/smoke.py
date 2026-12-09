"""Submit the recovery probe and verify its YARN, checkpoint and HDFS evidence."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from urllib.request import urlopen

from probe import SHAPE

HERE = Path(__file__).resolve().parent
NAMENODE = "hdfs://127.0.0.1:19000"
RUNTIME = Path("/opt/gomo/recovery/current")
YARN = "http://127.0.0.1:18088/ws/v1/cluster/apps"


def command(*args):
    return subprocess.check_output(args, text=True, timeout=60)


def hdfs(*args):
    return command("hdfs", "dfs", *args)


def api(url):
    with urlopen(url, timeout=8) as response:
        return json.load(response)


def wait_for_action(job):
    wait_seconds = 300
    deadline = monotonic() + wait_seconds
    allocations = set()
    url = f"{os.environ['OOZIE_URL']}/v2/job/{job}?show=info&user.name=gomo"
    while monotonic() < deadline:
        workflow = api(url)
        action = next((item for item in workflow["actions"] if item["name"] == "probe-recovery"), {})
        application = action.get("externalId")
        if application:
            report = api(f"{YARN}/{application}")["app"]
            if report["allocatedMB"] > 0:
                allocations.add((report["allocatedMB"], report["allocatedVCores"]))
        if workflow["status"] in ("SUCCEEDED", "KILLED", "FAILED"):
            if not application:
                raise RuntimeError(f"{job} reached {workflow['status']} without a YARN application: {action}")
            return workflow["status"], action, report, sorted(allocations)
        sleep(2)
    command("oozie", "job", "-kill", job)
    raise TimeoutError(f"Cancelled {job} after waiting {wait_seconds} seconds")


def launcher_logs(application, marker):
    for _ in range(10):
        result = subprocess.run(["yarn", "logs", "-applicationId", application, "-log_files", "stdout"],
                                text=True, capture_output=True, timeout=25)
        if marker in result.stdout and result.returncode == 0:
            return result.stdout
        sleep(2)
    raise RuntimeError(f"Expected {marker!r} in YARN stdout for {application}: {result.stderr}")


def payload(log, marker):
    line = next(line.removeprefix("Stdoutput ") for line in log.splitlines()
                if line.removeprefix("Stdoutput ").startswith(marker))
    return json.loads(line.removeprefix(marker))


def validate_success(status, action, report, log, staging, digest, runtime):
    if status != "SUCCEEDED" or action["status"] != "OK" or report["finalStatus"] != "SUCCEEDED":
        raise RuntimeError(f"Recovery did not succeed: {status} {action}")
    result_path = f"{staging}/probe.json"
    result = json.loads(hdfs("-cat", result_path))
    if result != payload(log, "M00_PROBE "):
        raise ValueError("HDFS staging and YARN launcher report different probe payloads")
    expected = dict(linux_user="gomo", uid=os.getuid(), device="cpu",
                    torch_threads=1, torch="2.11.0+cpu", numpy="2.2.6",
                    output_finite=True, input_shape=list(SHAPE), output_shape=list(SHAPE),
                    checkpoint_sha256=digest, runtime_prefix=str(runtime.parent.parent))
    if (any(result[key] != value for key, value in expected.items())
            or not result["python"].startswith("3.10.")
            or not result["container_id"].startswith("container_")
            or min(result["masked_values"], result["python_seconds"], result["python_peak_rss_kib"]) <= 0
            or hdfs("-stat", "%u", result_path).strip() != "gomo"):
        raise ValueError(f"Invalid staging probe: {result}")
    launcher = payload(log, "M00_LAUNCHER ")
    if launcher["sample_count"] <= 0 or launcher["launcher_tree_sample_peak_rss_kib"] <= 0:
        raise ValueError(f"Invalid launcher resource sample: {launcher}")
    print("M00_PROBE " + json.dumps(result), flush=True)
    print("M00_LAUNCHER " + json.dumps(launcher), flush=True)


def smoke(work, args):
    if not (RUNTIME / ".ready").is_file():
        raise RuntimeError("Install the recovery runtime with M00/recovery/setup.sh")
    # Resolve the directory, keeping the venv's interpreter and pyvenv.cfg together.
    runtime = RUNTIME.resolve() / "bin/python"
    run = f"/gomo/m00/recovery/{work.name}"
    app, staging, models = (f"{run}/{suffix}" for suffix in ("app", "staging", "models"))
    checkpoint = f"{models}/checkpoint.pt"
    local_checkpoint = work / "checkpoint.pt"
    env = dict(os.environ, PYTHONPATH=str(HERE.parent.parent / "M05"), OMP_NUM_THREADS="1")
    digest = subprocess.check_output([runtime, "-B", HERE / "probe.py", "fixture", local_checkpoint],
                                     text=True, env=env, timeout=30).strip()
    hdfs("-mkdir", "-p", app, staging, models)
    hdfs("-chmod", "700", run, staging)
    hdfs("-put", HERE / "workflow.xml", HERE / "action.sh", HERE / "probe.py",
         HERE.parent / "env.sh", HERE.parent.parent / "M05/graph_wavenet.py", app)
    hdfs("-put", local_checkpoint, checkpoint)
    hdfs("-chmod", "400", checkpoint)
    if hdfs("-stat", "%u", checkpoint, staging).split() != ["gomo", "gomo"]:
        raise ValueError("Checkpoint and staging must be owned by the action user")
    properties = dict(nameNode=NAMENODE, resourceManager="127.0.0.1:8032", app=NAMENODE + app,
                      runtimePython=runtime, launcherMemoryMb=args.memory_mb,
                      timeLimitSeconds=args.timeout_seconds, checkpoint=NAMENODE + checkpoint,
                      checkpointSha256=digest, staging=NAMENODE + staging)
    properties.update({"oozie.use.system.libpath": "true", "oozie.wf.application.path": NAMENODE + app,
                       "user.name": "gomo"})
    config = work / "job.properties"
    config.write_text("".join(f"{key}={value}\n" for key, value in properties.items()), encoding="utf-8")
    submission = command("oozie", "job", "-config", config, "-run")
    job = re.search(r"^job: (\S+)$", submission, re.MULTILINE)[1]
    print(f"WORKFLOW {job} checkpoint={checkpoint} staging={staging}", flush=True)

    status, action, report, allocations = wait_for_action(job)
    application = action.get("externalId")
    queued = (report["launchTime"] - report["startedTime"]) / 1000 if report["launchTime"] else None
    print("M00_YARN " + json.dumps(dict(
        workflow_status=status, action_status=action.get("status"), action_error=action.get("errorMessage"),
        application_id=application, application_status=report["finalStatus"], user=report["user"],
        elapsed_seconds=report["elapsedTime"] / 1000, queue_seconds=queued, memory_seconds=report["memorySeconds"],
        vcore_seconds=report["vcoreSeconds"], requested_memory_mb=args.memory_mb,
        sampled_allocations_mb_vcores=allocations, timeout_seconds=args.timeout_seconds,
        staging=staging, checkpoint=checkpoint)), flush=True)
    if report["user"] != "gomo" or (allocations and allocations != [(args.memory_mb, 1)]):
        raise ValueError(f"Unexpected YARN user or resource allocation: {report['user']} {allocations}")
    if args.expect_timeout:
        log = launcher_logs(application, "M00_CONTAINER ")
        details = f"{action.get('errorMessage', '')}\n{log}"
        if status != "KILLED" or not re.search(r"exit[^\n0-9]{0,40}124\b", details, re.IGNORECASE):
            raise RuntimeError(f"Expected timeout exit 124: {action}\n{log[-3000:]}")
        if hdfs("-ls", staging).strip():
            raise RuntimeError(f"Timed-out probe left files in {staging}")
        print(f"PASS Recovery timeout exit 124 and empty staging {job}")
    else:
        if status != "SUCCEEDED":
            errors = command("yarn", "logs", "-applicationId", application, "-log_files", "stderr")
            print(errors[-4500:], flush=True)
            raise RuntimeError(f"Recovery workflow did not succeed: {action.get('errorMessage')}")
        log = launcher_logs(application, "M00_LAUNCHER ")
        validate_success(status, action, report, log, staging, digest, runtime)
        print(f"PASS Oozie Shell -> PyTorch -> HDFS {job}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--memory-mb", type=int, choices=(512, 1024, 1536, 2048), default=1024)
    parser.add_argument("--timeout-seconds", type=int, default=30)
    parser.add_argument("--expect-timeout", action="store_true")
    args = parser.parse_args()
    if args.timeout_seconds < 1:
        parser.error("--timeout-seconds must be positive")
    if os.getuid() == 0:
        parser.error("run the acceptance test as gomo")
    with TemporaryDirectory(prefix="recovery-", dir="/var/lib/gomo") as work:
        smoke(Path(work), args)


if __name__ == "__main__":
    main()
