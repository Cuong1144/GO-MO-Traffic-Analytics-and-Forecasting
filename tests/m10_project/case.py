"""Replay a three-hour project CSV slice through Flume, Sqoop, Hive and Oozie M10."""

import argparse
from email.utils import parsedate_to_datetime
import json
from pathlib import Path
import re
import subprocess
import tarfile
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from uuid import uuid4

from M03.import_sensors import assert_same, rows_from_csv
from M03.sensor_metadata import dfs, read_metadata, sensor_rows_digest
from M05.clean import hive as run_hive, partition, prepare_sql, verify_clean
from M06.shared import TEZ_SMALL
from M07.control import NAMENODE, RM, status
from M09.common import digest, encoded, slot


HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
ORIGIN = slot("2022-01-01 03:45:00")
DAY, HOURS = ORIGIN.date(), ("01", "02", "03")
SENSORS = "data/traffic_sensors.csv"


def hive(sql):
    return run_hive(TEZ_SMALL + sql)


def read(root, filename):
    return json.loads(dfs("-cat", f"{root}/{filename}"))


def write(root, filename, value):
    dfs("-put", "-", f"{root}/{filename}", data=encoded(value))


def stage(data, root, evidence, extract):
    from M02.ingest_traffic import mkdir, read as read_raw, replay_flume, split_hours

    with TemporaryDirectory(prefix="gomo-m10csv-") as temp:
        work = Path(temp)
        batches = split_hours(data, "2022-01-01T01", "2022-01-01T04", work, extract)
        if [key[-2:] for key, _, _ in batches] != list(HOURS):
            raise ValueError("The input CSV must contain the three selected hours")
        files, pending = {}, []
        for key, path, count in batches:
            hour = key[-2:]
            dest = f"{root}/raw/traffic/{partition(DAY, hour, '/')}"
            files[hour] = {"rows": count, "sha256": digest(path.read_bytes()), "path": f"{dest}/traffic-flume.csv"}
            pending.append((key, path, count, dest, False))
        staging = f"{root}/flume-stage"
        mkdir(staging)
        try:
            replay_flume(pending, work, staging, delay=0.25, time_limit=180)
        finally:
            if (work / "agent.log").is_file():
                (evidence / "flume.log").write_bytes((work / "agent.log").read_bytes())
        for entry in files.values():
            raw = read_raw(entry["path"])
            if digest(raw) != entry["sha256"] or raw.count(b"\n") != entry["rows"]:
                raise ValueError(f"Flume output differs from the extracted project CSV: {entry['path']}")
    print(f"PASS M02 Flume: {sum(item['rows'] for item in files.values())} rows", flush=True)
    return files


def plan_clean(root, job):
    spec = read(root, "input.json")
    raw_db, snapshot = spec["raw_db"], spec["snapshot"]
    sensor_path = f"{root}/raw/sensors/snapshot_id={snapshot}"
    expected = rows_from_csv((REPO / SENSORS).read_text(encoding="utf-8-sig"), header=True)
    observed = rows_from_csv(dfs("-cat", f"{sensor_path}/part-m-*").decode("utf-8"), sqoop=True)
    assert_same(expected, observed, "Sqoop versus project Sensors CSV")
    metadata, source = read_metadata(spec["snapshot"])
    if source["sensor_rows_sha256"] != sensor_rows_digest(expected):
        raise ValueError("Sensors CSV differs from the M03 metadata snapshot")
    sql = (REPO / "M04/schema.hql").read_text().replace("gomo_raw", raw_db).replace("/gomo/raw", f"{root}/raw")
    sql += f"ALTER TABLE {raw_db}.sensors ADD PARTITION (snapshot_id='{snapshot}') LOCATION '{sensor_path}';\n"
    for hour in HOURS:
        target = spec["traffic"][hour]["path"].rsplit("/", 1)[0]
        sql += f"ALTER TABLE {raw_db}.traffic ADD PARTITION ({partition(DAY, hour, ',')}) LOCATION '{target}';\n"
    hive(sql)
    results = hive(f"SELECT `hour`, COUNT(*) FROM {raw_db}.traffic GROUP BY `hour`;")
    expected_counts = {f"{hour}\t{spec['traffic'][hour]['rows']}" for hour in HOURS}
    if set(results.splitlines()) != expected_counts:
        raise ValueError(f"Hive Raw counts differ from Flume batches: {results}")
    options = dict(raw_db=raw_db, raw_root=f"{root}/raw", clean_db=spec["clean_db"], clean_root=f"{root}/clean")
    strategy, hql = prepare_sql(DAY, HOURS, snapshot, run_id=job, tez=TEZ_SMALL, **options)
    dfs("-put", "-", f"{root}/clean.hql", data=hql.encode())
    write(root, "plan.json", {"strategy": strategy, "sensor_metadata": metadata, "sensors": len(expected)})


def verify(root, job):
    spec, plan = read(root, "input.json"), read(root, "plan.json")
    result = verify_clean(DAY, HOURS, spec["snapshot"], plan["strategy"], run_id=job,
                          clean_db=spec["clean_db"], clean_root=f"{root}/clean",
                          sensor_metadata=plan["sensor_metadata"], tez=TEZ_SMALL)
    for hour, expected in spec["traffic"].items():
        if result["partitions"][hour]["quality_counts"]["raw_rows"] != expected["rows"]:
            raise ValueError(f"M05 did not read the expected Raw rows for hour {hour}")
    write(root, "_CLEAN_READY", result)
    from M10.check_cluster import seed_catalog

    seed_catalog(f"{root}/clean_catalog", [f"{root}/_CLEAN_READY"])


def forecast(root, job):
    import torch
    from M10.batch import run

    spec = read(root, "input.json")
    if read(root, "_CLEAN_READY")["run_id"] != job:
        raise ValueError("M10 requires Clean from this Oozie workflow")
    torch.set_num_threads(1)
    result = run(f"{root}/_CLEAN_READY", Path("best_model.pt"), f"{root}/forecast",
                 spec["forecast_db"], f"{root}/clean_catalog", "cpu")
    write(root, "forecast-result.json", result)


def upload(root, snapshot, evidence):
    modules = ["M00/env.sh", "M00/webhdfs.py", "M03/import_sensors.py", "M03/sensor_metadata.py", "M04/raw_storage.py",
               "M04/schema.hql", "M05/clean.py", "M05/clean.hql", "M05/schema.hql", "M06/shared.py",
               "M09/common.py", "M09/release.py", "M09/prepare.py", "M10/batch.py", "M10/inputs.py",
               "M10/inference.py", "M10/model.py", "M10/check_cluster.py", "M07/control.py",
               "M07/ready.py", "M07/recovery.py", "M06/pig/analytics.py", "tests/m10_project/case.py", SENSORS]
    app = f"{root}/app"
    with TemporaryDirectory(prefix="gomo-m10-oozie-") as temp:
        bundle = Path(temp) / "pipeline.tar.gz"
        with tarfile.open(bundle, "w:gz") as archive:
            for file in modules:
                archive.add(REPO / file, arcname=file)
        dfs("-mkdir", "-p", app)
        dfs("-put", bundle, HERE / "workflow.xml", HERE / "step.sh",
            REPO / "model_du_bao/best_model.pt", app)
    config = evidence / "job.properties"
    config.write_text(f"nameNode={NAMENODE}\nresourceManager={RM}\ntestRoot={root}\nsnapshot={snapshot}\n"
                      f"app={NAMENODE}{app}\noozie.wf.application.path={NAMENODE}{app}\n"
                      "user.name=gomo\noozie.use.system.libpath=true\n", encoding="utf-8")
    return config


def launch(evidence, traffic, extract):
    evidence.mkdir(parents=True, exist_ok=False)
    tag = "m10csv_" + uuid4().hex[:12]
    root = f"/gomo/m10_checks/{tag}"
    snapshot = "sqoop_" + digest((REPO / SENSORS).read_bytes())[:24]
    print(f"CASE GOMO-M10-02 {root}", flush=True)
    spec = {"traffic": stage(traffic, root, evidence, extract), "traffic_csv": str(traffic), "snapshot": snapshot,
            "raw_db": f"{tag}_raw", "clean_db": f"{tag}_clean", "forecast_db": f"{tag}_forecast"}
    write(root, "input.json", spec)
    (evidence / "input.json").write_bytes(encoded(spec))
    dfs("-mkdir", "-p", f"{root}/raw/sensors")
    config = upload(root, snapshot, evidence)
    subprocess.run(["oozie", "validate", str(HERE / "workflow.xml")], check=True)
    output = subprocess.check_output(["oozie", "job", "-config", str(config), "-run"], text=True)
    job = output.strip().rsplit(" ", 1)[-1]
    if not job.endswith("-W"):
        raise ValueError(f"Unexpected Oozie submission: {output}")
    (evidence / "workflow-id.txt").write_text(job + "\n", encoding="utf-8")
    print(f"OOZIE {job}", flush=True)
    deadline = monotonic() + 1500
    previous = None
    while monotonic() < deadline:
        info = status(job)
        state = (info["status"], [(a["name"], a["status"]) for a in info["actions"]])
        if state != previous:
            print(state, flush=True)
            previous = state
        if info["status"] not in ("PREP", "RUNNING"):
            break
        sleep(12)
    else:
        raise TimeoutError(f"Oozie workflow still running: {job}")
    (evidence / "oozie-actions.json").write_bytes(encoded(info))
    by_name = {action["name"]: action for action in info["actions"]}
    actions = {name: action["status"] for name, action in by_name.items()}
    expected = ("refresh-sensors", "plan-clean", "clean-traffic", "verify-clean", "forecast")
    if info["status"] != "SUCCEEDED" or any(actions.get(name) != "OK" for name in expected):
        raise ValueError(f"Unexpected workflow state for {job}: {state}")
    if parsedate_to_datetime(by_name["forecast"]["startTime"]) < parsedate_to_datetime(
            by_name["verify-clean"]["endTime"]):
        raise ValueError("M10 started before Verify Clean finished")
    from M10.batch import verify_ready
    from M10.check_cluster import ROWS, check_hive

    produced = read(root, "forecast-result.json")
    clean = read(root, "_CLEAN_READY")
    manifest = verify_ready(produced["ready"])
    if (slot(produced["origin"]) != ORIGIN or produced["rows"] != ROWS or clean["run_id"] != job
            or manifest["missing_hours"] or len(manifest["identity"]["sources"]) != len(HOURS)
            or {s["marker"] for s in manifest["identity"]["sources"]} != {f"{root}/_CLEAN_READY"}):
        raise ValueError("Published forecast does not match this workflow's three Clean hours")
    check_hive(produced["hive_table"], produced["forecast_id"], ORIGIN, evidence)
    for name, obj in (("clean-ready.json", clean), ("forecast-manifest.json", manifest)):
        (evidence / name).write_bytes(encoded(obj))
    result = {"case": "GOMO-M10-02", "status": "PASS", "workflow": job, "root": root,
              "raw_rows": sum(item["rows"] for item in spec["traffic"].values()),
              "sensors": read(root, "plan.json")["sensors"],
              "clean_rows": sum(part["quality_counts"]["clean_rows"] for part in clean["partitions"].values()),
              "forecast": produced, "actions": {name: actions[name] for name in expected}}
    (evidence / "acceptance.json").write_bytes(encoded(result))
    print(json.dumps(result, sort_keys=True), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    init = modes.add_parser("launch")
    init.add_argument("--evidence", required=True, type=Path)
    init.add_argument("--traffic", type=Path, default=REPO / "data/traffic_data_2022.csv")
    init.add_argument("--extract", action="store_true")
    for mode in ("plan-clean", "verify-clean", "forecast"):
        worker = modes.add_parser(mode)
        worker.add_argument("root")
        worker.add_argument("job")
    args = parser.parse_args()
    if args.mode == "launch":
        launch(args.evidence, args.traffic, args.extract)
    else:
        if not re.fullmatch(r"/gomo/m10_checks/m10csv_[0-9a-f]{12}", args.root):
            parser.error("Worker requires an isolated project test root")
        {"plan-clean": plan_clean, "verify-clean": verify, "forecast": forecast}[args.mode](args.root, args.job)


if __name__ == "__main__":
    main()
