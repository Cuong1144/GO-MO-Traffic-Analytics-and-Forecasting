"""Run the M09 steps of an Oozie child with a shared execution deadline."""
from contextlib import redirect_stdout
from datetime import datetime
import math
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory

from M03.sensor_metadata import dfs, exists, read_metadata
from M07.recovery import ROOT, put_once, read_json, utc_now
from M09.common import digest, slot, wall
from M09.release import read_ready


def parent_plan(run_id):
    if not run_id or not all(c.isascii() and (c.isalnum() or c in "_-") for c in run_id):
        raise ValueError("Invalid parent workflow ID")
    work = f"{ROOT}/runs/{run_id}"
    plan = read_json(f"{work}/recovery_plan.json")
    if plan["run_id"] != run_id or plan["skip_reason"] is not None:
        raise ValueError("Recovery child was not authorized by Verify Clean")
    return work, plan


def remaining(plan):
    return (datetime.fromisoformat(plan["deadline"]) - utc_now()).total_seconds()


def prepare(work, plan, stage, prefix, failure):
    from M09.batch import batch_plan, checked_model, download_model
    from M09.prepare import TEZ_SMALL_BATCH, activity, capabilities, copy_clean, grid_sql, hive, write_grid

    if failure == "recovery-error":
        raise RuntimeError("INJECTED M09 preparation error")
    target = f"{work}/m09_child_plan.json"
    if exists(target):
        return read_json(target)
    identity, dates, hours, files, sensor, reason = batch_plan(plan["request"])
    if (identity["sensor_snapshot_id"] != plan["sensor_snapshot_id"]
            or identity["sensor_metadata"] != plan["sensor_metadata"]
            or identity["sources"] != plan["expected_sources"]):
        raise ValueError("Child received different Clean sources, snapshot or sensor metadata")
    context = dict(identity=identity, dates=[wall(dt) for dt in dates], hours={wall(dt): v for dt, v in hours.items()},
                   skip_reason=reason)
    if not reason:
        with TemporaryDirectory(prefix="gomo-m09-child-") as temp:
            model = download_model(identity["model_version"], Path(temp))
            manifest, _, _ = checked_model(model, identity, sensor)
        sensors = manifest["sensor_ids"]
        identity["scaler_sha256"] = manifest["files"]["scaler.json"]
        metadata = identity["sensor_metadata"]
        dfs("-mkdir", "-p", f"{stage}/grid", f"{stage}/clean")
        hive("CREATE DATABASE IF NOT EXISTS gomo_recovered;")
        copy_clean(files, f"{stage}/clean")
        write_grid(stage, dates, sensors, hours, capabilities(metadata, sensor, dates, set(sensors)),
                   activity(sensor, sensors))
        limit = max(1, math.floor(remaining(plan)))
        sql = f"SET hive.query.timeout.seconds={limit};\n" + TEZ_SMALL_BATCH + grid_sql(stage, prefix, identity["sensor_snapshot_id"])
        dfs("-put", "-", f"{work}/recovery-grid.hql", data=sql.encode())
    put_once(target, context)
    return context


def infer(work, stage, context):
    from M09.batch import checked_model, download_model, infer_batch
    from M09.prepare import read_grid

    target = f"{work}/recovery_candidates.json"
    if exists(target):
        return
    identity = context["identity"]
    reason = context["skip_reason"]
    if reason:
        put_once(target, dict(status="skipped", reason=reason, rows=[], counts={}))
        return
    dates = [slot(value) for value in context["dates"]]
    hours = {slot(at): version for at, version in context["hours"].items()}
    metadata, sensor = read_metadata(identity["sensor_snapshot_id"], identity["sensor_metadata"]["version"])
    if metadata != identity["sensor_metadata"]:
        raise ValueError("Sensors metadata changed after Hive preparation")
    with TemporaryDirectory(prefix="gomo-m09-child-") as temp:
        model = download_model(identity["model_version"], Path(temp))
        manifest, mean, std = checked_model(model, identity, sensor)
        if identity["scaler_sha256"] != manifest["files"]["scaler.json"]:
            raise ValueError("Model scalers changed after Hive preparation")
        grid = read_grid(stage, dates, manifest["sensor_ids"])
        rows, counts = infer_batch(model, manifest, (mean, std), identity, dates, hours, grid)
    put_once(target, dict(status="inferred" if rows else "no_candidates", rows=rows, counts=counts))


def finish(work, plan, stage, prefix, context, failure):
    from M09.batch import publish
    from M09.prepare import hive

    target = f"{work}/recovery_child.json"
    if exists(target):
        return
    result = read_json(f"{work}/recovery_candidates.json")
    identity = context["identity"]
    if result["status"] == "inferred":
        root = f"{work}/recovered"
        dfs("-mkdir", "-p", root)
        rows = [tuple(row) for row in result["rows"]]
        manifest, _ = publish(root, "gomo_recovered", stage, prefix, rows, identity, result["counts"])
        marker = f"{root}/recovery_id={identity['recovery_id']}/_RECOVERED_READY"
        if read_ready(marker) != manifest:
            raise ValueError("Recovered data changed after child publication")
        report = dict(manifest, ready=marker)
    else:
        report = dict(identity, status=result["status"], rows=0, preparation_counts=result["counts"])
        if result["status"] == "skipped":
            report["reason"] = result["reason"]
    if not context["skip_reason"]:
        hive("".join(f"DROP TABLE IF EXISTS {prefix}_{suffix};\n" for suffix in ("grid", "clean", "candidates", "out")))
    if failure == "recovery-version":
        report["model_version"] = "0" * 64
    put_once(target, dict(report, parent_run_id=plan["run_id"], finished_at=utc_now().isoformat()))


def worker(mode, run_id, failure):
    work, plan = parent_plan(run_id)
    stage = f"{work}/m09_stage"
    prefix = f"gomo_recovered.m07_{digest(run_id.encode())[:20]}"
    if mode == "prepare":
        context = prepare(work, plan, stage, prefix, failure)
        return {"runGrid": "false" if context["skip_reason"] else "true"}
    context = read_json(f"{work}/m09_child_plan.json")
    if mode == "infer":
        infer(work, stage, context)
    elif mode == "publish":
        finish(work, plan, stage, prefix, context, failure)
    else:
        raise ValueError(f"Unknown M09 child action: {mode}")
    return {}


def run_bounded(mode, run_id, failure):
    work, plan = parent_plan(run_id)
    seconds = remaining(plan)
    if seconds > 0:
        with subprocess.Popen([sys.executable, "-B", "-m", "M09.orchestration", "--worker", mode, run_id, failure],
                              start_new_session=True) as process:
            try:
                return process.wait(timeout=seconds)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
    put_once(f"{work}/recovery_timed_out.json", dict(run_id=run_id, deadline=plan["deadline"]))
    print("Recovery execution deadline exceeded", file=sys.stderr, flush=True)
    return 124


if __name__ == "__main__":
    if sys.argv[1] == "--worker":
        with redirect_stdout(sys.stderr):
            properties = worker(*sys.argv[2:])
        for key, value in properties.items():
            print(f"{key}={value}")
    else:
        raise SystemExit(run_bounded(*sys.argv[1:]))
