"""Select one M06 input and pass its version to both Oozie branches."""
from datetime import date
import fcntl
import json
import re
from uuid import uuid4

from M03.sensor_metadata import dfs, exists
from M06.hive.shared import script
from M06.shared import build, read_input
from M07.recovery import checked_forecast, clean_only, read_json, write_receipt
from M08.analytics import archive
from M08.results import ROOT as RESULTS, date_parts
from M09.common import VERSION, encoded
from M09.release import read_ready


def put_once(destination, data):
    if exists(destination):
        if dfs("-cat", destination) != data:
            raise ValueError(f"Previously pinned content differs: {destination}")
        return
    temporary = f"{destination}.{uuid4().hex}.tmp"
    dfs("-put", "-", temporary, data=data)
    dfs("-mv", temporary, destination)


def select(work, run_id, failure):
    plan = read_json(f"{work}/recovery_plan.json")
    if plan["run_id"] != run_id:
        raise ValueError("Verify Clean belongs to a different workflow")
    checkpoint = f"{work}/analytics_selection.json"
    if exists(checkpoint):
        outcome = read_json(checkpoint)
    elif plan["preselected"]:
        marker = plan["preselected"]
        outcome = dict(status="published", reason=None, marker=marker, recovery_id=read_ready(marker)["recovery_id"])
    elif plan["skip_reason"]:
        outcome = clean_only(plan["skip_reason"])
    else:
        outcome = read_json(f"{work}/recovery_outcome.json")
    put_once(checkpoint, encoded(outcome))
    day = date.fromisoformat(plan["date_madrid"])
    manifest, version = build(work, run_id, day, plan["clean"], outcome["marker"], outcome)
    if ((manifest["sensor_snapshot_id"], manifest["sensor_metadata"], manifest["recovery_id"])
            != (plan["sensor_snapshot_id"], plan["sensor_metadata"], outcome["recovery_id"])):
        raise ValueError("Materialized M06 input differs from the pinned selection")
    publication = {"version": version, "receipt": plan["receipt"]}
    if plan.get("forecast_checkpoint"):
        publication["forecast"] = checked_forecast(run_id, plan["forecast_checkpoint"], plan["clean"])
    put_once(f"{work}/analytics_plan.json", encoded(publication))
    put_once(f"{work}/hive.hql", script(work, manifest, version).encode())
    return {"analyticsVersion": version, "analyticsManifest": f"{work}/analytics_input/meta/manifest.json",
            "pigInput": f"{work}/missing-fixture-input" if failure == "pig" else manifest["orc_location"]}


def publish(work, run_id, version, failure="none"):
    if not VERSION.fullmatch(version) or not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", run_id):
        raise ValueError("Invalid analytics version or run ID")
    with open(f"/var/lib/gomo/.m07-publish-{run_id}.lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        plan = json.loads(dfs("-cat", f"{work}/analytics_plan.json"))
        manifest, _ = read_input(f"{work}/analytics_input", version)
        if plan["version"] != version or manifest["run_id"] != run_id:
            raise ValueError("Analytics publication differs from Plan Analytics")
        _, by_date = date_parts(date.fromisoformat(manifest["date_madrid"]))
        destination = f"{RESULTS}/archive/{by_date}/run_id={run_id}"
        archive(work, version, destination, failure=failure)
        receipt = plan["receipt"]
        if receipt and "recovery_outcome" in manifest:
            record = dict(run_id=run_id, analytics_version=version, archive=destination,
                          recovery_outcome=manifest["recovery_outcome"])
            if "forecast" in plan:
                record["forecast"] = plan["forecast"]
            write_receipt(receipt, record)
        elif receipt and not exists(receipt):
            dfs("-mkdir", "-p", receipt.rsplit("/", 1)[0])
            put_once(receipt, (run_id + "\n").encode())
    return {}
