"""Read the pinned M07 policy and compare M06 with the immutable M08 copy."""
from datetime import date
import json

from M00.webhdfs import LOCAL_ENDPOINT, request
from M07.recovery import ROOT, RESULTS
from M09.common import digest


def read(path):
    return request(LOCAL_ENDPOINT, path, "OPEN", user="gomo")


def report(job):
    work = f"{ROOT}/runs/{job}"
    plan = json.loads(read(work+"/recovery_plan.json"))
    raw = read(work+"/analytics_input/meta/manifest.json")
    source = json.loads(raw)
    day = date.fromisoformat(source["date_madrid"])
    archive = f"{RESULTS}/archive/{day:year=%Y/month=%m/day=%d}/run_id={job}"
    saved = json.loads(read(archive+"/manifest.json"))
    outcome = source["recovery_outcome"]
    applied = bool(source["recovery_id"])
    requested = plan["request"]["model_version"]
    if (not job == plan["run_id"] == source["run_id"] == saved["archive_run_id"]
            or saved["status"] != "verified" or saved["analytics_input_version"] != digest(raw)
            or read(archive+"/analytics_input.json") != raw
            or any(source[k] != saved[k] for k in ("recovery_id","model_version","model_cells"))
            or saved["recovery_status"] != ("applied" if applied else "clean_only")
            or outcome["recovery_id"] != source["recovery_id"]):
        raise ValueError("M06 and M08 differ")
    if applied:
        if outcome["status"] != "published" or outcome["reason"] or source["model_version"] != requested:
            raise ValueError("Unexpected recovery release")
    elif outcome["status"] != "clean" or not outcome["reason"] or source["model_version"] or source["model_cells"]:
        raise ValueError("Invalid Clean fallback")
    return dict(job=job, archive=archive, analytics_input_version=digest(raw),
                mode=saved["recovery_status"], reason=outcome["reason"], deadline=plan["deadline"],
                requested_model=requested, model_version=source["model_version"],
                recovery_id=source["recovery_id"], model_cells=source["model_cells"],
                hours=source["hour_selection"])

