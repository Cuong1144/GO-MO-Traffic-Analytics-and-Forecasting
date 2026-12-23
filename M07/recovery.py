"""Pin the Clean scope and decide which recovery publication a parent can consume."""
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
import fcntl
import json
import subprocess
from uuid import uuid4

from M03.sensor_metadata import dfs, exists
from M05.clean import partition
from M06.shared import read_clean
from M09.common import MADRID, SLOT, VERSION, WINDOW, digest, encoded, irregular, labels, slot, wall
from M09.release import path, read_ready

ROOT = "/gomo/oozie/m07"
RESULTS = "/gomo/results"


def read_json(location):
    return json.loads(dfs("-cat", location))


def put_once(location, value):
    content = encoded(value)
    if not exists(location):
        temporary = f"{location}.{uuid4().hex}.tmp"
        dfs("-put", "-", temporary, data=content)
        try:
            dfs("-mv", temporary, location)
        except subprocess.CalledProcessError:
            dfs("-rm", "-f", temporary)
            if not exists(location):
                raise
    if dfs("-cat", location) != content:
        raise ValueError(f"Previously pinned content differs: {location}")


def utc_now():
    return datetime.now(timezone.utc)


def published_at(marker):
    return datetime.fromtimestamp(int(dfs("-stat", "%Y", path(marker)).strip()) / 1000, timezone.utc)


def policy(enabled, model, timeout, cutoff, app):
    seconds = int(timeout)
    if (enabled not in ("true", "false") or not 1 <= seconds <= 3600
            or (enabled == "true" and not VERSION.fullmatch(model))
            or (enabled == "false" and model != "none")):
        raise ValueError("Invalid recovery configuration")
    return dict(enabled=enabled == "true", model_version=model, timeout_seconds=seconds,
                cutoff=None if cutoff == "none" else wall(slot(cutoff)), app=app)


def clean_database(run_id):
    return "gomo_m07_" + digest(run_id.encode())[:24]


def catalog_day(state, day):
    return f"{ROOT}/clean_catalog/{state['snapshot']}/{state['sensor_metadata']['version']}/{partition(day, '00', '/').rsplit('/', 1)[0]}"


def register(work, state, manifest):
    day = date.fromisoformat(state["date"])
    directory = catalog_day(state, day)
    dfs("-mkdir", "-p", directory)
    hour = state["hour"]
    version = manifest["clean_version"]
    ref = dict(marker=f"{work}/_CLEAN_READY", clean_version=version, raw=state["raw_fingerprint"],
               published_at=published_at(f"{work}/_CLEAN_READY").isoformat(), hour=hour)
    put_once(f"{directory}/{hour}-{version}.json", ref)
    return ref


def catalog(state, day):
    for day_offset in (-1, 0, 1):
        current = day + timedelta(days=day_offset)
        directory = catalog_day(state, current)
        if not exists(directory):
            continue
        names = [name for name in dfs("-ls", "-C", directory).decode().splitlines() if name.endswith(".json")]
        if not names:
            continue
        for line in dfs("-cat", *names).splitlines():
            ref = json.loads(line)
            yield slot(f"{current} {ref['hour']}:00:00"), ref


def latest(entries, as_of):
    result = {}
    for at, ref in sorted(entries, key=lambda item: (item[1]["published_at"], item[1]["marker"])):
        if datetime.fromisoformat(ref["published_at"]) <= as_of:
            result[at] = ref
    return result


def group_refs(selection, *, context=False):
    grouped = defaultdict(list)
    for at, ref in sorted(selection.items()):
        grouped[(ref["marker"], ref["clean_version"])].append(
            partition(at.date(), at.strftime("%H"), "/") if context else at.strftime("%H"))
    field = "partitions" if context else "hours"
    return [dict(marker=marker, clean_version=version, **{field: values})
            for (marker, version), values in sorted(grouped.items())]


def bounds(target, config):
    start, end = (slot(target[field]) for field in ("start", "end"))
    cutoff = slot(target["cutoff"]) if target.get("cutoff") else slot(config["cutoff"]) if config["cutoff"] else end
    if (start.minute or end.minute or not start < end <= cutoff
            or end > datetime.combine(start.date() + timedelta(days=1), datetime.min.time())
            or cutoff > end + WINDOW * SLOT):
        raise ValueError("Recovery target must be whole hours of one Madrid day and end by the cutoff")
    return start, end, cutoff


def choices(available, start, end, cutoff, enabled):
    analytics = {at: ref for at, ref in available.items() if at.date() == start.date()}
    lower = (start - (WINDOW - 1) * SLOT).replace(minute=0)
    upper = min(cutoff, end + (WINDOW - 1) * SLOT)
    context = {at: ref for at, ref in available.items() if lower <= at < upper} if enabled else {}
    return group_refs(analytics), group_refs(context, context=True), context


def skip_reason(context, start, end, cutoff, as_of):
    if irregular(cutoff) or not any(not irregular(at) for at in labels(start, end)):
        return "madrid_clock_transition"
    if cutoff.replace(tzinfo=MADRID).astimezone(timezone.utc) > as_of:
        return "cutoff_not_reached"
    if any(at.replace(minute=0) not in context and not irregular(at) for at in labels(start, end)):
        return "missing_verified_target_partition"
    count = 0
    for at in labels(start - (WINDOW - 1) * SLOT, min(cutoff, end + (WINDOW - 1) * SLOT)):
        count = count + 1 if not irregular(at) and at.replace(minute=0) in context else 0
        if count >= WINDOW and at >= start and at - (WINDOW - 1) * SLOT < end:
            return None
    return "insufficient_context"


def raw_target(state):
    start = slot(f"{state['date']} {state['hour']}:00:00")
    return dict(start=wall(start), end=wall(start + timedelta(hours=1)))


def receipt_path(state, analytics, context, cutoff, reason):
    payload = dict(raw=state["raw_fingerprint"], config=state["recovery"], clean=analytics, context=context,
                   cutoff=wall(cutoff), eligibility=reason)
    if "forecast_checkpoint" in state:
        payload["forecast_checkpoint"] = state["forecast_checkpoint"]
    return f"{state['receipt']}/m07-v2-{digest(encoded(payload))}.json"


def checked_forecast(run_id, checkpoint, clean):
    work = f"{ROOT}/runs/{run_id}"
    record = read_json(f"{work}/forecast.json")
    forecast_id = record["forecast_id"]
    parent = f"/gomo/forecast/forecast_id={forecast_id}"
    marker = f"{work}/_CLEAN_READY"
    if (not VERSION.fullmatch(forecast_id) or record["run_id"] != run_id
            or record["forecast_ready"] != f"{parent}/_FORECAST_READY"
            or record["checkpoint_sha256"] != checkpoint or record["clean_ready"] != marker
            or not any(ref["marker"] == marker and ref["clean_version"] == record["clean_version"] for ref in clean)):
        raise ValueError("Forecast record differs from the workflow inputs")
    content = dfs("-cat", f"{parent}/manifest.json")
    manifest = json.loads(content)
    identity = manifest["identity"]
    if (dfs("-cat", record["forecast_ready"]).strip() != digest(content).encode()
            or digest(encoded(identity)) != forecast_id or manifest["forecast_id"] != forecast_id
            or identity["checkpoint_sha256"] != checkpoint or manifest["status"] != "published"
            or identity["sources"][-1]["marker"] != marker
            or identity["sources"][-1]["clean_version"] != record["clean_version"]):
        raise ValueError("Forecast publication does not match the M07 record")
    return record


def reuse_receipt(work, state):
    if state["failure"] != "none":
        return False
    start, end, cutoff = bounds(raw_target(state), state["recovery"])
    as_of = utc_now()
    available = latest(catalog(state, start.date()), as_of)
    if start not in available or available[start]["raw"] != state["raw_fingerprint"]:
        return False
    enabled = state["recovery"]["enabled"]
    refs, context, hours = choices(available, start, end, cutoff, enabled)
    reason = skip_reason(hours, start, end, cutoff, as_of) if enabled else "recovery_disabled"
    receipt = receipt_path(state, refs, context, cutoff, reason)
    if not exists(receipt):
        return False
    committed = read_json(receipt)
    archive = path(committed["archive"])
    saved = read_json(archive + "/manifest.json")
    if (not archive.startswith(RESULTS + "/archive/") or not VERSION.fullmatch(committed["analytics_version"])
            or digest(dfs("-cat", archive + "/analytics_input.json")) != committed["analytics_version"]
            or saved["analytics_input_version"] != committed["analytics_version"] or saved["status"] != "verified"
            or saved["archive_run_id"] != committed["run_id"]):
        raise ValueError(f"Invalid publication receipt: {receipt}")
    if state.get("forecast_checkpoint"):
        forecast = checked_forecast(committed["run_id"], state["forecast_checkpoint"], refs)
        if committed.get("forecast") != forecast:
            raise ValueError("Publication receipt differs from the M10 release")
    put_once(f"{work}/reused_receipt.json", dict(receipt=receipt, **committed))
    return True


def pin(work, run_id, config, *, state=None, current=None, replay=None):
    destination = f"{work}/recovery_plan.json"
    if exists(destination):
        plan = read_json(destination)
        return output(plan)
    as_of = utc_now()
    if state:
        start, end, cutoff = bounds(raw_target(state), config)
        available = latest(catalog(state, start.date()), as_of)
        available[start] = current
        refs, recovery_refs, context = choices(available, start, end, cutoff, config["enabled"])
        preselected = None
    else:
        day = date.fromisoformat(replay["date_madrid"])
        selected, refs, _, _ = read_clean(replay["clean"], day)
        preselected = replay["recovered"]
        target = replay.get("target")
        if target is None:
            if config["enabled"]:
                raise ValueError("Recovery replay requires a target range")
            start = slot(f"{day} {min(selected)}:00:00")
            end = slot(f"{day} {max(selected)}:00:00") + timedelta(hours=1)
            cutoff = end
            recovery_refs, context = [], {}
        else:
            start, end, cutoff = bounds(target, config)
            if start.date() != day or preselected:
                raise ValueError("Recovery replay target differs from the Clean day or already has a release")
            available = {slot(f"{day} {hour}:00:00"): ref for ref in refs for hour in ref["hours"]}
            _, recovery_refs, context = choices(available, start, end, cutoff, config["enabled"])
    _, _, snapshot, metadata = read_clean(refs, start.date())
    if state and (snapshot, metadata) != (state["snapshot"], state["sensor_metadata"]):
        raise ValueError("Verify Clean selection differs from the pinned sensor metadata")
    if state:
        context_by_day = defaultdict(dict)
        for at, ref in context.items():
            if at.date() != start.date():
                context_by_day[at.date()][at] = ref
        for day, items in context_by_day.items():
            read_clean(group_refs(items), day)
    reason = skip_reason(context, start, end, cutoff, as_of) if config["enabled"] else "recovery_disabled"
    receipt = receipt_path(state, refs, recovery_refs, cutoff, reason) if state else None
    request = dict(target_start=wall(start), target_end=wall(end), cutoff=wall(cutoff), as_of=as_of.isoformat(),
                   model_version=config["model_version"], sources=recovery_refs)
    wanted = []
    if reason is None:
        for ref in recovery_refs:
            published = published_at(ref["marker"])
            if published > as_of:
                raise ValueError("Recovery context changed after the availability cutoff")
            wanted.append(dict(ref, published_at=published.isoformat()))
    timeout = config["timeout_seconds"]
    plan = dict(run_id=run_id, date_madrid=str(start.date()), clean=refs, request=request, expected_sources=wanted,
                sensor_snapshot_id=snapshot, sensor_metadata=metadata, deadline=(utc_now()+timedelta(seconds=timeout)).isoformat(),
                skip_reason=reason, preselected=preselected, receipt=receipt,
                forecast_checkpoint=state.get("forecast_checkpoint") if state else None)
    put_once(destination, plan)
    return output(plan)


def output(plan):
    return {"runRecovery": "true" if plan["skip_reason"] is None else "false", "deadline": plan["deadline"]}


def accept(work, state):
    plan = read_json(f"{work}/recovery_plan.json")
    destination = f"{work}/recovery_outcome.json"
    if exists(destination):
        return {}
    deadline = datetime.fromisoformat(plan["deadline"])
    if state == "error":
        timed_out = exists(f"{work}/recovery_timed_out.json") or utc_now() >= deadline
        outcome = clean_only("recovery_timeout" if timed_out else "child_error")
    else:
        try:
            report = read_json(f"{work}/recovery_child.json")
            if report["parent_run_id"] != plan["run_id"]:
                raise ValueError("Recovery report belongs to a different parent")
            if datetime.fromisoformat(report["finished_at"]) > deadline:
                outcome = clean_only("recovery_late")
            else:
                outcome = checked_outcome(plan, report)
        except (ValueError, KeyError, TypeError, subprocess.CalledProcessError) as error:
            print(f"Rejected child recovery: {error}", flush=True)
            outcome = clean_only("invalid_recovery_publication")
    put_once(destination, outcome)
    return {}


def clean_only(reason):
    return dict(status="clean", reason=reason, marker=None, recovery_id=None)


def checked_outcome(plan, report):
    expected = {key: value for key, value in plan["request"].items() if key != "sources"}
    expected.update(sources=plan["expected_sources"], sensor_snapshot_id=plan["sensor_snapshot_id"],
                    sensor_metadata=plan["sensor_metadata"], rule_version=2)
    identity = digest(encoded(expected))
    expected["recovery_id"] = identity
    if any(report[key] != value for key, value in expected.items()):
        raise ValueError("Child did not execute the pinned M09 request")
    if report["status"] == "no_candidates" and report["rows"] == 0:
        return clean_only("no_candidates")
    if report["status"] == "skipped" and report["reason"] in ("insufficient_context", "madrid_clock_transition", "missing_verified_target_partition"):
        return clean_only(report["reason"])
    marker = report["ready"]
    wanted_marker = f"{ROOT}/runs/{plan['run_id']}/recovered/recovery_id={identity}/_RECOVERED_READY"
    if marker != wanted_marker:
        raise ValueError("Recovery ready marker belongs to a different parent")
    release = read_ready(marker)
    if (any(release[key] != value for key, value in expected.items())
            or release["rows_sha256"] != report["rows_sha256"] or report["status"] != "published"):
        raise ValueError("Recovered release does not match the child request and publication")
    return dict(status="published", reason=None, marker=marker, recovery_id=identity)


def write_receipt(location, record):
    if location is None:
        return
    dfs("-mkdir", "-p", location.rsplit("/", 1)[0])
    lockfile = f"/var/lib/gomo/.m07-receipt-{digest(location.encode())}.lock"
    with open(lockfile, "a", encoding="utf-8") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if not exists(location):
            put_once(location, record)
