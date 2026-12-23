"""Prepare and verify the native Oozie actions using the existing GO-MO modules."""
from contextlib import redirect_stdout
from datetime import date
import fcntl
import io
import json
import re
import subprocess
import sys
from uuid import uuid4

from M03.import_sensors import assert_same, rows_from_csv
from M03.sensor_metadata import json_bytes, read_metadata, sensor_rows_digest
from M05.clean import clean_files, clean_version, hive, partition, prepare_sql, verify_clean
from M06.hive import analytics as hive_branch
from M06.pig import analytics as pig_branch
from M06.shared import TEZ_SMALL
from M07 import analytics as shared_analytics, recovery
from M08.results import ROOT as RESULTS, archive, clean_paths, inventory

RAW = "/gomo/raw"
ROOT = "/gomo/oozie/m07"
hdfs = pig_branch.hdfs
exists = pig_branch.exists


def put_text(value, destination):
    subprocess.run(["hdfs", "dfs", "-put", "-", destination], input=value, encoding="utf-8", check=True)


def raw_fingerprint(location):
    # The registered pilot contains one immutable Flume file per closed hour.
    return hdfs("-checksum", f"{location}/traffic-flume.csv").strip().split()[1:]


def prepare(work, window, snapshot, refresh, force, metadata_version="default", analytics_input="legacy",
            enabled="false", model="none", timeout="600", cutoff="none", app="none", failure="none",
            forecast_checkpoint=None):
    if f"{ROOT}/ready/" in window:
        window = hdfs("-cat", f"{window.rstrip('/')}/_READY").strip()
    match = re.search(r"(?:^|/)year=(\d{4})/month=(\d{2})/day=(\d{2})/hour=([0-2]\d)/?$", window)
    if not match or int(match[4]) > 23 or not re.fullmatch(r"sqoop_[0-9a-f]{24}", snapshot):
        raise ValueError(f"Invalid window or snapshot: {window}, {snapshot}")
    day = date.fromisoformat("-".join(match.groups()[:3]))
    hour = match[4]
    traffic = f"{RAW}/traffic/{partition(day, hour, '/')}"
    if not exists(f"{traffic}/traffic-flume.csv"):
        raise RuntimeError(f"Flume has not published {traffic}")
    spec = partition(day, hour, ",")
    if partition(day, hour, "/") not in hive(f"SHOW PARTITIONS gomo_raw.traffic PARTITION ({spec});").splitlines():
        raise RuntimeError(f"M02/M04 has not registered {traffic}")
    metadata, _ = read_metadata(snapshot, None if metadata_version == "default" else metadata_version)
    state = {"date": day.isoformat(), "hour": hour, "snapshot": snapshot, "sensor_metadata": metadata,
             "day_path": traffic.split("/traffic/")[1].rsplit("/", 1)[0]}
    receipt = f"{ROOT}/done/{state['day_path']}/hour={hour}/{snapshot}-{metadata['version']}"
    state["receipt"] = receipt
    prep_receipt = receipt + "-shared-v1" if analytics_input == "shared" else receipt
    hdfs("-mkdir", "-p", work)
    if analytics_input == "coordinated":
        if forecast_checkpoint is not None:
            if not re.fullmatch(r"[0-9a-f]{64}", forecast_checkpoint):
                raise ValueError("Invalid M10 checkpoint SHA-256")
            state["forecast_checkpoint"] = forecast_checkpoint
        state.update(recovery=recovery.policy(enabled, model, timeout, cutoff, app), failure=failure,
                     raw_fingerprint=raw_fingerprint(traffic), receipt=receipt.replace(f"{ROOT}/done/", f"{ROOT}/done-v2/"))
        skipped = force != "true" and refresh != "true" and recovery.reuse_receipt(work, state)
    else:
        skipped = force != "true" and exists(prep_receipt)
    sensor_path = f"{RAW}/sensors/snapshot_id={snapshot}"
    state["refresh"] = not skipped and (refresh == "true" or not exists(sensor_path))
    recovery.put_once(f"{work}/window.json", state)
    return {"skip": str(skipped).lower(), "refresh": str(state["refresh"]).lower()}


def checked_sensor_metadata(state):
    reference, value = read_metadata(state["snapshot"], state["sensor_metadata"]["version"])
    if reference != state["sensor_metadata"]:
        raise RuntimeError("Selected sensor metadata differs from the pinned version")
    return value


def clean_options(work, state, run_id):
    return (dict(clean_db=recovery.clean_database(run_id), clean_root=f"{work}/clean", tez=TEZ_SMALL)
            if "recovery" in state else {})


def clean_plan(work, state, day, run_id):
    snapshot = state["snapshot"]
    metadata = checked_sensor_metadata(state)
    target = f"{RAW}/sensors/snapshot_id={snapshot}"
    if state["refresh"]:
        source = f"{work}/sensors"
        if not exists(source + "/_SUCCESS"):
            raise RuntimeError("Sqoop did not commit the staged import")
        with redirect_stdout(io.StringIO()):
            staged = rows_from_csv(hdfs("-cat", source + "/part-m-*"), sqoop=True)
            if sensor_rows_digest(staged) != metadata["sensor_rows_sha256"] or len(staged) != metadata["sensor_rows"]:
                raise RuntimeError("Sqoop refresh differs from the pinned sensor metadata")
            if exists(target):
                assert_same(rows_from_csv(hdfs("-cat", target + "/part-m-*"), sqoop=True), staged, "Sqoop refresh")
            else:
                hdfs("-mv", source, target)
            print(f"Sqoop verified {len(staged)} unique sensor IDs", file=sys.stderr)
    else:
        raw = rows_from_csv(hdfs("-cat", target + "/part-m-*"), sqoop=True)
        if sensor_rows_digest(raw) != metadata["sensor_rows_sha256"] or len(raw) != metadata["sensor_rows"]:
            raise RuntimeError("Raw Sensors differs from the pinned sensor metadata")
    hive(f"ALTER TABLE gomo_raw.sensors ADD IF NOT EXISTS PARTITION (snapshot_id='{snapshot}') LOCATION '{target}';")
    strategy, sql = prepare_sql(day, [state["hour"]], snapshot, run_id=run_id, **clean_options(work, state, run_id))
    put_text(sql, f"{work}/clean.hql")
    put_text(strategy, f"{work}/strategy")
    return {}


def verify_clean_step(work, state, day, run_id, failure):
    checked_sensor_metadata(state)
    strategy = hdfs("-cat", f"{work}/strategy").strip()
    expected_run = f"test-{run_id}" if failure == "clean-version" else run_id
    options = clean_options(work, state, run_id)
    if options and raw_fingerprint(f"{RAW}/traffic/{partition(day, state['hour'], '/')}") != state["raw_fingerprint"]:
        raise ValueError("Raw window changed after it was pinned")
    manifest = verify_clean(day, [state["hour"]], state["snapshot"], strategy, run_id=expected_run,
                            sensor_metadata=state["sensor_metadata"], **options)
    destination = f"{work}/_CLEAN_READY"
    if exists(destination):
        if json.loads(hdfs("-cat", destination)) != manifest:
            raise RuntimeError(f"Verified Clean version differs from {destination}")
    else:
        put_checkpoint(json_bytes(manifest).decode("utf-8"), destination)
    result = {"cleanVersion": manifest["clean_version"], "cleanReady": destination}
    if options:
        ref = recovery.register(work, state, manifest)
        result.update(recovery.pin(work, run_id, state["recovery"], state=state, current=ref))
    return result


def require_ready_clean(work, state, day, run_id, version):
    manifest = json.loads(hdfs("-cat", f"{work}/_CLEAN_READY"))
    if (manifest["schema_version"] != 1 or manifest["clean_version"] != version or clean_version(manifest) != version
            or manifest["run_id"] != run_id or manifest["date_madrid"] != day.isoformat()
            or manifest["sensor_snapshot_id"] != state["snapshot"] or manifest["sensor_metadata"] != state["sensor_metadata"]
            or set(manifest["partitions"]) != {state["hour"]}):
        raise RuntimeError("_CLEAN_READY does not match the selected workflow, Clean or sensor metadata version")
    checked_sensor_metadata(state)
    expected = {table["location"]: table["files"] for entry in manifest["partitions"].values()
                for table in entry["tables"].values()}
    if clean_files(list(expected)) != expected:
        raise RuntimeError("Clean files differ from the version recorded in _CLEAN_READY")


def make_analytics(work, state, day, run_id, version, failure):
    require_ready_clean(work, state, day, run_id, version)
    spec = partition(day, state["hour"], ",").rsplit(", ", 1)[0]
    result = hive(f"SHOW PARTITIONS gomo_clean.traffic_enriched PARTITION ({spec});").splitlines()
    quality = hive(f"SHOW PARTITIONS gomo_clean.traffic_quality PARTITION ({spec});").splitlines()
    hours = sorted(row.rsplit("=", 1)[1] for row in result)
    if sorted(result) != sorted(quality) or not hours or any(not re.fullmatch(r"(0\d|1\d|2[0-3])", x) for x in hours):
        raise RuntimeError("Clean and quality partitions are inconsistent")
    params = dict(clean_db="gomo_clean", result_db="gomo_hive", result_root="/gomo/results/hive",
                  day_spec=spec, day_filter=spec.replace(", ", " AND "), hour_count=len(hours))
    sql = hive_branch.query("schema.hql", **params) + hive_branch.query("analytics.hql", **params)
    put_text(sql, f"{work}/hive.hql")
    hour_glob = hours[0] if len(hours) == 1 else "{" + ",".join(hours) + "}"
    path = f"/gomo/clean/traffic_enriched/{state['day_path']}/hour={hour_glob}"
    return {"pigInput": f"{work}/missing-fixture-input" if failure == "pig" else path}


def put_checkpoint(value, destination):
    temporary = f"{destination}.{uuid4().hex}.tmp"
    put_text(value, temporary)
    hdfs("-mv", temporary, destination)


def publication_checkpoint(work, state, day, target):
    checkpoint = f"{work}/publication.json"
    if exists(checkpoint):
        return json.loads(hdfs("-cat", checkpoint))
    if exists(target):
        raise RuntimeError("Published Pig output has no publication checkpoint")
    spec = partition(day, state["hour"], ",").rsplit(", ", 1)[0]
    rows = hive(f"SELECT `hour`, clean_rows FROM gomo_clean.traffic_quality WHERE {spec.replace(', ', ' AND ')};")
    audit = {hour: int(count) for hour, count in (line.split("\t") for line in rows.splitlines())}
    if state["hour"] not in audit or len(audit) != len(rows.splitlines()):
        raise RuntimeError("Missing or duplicate Clean audit hour")
    staged = f"{work}/pig"
    pig_branch.verify(day, audit, staged)
    day_path = state["day_path"]
    paths = [
        *clean_paths(day_path, audit),
        *(f"{RESULTS}/hive/{table}/{day_path}" for table in hive_branch.TABLES),
        *(f"{staged}/{table}" for table in pig_branch.TABLES),
    ]
    sources = {
        target + path.removeprefix(staged) if path.startswith(staged + "/") else path: info
        for path, info in inventory(paths).items()
    }
    put_checkpoint(json.dumps(sources, sort_keys=True), checkpoint)
    return sources


def verify_existing_archive(destination, day, run_id, sources):
    manifest = json.loads(hdfs("-cat", f"{destination}/manifest.json"))
    if (manifest["status"] != "verified" or manifest["archive_run_id"] != run_id
            or manifest["pig_run_id"] != run_id or manifest["date_madrid"] != day.isoformat()
            or manifest["source_hdfs_files"] != sources
            or set(manifest["hive_rows"]) != set(hive_branch.TABLES)
            or set(manifest["pig_rows"]) != set(pig_branch.TABLES)):
        raise RuntimeError(f"Existing archive does not match publication checkpoint: {destination}")
    paths = [f"{destination}/{branch}/{table}"
             for branch, tables in (("hive", hive_branch.TABLES), ("pig", pig_branch.TABLES))
             for table in tables]
    expected = {f"{destination}/{path}": info for path, info in manifest["archived_hdfs_files"].items()}
    if inventory(paths) != expected:
        raise RuntimeError(f"Existing archive files differ from manifest: {destination}")


def publish(work, state, day, run_id, version, failure="none"):
    with open(f"/var/lib/gomo/.m07-publish-{run_id}.lock", "a", encoding="utf-8") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        require_ready_clean(work, state, day, run_id, version)
        return complete_publication(work, state, day, run_id, failure)


def complete_publication(work, state, day, run_id, failure):
    parent = f"{RESULTS}/pig/{state['day_path']}"
    target = f"{parent}/run_id={run_id}"
    destination = f"{RESULTS}/archive/{state['day_path']}/run_id={run_id}"
    sources = publication_checkpoint(work, state, day, target)
    if exists(target):
        if exists(f"{work}/pig"):
            raise RuntimeError(f"Both staged and published Pig output exist for {run_id}")
        print(f"RECOVER reuse Pig {target}", flush=True)
    else:
        hdfs("-mkdir", "-p", parent)
        hdfs("-mv", f"{work}/pig", target)
        print(f"COMMIT Pig {target}", flush=True)
    if failure == "after-pig":
        raise RuntimeError("INJECTED after Pig commit, before archive")
    if exists(destination):
        verify_existing_archive(destination, day, run_id, sources)
        print(f"RECOVER reuse verified archive {destination}", flush=True)
    else:
        archive(day, run_id, run_id, expected_sources=sources)
    if failure == "after-archive":
        raise RuntimeError("INJECTED after archive commit, before receipt")
    receipt = state["receipt"]
    hdfs("-mkdir", "-p", receipt.rsplit("/", 1)[0])
    if not exists(receipt):
        put_checkpoint(run_id + "\n", receipt)
    return {}


def main():
    stage, run_id, *args = sys.argv[1:]
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,80}", run_id):
        raise ValueError("Invalid workflow ID")
    work = f"{ROOT}/runs/{run_id}"
    with redirect_stdout(sys.stderr):
        if stage == "prepare":
            output = prepare(work, *args)
        elif stage == "plan-shared-analytics":
            output = shared_analytics.select(work, run_id, *args)
        elif stage == "verify-replay":
            replay, enabled, model, timeout, cutoff, app = args
            request = recovery.read_json(replay)
            if set(request) not in ({"date_madrid", "clean", "recovered"}, {"date_madrid", "clean", "recovered", "target"}):
                raise ValueError("Analytics replay contains unexpected fields")
            hdfs("-mkdir", "-p", work)
            output = recovery.pin(work, run_id, recovery.policy(enabled, model, timeout, cutoff, app), replay=request)
        elif stage == "accept-recovery":
            output = recovery.accept(work, *args)
        elif stage == "archive-shared-analytics":
            output = shared_analytics.publish(work, run_id, *args)
        else:
            state = json.loads(hdfs("-cat", f"{work}/window.json"))
            day = date.fromisoformat(state["date"])
            if stage == "clean-plan":
                output = clean_plan(work, state, day, run_id)
            elif stage == "verify-clean":
                output = verify_clean_step(work, state, day, run_id, *args)
            elif stage == "analytics-plan":
                output = make_analytics(work, state, day, run_id, *args)
            elif stage == "publish":
                output = publish(work, state, day, run_id, *args)
            else:
                raise ValueError(f"Unknown workflow step: {stage}")
    for key, value in output.items():
        print(f"{key}={value}")


if __name__ == "__main__":
    main()
