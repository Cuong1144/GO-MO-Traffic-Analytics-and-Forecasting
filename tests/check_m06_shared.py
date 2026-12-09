"""Inspect one Oozie run and prove Clean parity and recovery selection on the fixture."""
from collections import Counter
from datetime import date
from decimal import Decimal
from email.utils import parsedate_to_datetime
import json
from pathlib import Path
import sys
from time import monotonic, sleep

from M03.sensor_metadata import dfs
from M05.clean import hive
from M06.hive import shared as hive_branch
from M06.pig.analytics import read_tsv
from M06.shared import read_input, TEZ_SMALL
from M07.control import ROOT, status
from M08.results import ROOT as RESULTS, date_parts
from M09.common import encoded


def fixture_parity(manifest, work, archive):
    from M09.check_cluster import fixture_rows, ROOT as REPO

    source = REPO / "M09/runtime/go-mo-sample/2024.csv"
    _, gaps, zeros = fixture_rows(source)
    inputs = hive_branch.parameters(work, manifest)["result_db"]
    rows = hive(TEZ_SMALL + f"""
SELECT sensor_id,CAST(entry_date AS STRING),traffic_intensity,sensor_occupancy,read_error,is_interpolated,
 selected_rate,selected_occupancy,rate_source,occupancy_source,row_source,rate_recovery_reason,occupancy_recovery_reason
FROM {inputs}.analytics_input;
""")
    modeled = {}
    seen_zeros = set()
    restored = set()
    old_totals = Counter()
    for line in rows.splitlines():
        sensor, at, raw_rate, raw_occ, flags, bits, rate, occ, rate_source, occ_source, row_source, rr, ro = line.split("\t")
        key = int(sensor), at
        if row_source != "clean":
            restored.add(key)
        for metric, raw, value, origin, reason in (
            ("traffic_intensity", raw_rate, rate, rate_source, rr), ("sensor_occupancy", raw_occ, occ, occ_source, ro),
        ):
            cell = (*key, metric)
            if origin == "model_recovered":
                modeled[cell] = reason
            else:
                accepted = value == "NULL" if raw == "NULL" or flags == "S" else Decimal(value) == Decimal(raw)
                assert accepted, (cell, raw, value)
            if cell in zeros and origin == "original" and value != "NULL" and Decimal(value) == 0:
                seen_zeros.add(cell)
        if raw_rate != "NULL" and flags != "S":
            old_totals[at[11:13]] += Decimal(raw_rate)
    assert seen_zeros == zeros
    if manifest["recovery_id"]:
        assert modeled == gaps and restored == {key[:2] for key, reason in gaps.items() if reason == "absent_row"}
        print(f"PASS {len(modeled)} approved model cells, {len(restored)} expected missing row, {len(zeros)} original zero cells", flush=True)
    else:
        assert not modeled and not restored
        hourly = read_tsv(f"{archive}/pig/hourly_traffic")
        assert {row[0]: Decimal(row[8]) for row in hourly if row[8]} == dict(old_totals)
        print(f"PASS Clean-only hourly totals reproduce the original filtering rule and preserve {len(zeros)} source zero cells", flush=True)


def main(job, mode, evidence):
    last = None
    deadline = monotonic() + 1800
    while monotonic() < deadline:
        info = status(job)
        actions = {item["name"]: item for item in info["actions"]}
        state = (info["status"], tuple((item["name"], item["status"]) for item in info["actions"]))
        if state != last:
            print(job, state[0], " ".join(f"{name}={value}" for name, value in state[1]), flush=True)
            last = state
        if info["status"] != "RUNNING" and info["status"] != "PREP":
            break
        sleep(10)
    (evidence / f"{mode}-actions.json").write_bytes(encoded(info))
    assert info["status"] == "SUCCEEDED", (info["status"], [(name, item.get("errorMessage"))
                                                            for name, item in actions.items() if item["status"] in ("ERROR", "FAILED")])
    for name in ("plan-analytics", "hive-analytics", "pig-analytics", "analytics-join", "verify-and-archive"):
        assert actions[name]["status"] == "OK", name
    assert parsedate_to_datetime(actions["verify-and-archive"]["startTime"]) >= max(
        parsedate_to_datetime(actions[name]["endTime"]) for name in ("hive-analytics", "pig-analytics"))
    work = f"{ROOT}/runs/{job}"
    plan = json.loads(dfs("-cat", f"{work}/analytics_plan.json"))
    manifest, version = read_input(f"{work}/analytics_input", plan["version"])
    _, daypath = date_parts(date.fromisoformat(manifest["date_madrid"]))
    archive = f"{RESULTS}/archive/{daypath}/run_id={job}"
    result = json.loads(dfs("-cat", f"{archive}/manifest.json"))
    assert result["analytics_input_version"] == version and result["status"] == "verified"
    assert len(result["hive_rows"]) == len(result["pig_rows"]) == 6
    if mode == "raw":
        assert all(actions[name]["status"] == "OK" for name in ("refresh-sensors", "clean-traffic", "verify-clean"))
        assert manifest["rows_by_hour"] == {"03": 17672} and not result["model_cells"]
    else:
        fixture_parity(manifest, work, archive)
    (evidence / f"{mode}-input.json").write_bytes(dfs("-cat", f"{work}/analytics_input/meta/manifest.json"))
    (evidence / f"{mode}-archive.json").write_bytes(encoded(result))
    (evidence / f"{mode}-coverage.csv").write_bytes(dfs("-cat", f"{archive}/report/measurement_coverage.csv"))
    print(f"PASS M06/M08 {mode}: {manifest['included_hours']} / {manifest['rows_by_hour']} / {result['model_cells']} recovered cells", flush=True)


if __name__ == "__main__":
    job, mode, output = sys.argv[1:]
    main(job, mode, Path(output))
