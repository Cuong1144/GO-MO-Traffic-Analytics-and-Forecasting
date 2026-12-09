"""Recheck M08 publication and retry on a completed pair of Hive/Pig outputs."""
import argparse
from datetime import date
import json
from pathlib import Path
import re
from uuid import uuid4

from M03.sensor_metadata import dfs, exists
from M06.shared import read_input
from M07.analytics import publish
from M08.analytics import check_archive
from M08.results import ROOT, date_parts
from M09.common import digest, encoded


def check(job, failure, evidence):
    if not re.fullmatch(r"[A-Za-z0-9_-]+-W", job):
        raise ValueError("Expected an Oozie workflow ID")
    work = f"/gomo/oozie/m07/runs/{job}"
    document = f"{work}/analytics_plan.json"
    version = json.loads(dfs("-cat", document))["version"]
    manifest, _ = read_input(f"{work}/analytics_input", version)
    _, partition = date_parts(date.fromisoformat(manifest["date_madrid"]))
    target = f"{ROOT}/archive/{partition}/run_id={job}"
    checkpoint = f"{work}/m08_publication.json"
    if not exists(target):
        try:
            publish(work, job, version, failure)
        except RuntimeError as error:
            if not str(error).startswith("INJECTED "):
                raise
            print(str(error), flush=True)
        else:
            raise RuntimeError("Expected publication fault")
        assert exists(checkpoint) and exists(target) == (failure == "after-archive")
    original = dfs("-cat", checkpoint)
    saved_before = dfs("-cat", f"{target}/manifest.json") if exists(target) else None
    publish(work, job, version)
    saved = dfs("-cat", f"{target}/manifest.json")
    assert dfs("-cat", checkpoint) == original and (saved_before is None or saved == saved_before)
    value = json.loads(saved)
    assert value["schema_version"] == 3 and value["analytics_input_version"] == version
    assert value["model_cells"] == manifest["model_cells"] and value["model_version"] == manifest["model_version"]
    assert len(value["hive_rows"]) == len(value["pig_rows"]) == 6
    assert version == digest(dfs("-cat", f"{target}/analytics_input.json"))
    copied = f"/gomo/m08_checks/{uuid4().hex}"
    dfs("-mkdir", "-p", "/gomo/m08_checks")
    dfs("-cp", "-p", target, copied)
    report = f"{copied}/report/measurement_coverage.csv"
    try:
        dfs("-put", "-f", "-", report, data=b"changed report checksum\n")
        try:
            check_archive(copied, value, version, value["archived_hdfs_files"])
        except ValueError as error:
            assert "Archived report checksum differs" in str(error)
            print(f"PASS rejected damaged archive: {error}", flush=True)
        else:
            raise RuntimeError("Changed report was accepted")
        dfs("-cp", "-f", f"{target}/report/measurement_coverage.csv", report)
        orc = next(name for name in value["archived_hdfs_files"] if name.startswith("hive/"))
        dfs("-put", "-f", "-", f"{copied}/{orc}", data=b"changed ORC checksum\n")
        try:
            check_archive(copied, value, version, value["archived_hdfs_files"])
        except ValueError as error:
            assert "archive differs" in str(error)
            print(f"PASS rejected damaged archive ORC: {orc}", flush=True)
        else:
            raise RuntimeError("Changed ORC was accepted")
    finally:
        dfs("-rm", "-r", "-skipTrash", copied)
    evidence.mkdir(parents=True, exist_ok=True)
    (evidence / "archive.json").write_bytes(saved)
    (evidence / "analytics_input.json").write_bytes(dfs("-cat", f"{target}/analytics_input.json"))
    (evidence / "measurement_coverage.csv").write_bytes(dfs("-cat", f"{target}/report/measurement_coverage.csv"))
    (evidence / "result.json").write_bytes(encoded(
        dict(job=job, checked_fault=failure, archive=target, publication_checkpoint_sha256=digest(original))))
    print(f"PASS M08 {value['recovery_status']} / {value['model_cells']} model cells / {target}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job")
    parser.add_argument("failure", choices=("after-pig", "after-archive"))
    parser.add_argument("evidence", type=Path)
    args = parser.parse_args()
    check(args.job, args.failure, args.evidence)
