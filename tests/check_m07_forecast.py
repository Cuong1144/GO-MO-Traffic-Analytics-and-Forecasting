"""Read back an Oozie M07.14 forecast. Optionally exercise interrupted publication in isolation."""
import argparse
import json
from pathlib import Path
from subprocess import CalledProcessError
from unittest.mock import patch
from uuid import uuid4

import torch

from M00.webhdfs import LOCAL_ENDPOINT
from M07.control import ROOT, identifier, status
from M09.common import digest, slot
from M10 import batch
from M10.check_cluster import check_hive
from M10.inference import DEFAULT_CHECKPOINT
from M10.inputs import CATALOG, WebReads, read_ready


def interrupted_publish(reader, record, checkpoint):
    # A deliberately missing table produces a real Beeline failure without altering the shared table.
    if digest(checkpoint.read_bytes()) != record["checkpoint_sha256"]:
        raise ValueError("Select the same checkpoint as the workflow")
    tag = "m0714_" + uuid4().hex
    root = f"/gomo/m07_checks/{tag}/forecast"
    args = (record["clean_ready"], checkpoint, root, tag, CATALOG, "cpu")
    parent = f"{root}/forecast_id={record['forecast_id']}"
    orc = f"{parent}/data/{batch.FILE}"
    marker = f"{parent}/{batch.READY}"
    hive = batch.hive
    with patch.object(batch, "hive", side_effect=lambda sql: hive(f"SELECT * FROM {tag}.missing_table;")):
        try:
            batch.run(*args, reader=reader)
        except CalledProcessError:
            if not reader.exists(orc) or reader.exists(marker):
                raise RuntimeError("Expected only a staged ORC before successful Hive registration")
        else:
            raise RuntimeError("The missing Hive table unexpectedly existed")
    before = reader.file_status(orc)
    with patch.object(batch.Predictor, "predict_at", side_effect=RuntimeError("Repeated inference")):
        retry = batch.run(*args, reader=reader)
    if (not retry["reused"] or retry["ready"] != marker or retry["forecast_id"] != record["forecast_id"]
            or reader.file_status(orc)["fileId"] != before["fileId"]
            or batch.verify_ready(marker)["forecast_id"] != record["forecast_id"]):
        raise RuntimeError("Retry did not finish the same forecast")
    return retry


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("job", type=identifier)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--test-retry", action="store_true")
    parser.add_argument("--checkpoint", type=Path, default=DEFAULT_CHECKPOINT)
    args = parser.parse_args()
    args.evidence.mkdir(parents=True, exist_ok=True)
    actions = {item["name"]: item for item in status(args.job)["actions"]}
    verify, action = actions["verify-clean"], actions["forecast-m10"]
    if verify["status"] != "OK" or verify["transition"] != "forecast-m10" or action["status"] != "OK":
        raise RuntimeError("The workflow did not complete Verify Clean and M10 in order")
    reader = WebReads(LOCAL_ENDPOINT)
    work = f"{ROOT}/runs/{args.job}"
    record = json.loads(reader.read(f"{work}/forecast.json"))
    marker = f"{work}/_CLEAN_READY"
    clean = read_ready(marker, reader)
    forecast_id = record["forecast_id"]
    published = batch.verify_ready(record["forecast_ready"])
    identity = published["identity"]
    anchor = identity["sources"][-1]
    if (record["run_id"] != clean["run_id"] or record["run_id"] != args.job
            or record["clean_ready"] != marker or anchor["marker"] != marker
            or not record["clean_version"] == clean["clean_version"] == anchor["clean_version"]
            or identity["checkpoint_sha256"] != record["checkpoint_sha256"]
            or record["forecast_ready"] != f"{batch.OUT}/forecast_id={forecast_id}/{batch.READY}"
            or forecast_id != published["forecast_id"] or record["rows"] != published["file"]["rows"]
            or record["origin"] != identity["forecast_origin"]
            or record["hive_table"] != published["hive_table"]
            or record["hive_table"] != batch.table_name(batch.DATABASE)):
        raise ValueError("Oozie, Clean and Forecast publications differ")
    check_hive(record["hive_table"], forecast_id, slot(record["origin"]), args.evidence)
    result = {"status": "PASS", "forecast": record, "action": action["externalId"],
              "sensors": identity["sensors"], "horizon": identity["horizon"],
              "missing_hours": published["missing_hours"]}
    if args.test_retry:
        torch.set_num_threads(1)
        result["retry"] = interrupted_publish(reader, record, args.checkpoint)
    for name, value in (("forecast", record), ("manifest", published), ("acceptance", result)):
        (args.evidence / f"{name}.json").write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
