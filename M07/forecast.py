"""Oozie bridge from the current Verify Clean action to one M10 release."""
from contextlib import redirect_stdout
from pathlib import Path
import re
import sys

import torch

from M00.webhdfs import LOCAL_ENDPOINT
from M07.recovery import ROOT, put_once
from M09.common import digest
from M10 import batch
from M10.inputs import CATALOG, WebReads, read_ready


def publish(run_id, marker, version, checkpoint_sha256, checkpoint=Path("forecast.pt")):
    work = f"{ROOT}/runs/{run_id}"
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,80}", run_id) or marker != f"{work}/_CLEAN_READY":
        raise ValueError("M10 must use the current workflow's Clean marker")
    reader = WebReads(LOCAL_ENDPOINT)
    clean = read_ready(marker, reader)
    if clean["run_id"] != run_id or clean["clean_version"] != version:
        raise ValueError("M10 input differs from Verify Clean")
    weights = checkpoint.read_bytes()
    if digest(weights) != checkpoint_sha256:
        raise ValueError("Localized M10 checkpoint checksum mismatch")
    torch.set_num_threads(1)
    result = batch.run(marker, checkpoint, batch.OUT, batch.DATABASE, CATALOG, "cpu", reader=reader,
                       load_predictor=lambda: batch.Predictor.from_bytes(weights, "cpu"))
    # The same action may reuse an already published ORC. Keep the durable record identical.
    record = dict(run_id=run_id, clean_ready=marker, clean_version=version,
                  checkpoint_sha256=checkpoint_sha256, forecast_id=result["forecast_id"],
                  forecast_ready=result["ready"], rows=result["rows"], origin=result["origin"],
                  hive_table=result["hive_table"])
    put_once(f"{work}/forecast.json", record)
    return record


if __name__ == "__main__":
    with redirect_stdout(sys.stderr):
        record = publish(*sys.argv[1:])
    print("forecast_id=" + record["forecast_id"])
    print("forecast_ready=" + record["forecast_ready"])
