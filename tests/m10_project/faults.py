"""Replay sensor transmission faults at the Hive and M10 test gates."""

import argparse
from datetime import datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
import re
import socket
from tempfile import TemporaryDirectory
from unittest.mock import patch
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DATA = ROOT / "tests/runtime/m10_project_20261209/traffic-2022-01-01-01-04.csv"
YEAR_DATA = ROOT / "data/traffic_data_2022.csv"
HOUR_PREFIXES = {b"2022-01-01 01", b"2022-01-01 02", b"2022-01-01 03"}
SENSOR = 1001
FAULTS = {
    "01:00": "numeric_zero",
    "01:15": "disconnect_retry",
    "01:30": "disconnect_lost",
    "01:45": "empty_body",
    "02:00": "corrupt_invalid_number",
    "02:15": "corrupt_valid_number",
    "02:30": "empty_measurement",
}


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + "\n", encoding="utf-8")


def sha(body):
    return sha256(body).hexdigest()


def transmit(listener, payload):
    """A fresh TCP connection for each attempt, including the retry."""
    with socket.create_connection(listener.getsockname(), timeout=3) as sender:
        sender.sendall(payload)
        sender.shutdown(socket.SHUT_WR)
        receiver, _ = listener.accept()
        with receiver:
            receiver.settimeout(3)
            with receiver.makefile("rb") as stream:
                return stream.read()


def attempt_record(sent, received):
    if not received:
        status = "empty_body"
    elif len(received) < len(sent):
        status = "truncated"
    elif sha(received) != sha(sent):
        status = "checksum_mismatch"
    else:
        status = "complete"
    return {"status": status, "expected_bytes": len(sent), "received_bytes": len(received),
            "expected_sha256": sha(sent), "received_sha256": sha(received)}


def change_field(body, index, replacement):
    fields = body.split(b",")
    fields[index] = replacement
    return b",".join(fields)


def simulate(listener, kind, intended):
    header_length = len(b",".join(intended.split(b",")[:2])) + 1
    delivered = []
    if kind in ("disconnect_retry", "disconnect_lost"):
        delivered.append(transmit(listener, intended[:header_length]))
        if kind == "disconnect_retry":
            delivered.append(transmit(listener, intended))
    elif kind == "empty_body":
        delivered.append(transmit(listener, b""))
    elif kind == "corrupt_invalid_number":
        delivered.append(transmit(listener, change_field(intended, 2, b"X" * len(intended.split(b",")[2]))))
    elif kind == "corrupt_valid_number":
        intensity = intended.split(b",")[2]
        replacement = (b"8" if intensity.startswith(b"7") else b"7") + intensity[1:]
        delivered.append(transmit(listener, change_field(intended, 2, replacement)))
    elif kind == "empty_measurement":
        delivered.append(transmit(listener, change_field(intended, 3, b"")))
    else:
        delivered.append(transmit(listener, intended))
    records = [attempt_record(intended, payload) for payload in delivered]
    # Let structurally intact CSV rows reach the real pipeline to observe its behavior.
    last = delivered[-1]
    return records, last if last.count(b",") == 6 else None


def fixture(source, evidence):
    expected, cases = {}, {}
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        listener.settimeout(3)
        with source.open("rb") as stream, (evidence / "received.csv").open("wb") as output:
            for line in stream:
                first_comma = line.find(b",")
                if line[first_comma + 1:first_comma + 14] not in HOUR_PREFIXES:
                    continue
                body = line.rstrip(b"\r\n")
                sensor, stamp, rate, occupancy, *_ = body.decode("ascii").split(",")
                key = (int(sensor), stamp)
                if key in expected:
                    raise ValueError(f"Unexpected duplicate source key {key}")
                kind = FAULTS.get(stamp[11:16]) if key[0] == SENSOR else None
                if kind == "numeric_zero":
                    body = change_field(change_field(body, 2, b"0"), 3, b"0")
                    rate, occupancy = "0", "0"
                expected[key] = (int(rate), int(occupancy))
                if kind:
                    attempts, received = simulate(listener, kind, body)
                    cases[key] = {"case": kind, "sensor_id": key[0], "entry_date": stamp,
                                  "attempts": attempts, "expected": list(expected[key]),
                                  "landed": received is not None}
                    body = received
                if body is not None:
                    output.write(body + b"\n")
    if len(expected) != 53016 or {case["case"] for case in cases.values()} != set(FAULTS.values()):
        raise ValueError("Use the GO-MO three-hour CSV fixture with all selected sensor slots")
    wanted_attempts = {
        "numeric_zero": ["complete"],
        "disconnect_retry": ["truncated", "complete"],
        "disconnect_lost": ["truncated"],
        "empty_body": ["empty_body"],
        "corrupt_invalid_number": ["checksum_mismatch"],
        "corrupt_valid_number": ["checksum_mismatch"],
        "empty_measurement": ["truncated"],
    }
    for case in cases.values():
        if [step["status"] for step in case["attempts"]] != wanted_attempts[case["case"]]:
            raise AssertionError(f"Fault was not reproduced: {case}")
    save(evidence / "packets.json", list(cases.values()))
    return expected, cases


def classify(expected, observed):
    changes = {}
    for key, value in expected.items():
        if key not in observed:
            changes[key] = "missing_row"
        elif None in observed[key]:
            changes[key] = "missing_field"
        elif observed[key] != value:
            changes[key] = "value_changed"
    for key in observed.keys() - expected.keys():
        changes[key] = "unexpected_row"
    return changes


def require_complete(gate, differences):
    if differences:
        raise ValueError(f"{gate}: blocked {len(differences)} mismatches against the sender ledger")


def record_gate(evidence, name, expected, observed, cases, wanted, strict):
    issues = classify(expected, observed)
    expected_issues = {key: wanted[case["case"]] for key, case in cases.items()
                       if case["case"] in wanted}
    if issues != expected_issues:
        raise AssertionError(f"{name}: expected {expected_issues}, observed {dict(list(issues.items())[:12])}")
    for key in cases:
        if key not in issues:
            require_complete(name, classify({key: expected[key]}, {key: observed[key]}))
    try:
        require_complete(name, issues)
    except ValueError as error:
        decision = str(error)
    else:
        raise AssertionError(f"{name}: strict gate accepted a fault-injected batch")
    save(evidence / f"{name}.json", {
        "eligible_expected_rows": len(expected), "observed_rows": len(observed),
        "strict_decision": decision,
        "cases": [{"case": case["case"], "sensor_id": key[0], "entry_date": key[1],
                   "expected": expected[key], "observed": observed.get(key),
                   "status": issues.get(key, "ok")} for key, case in cases.items()],
    })
    print(decision, flush=True)
    if strict:
        require_complete(name, issues)


def hive_observations(hive, table):
    rows = {}
    for line in hive(
        f"SELECT sensor_id, CAST(entry_date AS STRING), traffic_intensity, sensor_occupancy FROM {table};"
    ).splitlines():
        sensor, stamp, rate, occupancy = line.split("\t")
        key = (int(sensor), stamp)
        if key in rows:
            raise AssertionError(f"Duplicate Hive key {key}")
        rows[key] = tuple(None if cell in ("NULL", "") else int(cell) for cell in (rate, occupancy))
    return rows


def model_observations(predictor, values, origin, cases):
    import numpy as np

    start = origin - timedelta(minutes=15 * (predictor.history - 1))
    finite = np.isfinite(values).all(axis=-1)
    indices = {int(sensor): index for index, sensor in enumerate(predictor.sensor_ids)}
    if not all(sensor in indices for sensor, _ in cases):
        raise AssertionError("Selected sensor is absent from the checkpoint")
    observed = {}
    for row, column in zip(*np.nonzero(finite)):
        stamp = (start + timedelta(minutes=15 * int(row))).isoformat(sep=" ")
        key = (int(predictor.sensor_ids[column]), stamp)
        observed[key] = tuple(int(value) for value in values[row, column])
    return observed, start, indices


def check_late_retry(root, source, evidence):
    from M02 import ingest_traffic as m02

    if not re.fullmatch(r"/gomo/m10_checks/m10fault_[0-9a-f]{12}", root):
        raise ValueError("Expected an isolated GOMO-M10-03 test root")
    hour = "2022-01-01T01"
    raw_root = f"{root}/raw/traffic"
    published = f"{raw_root}/{m02.partition(hour)}/traffic-flume.csv"
    before = m02.read(published)
    prefix = b"1001,2022-01-01 01:30:00,"
    if any(line.startswith(prefix) for line in before.splitlines()):
        raise AssertionError("The missing record already exists in the published hour")
    with source.open("rb") as stream:
        packet = next(line.rstrip(b"\r\n") + b"\n" for line in stream if line.startswith(prefix))
    with TemporaryDirectory(prefix="gomo-late-retry-") as temp, patch.object(m02, "ROOT", raw_root):
        path = Path(temp) / "late.csv"
        path.write_bytes(before + packet)
        try:
            m02.plan([(hour, path, path.read_bytes().count(b"\n"))])
        except RuntimeError as error:
            if "Partition already contains different data" not in str(error):
                raise
            detail = str(error)
        else:
            raise AssertionError("M02 accepted a late change to a published hour")
    if m02.read(published) != before:
        raise AssertionError("The retry changed the published hour")
    save(evidence / "m02-late-retry.json", {"status": "rejected", "error": detail, "published_sha256": sha(before),
                                          "key": [SENSOR, "2022-01-01 01:30:00"]})
    print("PASS M02 rejected a late retry to a published hour", flush=True)


def cluster(evidence, expected, cases, gate):
    from case import dfs, hive, plan_clean, read, stage, verify, write
    from M02.ingest_traffic import split_hours
    from M09.common import digest
    from M10 import batch
    from M10.inference import Predictor
    import torch

    # Hand a partially transmitted row directly to M02 in a separate negative test.
    with TemporaryDirectory(prefix="gomo-truncated-") as temp:
        path = Path(temp)
        partial = path / "partial.csv"
        partial.write_bytes(b"1001,2022-01-01 01:30:00,\n")
        try:
            split_hours(partial, "2022-01-01T01", "2022-01-01T04", path, True)
        except ValueError as error:
            if "Wrong field count" not in str(error):
                raise
            save(evidence / "m02-truncated.json", {"status": "rejected", "error": str(error)})
        else:
            raise AssertionError("M02 accepted a truncated CSV row")

    tag = "m10fault_" + uuid4().hex[:12]
    root = f"/gomo/m10_checks/{tag}"
    snapshot = "sqoop_" + digest((ROOT / "data/traffic_sensors.csv").read_bytes())[:24]
    print(f"GOMO-M10-03 {root}", flush=True)
    raw = stage(evidence / "received.csv", root, evidence, True)
    sensor_dir = f"{root}/raw/sensors"
    dfs("-mkdir", "-p", sensor_dir)
    dfs("-cp", f"/gomo/raw/sensors/snapshot_id={snapshot}", sensor_dir)
    spec = {"traffic": raw, "snapshot": snapshot, "raw_db": f"{tag}_raw",
            "clean_db": f"{tag}_clean", "forecast_db": f"{tag}_forecast"}
    write(root, "input.json", spec)
    plan_clean(root, tag)
    hive(dfs("-cat", f"{root}/clean.hql").decode())
    verify(root, tag)
    clean = read(root, "_CLEAN_READY")
    save(evidence / "clean-ready.json", clean)
    db = hive_observations(hive, f"{spec['clean_db']}.traffic_enriched")
    record_gate(evidence, "hive-gate", expected, db, cases, {
        "disconnect_lost": "missing_row", "empty_body": "missing_row",
        "corrupt_invalid_number": "missing_field", "empty_measurement": "missing_field",
        "corrupt_valid_number": "value_changed",
    }, gate == "hive")

    torch.set_num_threads(1)
    original = Predictor.predict_at

    def inspect_model(predictor, values, origin):
        observed, start, indices = model_observations(predictor, values, origin, cases)
        eligible = {key: pair for key, pair in expected.items() if key[0] in indices}
        record_gate(evidence, "model-gate", eligible, observed, cases, {
            "disconnect_lost": "missing_row", "empty_body": "missing_row",
            "corrupt_invalid_number": "missing_row", "empty_measurement": "missing_row",
            "corrupt_valid_number": "value_changed",
        }, gate == "model")

        def capture_mask(model, arguments):
            normalized, mask = arguments[:2]
            masks = []
            for key, case in cases.items():
                offset = datetime.fromisoformat(key[1]) - start
                row, column = offset // timedelta(minutes=15), indices[key[0]]
                value = int(mask[0, row, column, 0].item())
                if value != int(key in observed):
                    raise AssertionError(f"Wrong mask passed to the model for {key}")
                if value == 0 and normalized[0, row, column].count_nonzero().item():
                    raise AssertionError(f"Missing slot was not padded at {key}")
                masks.append({"case": case["case"], "sensor_id": key[0], "entry_date": key[1],
                              "observed_mask": value})
            save(evidence / "model-mask.json", masks)

        with predictor.model.register_forward_pre_hook(capture_mask):
            return original(predictor, values, origin)

    with patch.object(Predictor, "predict_at", inspect_model):
        result = batch.run(f"{root}/_CLEAN_READY", ROOT / "model_du_bao/best_model.pt", f"{root}/forecast",
                           spec["forecast_db"], f"{root}/clean_catalog", "cpu")
    forecast = batch.verify_ready(result["ready"])
    if result["rows"] != 53268:
        raise AssertionError("Forecast did not publish all twelve horizons")
    save(evidence / "acceptance.json", {"status": "PASS", "hdfs_root": root, "forecast": result,
                                       "clean_rows": len(db), "model_observed_slots": forecast["observed_sensor_slots"]})
    print(f"PASS forecast published {result['rows']} rows with transport faults", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=DEFAULT_DATA if DEFAULT_DATA.is_file() else YEAR_DATA)
    parser.add_argument("--evidence", required=True, type=Path)
    parser.add_argument("--transport-only", action="store_true")
    parser.add_argument("--stop-at-gate", choices=["hive", "model"])
    parser.add_argument("--late-root", help="Test a late resend against a published GOMO-M10-03 Raw partition")
    args = parser.parse_args()
    args.evidence.mkdir(parents=True, exist_ok=False)
    if args.late_root:
        check_late_retry(args.late_root, args.source, args.evidence)
        return
    expected, cases = fixture(args.source, args.evidence)
    print(f"PASS TCP simulation: {len(cases)} scenarios", flush=True)
    if not args.transport_only:
        cluster(args.evidence, expected, cases, args.stop_at_gate)


if __name__ == "__main__":
    main()
