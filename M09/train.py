"""Train GO-MO Graph WaveNet and evaluate split-separated synthetic holdouts."""

import argparse
from collections import defaultdict
import csv
import io
import json
from pathlib import Path

import numpy as np
import torch

from M09.common import GAPS, GROUPS, METRICS, WINDOW, digest, encoded, irregular, labels, quality, slot
from M09.model import ARCHITECTURE, FILES, deterministic, make_model, normalized, original_units, package

ROOT = Path(__file__).resolve().parents[1]
PHASES = ("train", "validation", "test")


def history(folder):
    dataset = (folder / "dataset.json").read_bytes()
    source = json.loads(dataset)
    split_spec = json.loads((ROOT / "M01/splits.json").read_bytes())
    sensors = source["sensor_ids"]
    if sensors != sorted(set(sensors)) or len(sensors) < max(GROUPS) or source["schema_version"] != 1:
        raise ValueError("Invalid sample sensor order or schema")
    index = {sensor: i for i, sensor in enumerate(sensors)}
    locations = {}
    splits = {split: [] for split in PHASES}
    for spec in split_spec:
        split = spec["split"]
        for begin, end in source["ranges"][split]:
            if not spec["start"] <= begin < end <= spec["end_exclusive"]:
                raise ValueError(f"Sample range crosses its split boundary: {split} {begin} {end}")
            segments = [[]]
            for dt in labels(slot(begin), slot(end)):
                if irregular(dt):
                    if segments[-1]:
                        segments.append([])
                else:
                    segments[-1].append(dt)
            for dates in filter(None, segments):
                values = np.full((len(METRICS), len(sensors), len(dates)), np.nan)
                for i, dt in enumerate(dates):
                    if dt in locations:
                        raise ValueError(f"Overlapping sample ranges at {dt}")
                    locations[dt] = (values, i)
                splits[split].append((dates, values))
    seen = set()
    for entry in source["sources"]:
        raw = (folder / entry["file"]).read_bytes()
        if digest(raw) != entry["sha256"]:
            raise ValueError(f"Sample checksum differs: {entry['file']}")
        for row in csv.DictReader(io.StringIO(raw.decode("utf-8"))):
            sensor = int(row["sensor_id"])
            dt = slot(row["entry_date"])
            key = (sensor, dt)
            if key in seen or sensor not in index or (dt not in locations and not irregular(dt)):
                raise ValueError(f"Duplicate or out-of-sample row: {key}")
            seen.add(key)
            if dt not in locations:
                continue
            values, i = locations[dt]
            for metric, field in enumerate(METRICS):
                value = int(row[field]) if row[field] else None
                if quality(metric, value, row["read_error"] or None, row["is_interpolated"] or None) == "observed":
                    values[metric, index[sensor], i] = value
    return source, digest(dataset), splits


def scaler(train, sensors):
    values = np.concatenate([block for _, block in train], axis=-1)
    if (np.isfinite(values).sum(axis=-1) < WINDOW).any():
        raise ValueError("Each sensor and metric requires at least one window's worth of training observations")
    mean = np.nanmean(values, axis=-1)
    std = np.nanstd(values, axis=-1)
    std[std == 0] = 1
    data = dict(sensor_ids=sensors, metrics=list(METRICS), mean=mean.tolist(), std=std.tolist(),
                observed_counts=np.isfinite(values).sum(axis=-1).tolist())
    return mean[..., None], std[..., None], data


def holdouts(segments, rng, training=False):
    scenarios = [(gap, group) for gap in GAPS for group in GROUPS]
    cases = defaultdict(list)
    attempts = defaultdict(int)
    for dates, values in segments:
        for offset in range(0, len(dates)-WINDOW+1, WINDOW):
            window = values[..., offset:offset+WINDOW]
            observed = np.isfinite(window)
            selected = [scenarios[rng.integers(len(scenarios))]] if training else scenarios
            for scenario in selected:
                gap, group = scenario
                attempts[scenario] += 1
                for start in rng.permutation(np.arange(1, WINDOW-gap)):
                    end = start + gap
                    eligible = np.flatnonzero(observed[..., start-1:end+1].all(axis=(0, 2)))
                    if len(eligible) >= group:
                        break
                else:
                    continue
                sensors = rng.choice(eligible, size=group, replace=False)
                heldout = np.zeros_like(observed)
                heldout[:, sensors, start:end] = True
                cases[scenario].append((dates[offset:offset+WINDOW], window, observed, heldout))
    return cases, attempts


def predict(model, batch, mean, std):
    values = np.stack([case[1] for case in batch])
    observed = np.stack([case[2] for case in batch])
    holdout = np.stack([case[3] for case in batch])
    visible = observed & ~holdout
    inputs = torch.from_numpy(normalized(values, visible, mean, std))
    with torch.inference_mode():
        restored = original_units(model(inputs, torch.from_numpy(visible)).numpy(), mean, std)
    return restored


def evaluate(model, cases, attempts, mean, std):
    results = {}
    for gap, group in sorted(attempts):
        batch_cases = cases[(gap, group)]
        if not batch_cases:
            raise ValueError(f"Evaluation requires support for gap={gap}, simultaneous_sensors={group}")
        results[f"gap_{gap}_sensors_{group}"] = result = {
            "windows_attempted": attempts[(gap, group)], "windows_evaluated": len(batch_cases),
            "graph_wavenet": defaultdict(list), "linear": defaultdict(list),
        }
        for i in range(0, len(batch_cases), 16):
            batch = batch_cases[i:i+16]
            for (stamps, values, _, mask), predicted in zip(batch, predict(model, batch, mean, std), strict=True):
                linear = np.full_like(values, np.nan)
                for metric, sensor in zip(*np.where(mask.any(axis=-1)), strict=True):
                    targets = np.flatnonzero(mask[metric, sensor])
                    left, right = targets[0]-1, targets[-1]+1
                    linear[metric, sensor, targets] = np.interp(targets, (left, right), values[metric, sensor, [left, right]])
                for name, output in (("graph_wavenet", predicted), ("linear", linear)):
                    errors = output - values
                    masked_flow = np.where(mask[0], errors[0], 0).sum(axis=0) / 4
                    hours = defaultdict(float)
                    for t in np.flatnonzero(mask[0].any(axis=0)):
                        hours[stamps[t].replace(minute=0)] += masked_flow[t]
                    result[name]["hourly"].extend(hours.values())
                    for metric, field in enumerate(METRICS):
                        result[name][field].extend(errors[metric][mask[metric]])
        for name in ("graph_wavenet", "linear"):
            errors = result[name]
            result[name] = {}
            for metric in METRICS:
                values = np.asarray(errors[metric])
                finite = np.isfinite(values)
                result[name][metric] = dict(label_count=len(values), recovered_count=int(finite.sum()),
                                            recovery_rate=float(finite.mean()),
                                            mae=float(np.abs(values[finite]).mean()) if finite.any() else None)
            hourly = np.asarray(errors["hourly"])
            result[name]["hourly_flow"] = dict(hour_count=len(hourly),
                                              mae_vehicles=float(np.abs(hourly).mean()),
                                              bias_vehicles=float(hourly.mean()))
    return results


def train(folder, output, epochs, seed):
    deterministic()
    torch.manual_seed(seed)
    source, fingerprint, splits = history(folder)
    sensors = source["sensor_ids"]
    mean, std, scale = scaler(splits["train"], sensors)
    validator, va_attempts = holdouts(splits["validation"], np.random.default_rng(seed+1))
    model = make_model(sensors, ARCHITECTURE)
    optimizer = torch.optim.Adam(model.parameters(), lr=0.003)
    rng = np.random.default_rng(seed)
    best = None
    curve = []
    output.mkdir(parents=True, exist_ok=False)
    for epoch in range(1, epochs+1):
        model.train()
        groups, _ = holdouts(splits["train"], rng, training=True)
        cases = [item for items in groups.values() for item in items]
        order = rng.permutation(len(cases))
        if not len(order):
            raise ValueError("No training window can be masked")
        loss_total = 0.0
        batches = 0
        for i in range(0, len(cases), 16):
            batch = [cases[k] for k in order[i:i+16]]
            values, obs, hold = (np.stack([row[k] for row in batch]) for k in (1, 2, 3))
            optimizer.zero_grad()
            loss = model.reconstruction_loss(torch.from_numpy(normalized(values, obs, mean, std)),
                                             torch.from_numpy(obs), torch.from_numpy(hold))
            loss.backward()
            optimizer.step()
            loss_total += loss.item()
            batches += 1
        model.eval()
        scores = evaluate(model, validator, va_attempts, mean, std)
        # Scale aggregate validation errors by the training-only mean standard deviation.
        score = float(np.mean([entry["graph_wavenet"][field]["mae"] / std[i].mean()
                               for entry in scores.values() for i, field in enumerate(METRICS)]))
        curve.append(dict(epoch=epoch, train_normalized_mae=loss_total/batches, validation_score=score))
        print(json.dumps(curve[-1]), flush=True)
        if best is None or score < best[0]:
            best = score, epoch, scores
            torch.save(model.state_dict(), output / "checkpoint.pt")
    model.load_state_dict(torch.load(output / "checkpoint.pt", weights_only=True))
    tester, attempts = holdouts(splits["test"], np.random.default_rng(seed+2))
    report = dict(dataset_sha256=fingerprint, ranges=source["ranges"], original_csv_rows=source["sources"],
                  model_selection=curve, selected_epoch=best[1], validation=best[2],
                  test=evaluate(model, tester, attempts, mean, std))
    (output / "evaluation.json").write_bytes(encoded(report))
    (output / "scaler.json").write_bytes(encoded(scale))
    manifest = dict(schema_version=1, sensor_ids=sensors, metrics=list(METRICS), window=WINDOW,
                    gap_lengths=list(GAPS), max_simultaneous_sensors=max(GROUPS), architecture=ARCHITECTURE,
                    seed=seed, training_dataset_sha256=fingerprint, training_ranges=source["ranges"]["train"],
                    catalog_sha256=source["catalog_sha256"], sensor_source_sha256=source["sensor_source_sha256"],
                    torch=str(torch.__version__), files={name: digest((output / name).read_bytes()) for name in FILES})
    manifest["model_version"] = digest(encoded(manifest))
    (output / "manifest.json").write_bytes(encoded(manifest))
    package(output, manifest["model_version"])
    print("MODEL", manifest["model_version"], flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--epochs", type=int, default=6)
    parser.add_argument("--seed", type=int, default=87)
    args = parser.parse_args()
    if args.epochs < 1:
        parser.error("--epochs must be positive")
    train(args.dataset, args.output, args.epochs, args.seed)


if __name__ == "__main__":
    main()
