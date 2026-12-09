"""Load and verify a CPU Graph WaveNet package and its ordered scaler."""

import json
from pathlib import Path

import numpy as np
import torch

from M05.graph_wavenet import GraphWaveNetImputer
from M09.common import GAPS, GROUPS, METRICS, UPPER, VERSION, WINDOW, digest, encoded

FILES = ("checkpoint.pt", "scaler.json", "evaluation.json")
ARCHITECTURE = {"channels": 16, "embedding_dim": 8, "dilations": [1, 2, 4], "dropout": 0.05,
                "bidirectional": True}


def deterministic():
    torch.set_num_threads(1)
    torch.use_deterministic_algorithms(True)


def package(folder, manifest_version=None):
    manifest = json.loads((folder / "manifest.json").read_bytes())
    version = manifest.pop("model_version")
    sensors = manifest["sensor_ids"]
    if (manifest["schema_version"] != 1 or not VERSION.fullmatch(version) or digest(encoded(manifest)) != version
            or (manifest_version and version != manifest_version)
            or manifest["metrics"] != list(METRICS) or manifest["window"] != WINDOW
            or manifest["gap_lengths"] != list(GAPS) or manifest["max_simultaneous_sensors"] != max(GROUPS)
            or not sensors or sensors != sorted(set(sensors)) or any(type(i) is not int or i < 0 for i in sensors)
            or set(manifest["files"]) != set(FILES)):
        raise ValueError("Model manifest version, sensor ordering or policy mismatch")
    for name in FILES:
        if digest((folder / name).read_bytes()) != manifest["files"][name]:
            raise ValueError(f"Model package checksum mismatch: {name}")
    scaler = json.loads((folder / "scaler.json").read_bytes())
    if scaler["sensor_ids"] != sensors or scaler["metrics"] != list(METRICS):
        raise ValueError("Scaler sensor ordering or metrics differ from the checkpoint manifest")
    mean = np.asarray(scaler["mean"], dtype=np.float64)
    std = np.asarray(scaler["std"], dtype=np.float64)
    if (mean.shape != (len(METRICS), len(sensors)) or std.shape != mean.shape
            or not np.isfinite(mean).all() or not np.isfinite(std).all() or (std <= 0).any()):
        raise ValueError("Invalid scaler shape or values")
    manifest["model_version"] = version
    return manifest, mean[..., None], std[..., None]


def make_model(sensors, architecture):
    return GraphWaveNetImputer(num_sensors=len(sensors), num_metrics=len(METRICS), **architecture)


def load_weights(folder: Path, manifest):
    if manifest["torch"] != str(torch.__version__):
        raise ValueError("The CPU PyTorch runtime differs from the trained model package")
    deterministic()
    model = make_model(manifest["sensor_ids"], manifest["architecture"])
    model.load_state_dict(torch.load(folder / "checkpoint.pt", map_location="cpu", weights_only=True), strict=True)
    return model.eval()


def normalized(values, mask, mean, std):
    return np.where(mask, (values - mean) / std, 0).astype(np.float32)


def original_units(values, mean, std):
    limits = np.asarray(UPPER, dtype=np.float64).reshape(-1, 1, 1)
    return np.clip(values * std + mean, 0, limits)
