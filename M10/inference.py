"""Load the notebook checkpoint and perform SparseGWN-STID inference."""

from dataclasses import dataclass
from io import BytesIO
from pathlib import Path

import numpy as np
import torch

from M09.common import SLOT, digest
from M10.model import ModelConfig, SparseGWN_STID, compute_continuous_time_features


MODEL_FORMAT = "sparsegwn-stid-v1"
DEFAULT_CHECKPOINT = Path(__file__).resolve().parents[1] / "model_du_bao" / "best_model.pt"


@dataclass
class Predictor:
    model: SparseGWN_STID
    sensor_ids: np.ndarray
    static: torch.Tensor
    mean: np.ndarray
    std: np.ndarray
    version: str

    @classmethod
    def load(cls, checkpoint: Path, device: str):
        return cls.from_bytes(checkpoint.read_bytes(), device)

    @classmethod
    def from_bytes(cls, content: bytes, device: str):
        if device == "cuda" and not torch.cuda.is_available():
            raise ValueError("CUDA was requested but PyTorch cannot use a GPU")
        # The supplied checkpoint stores numeric NumPy arrays besides the weight tensors.
        # Keep pickle restricted to PyTorch weights and the specific NumPy types it uses.
        allowed = [np.ndarray, np.dtype, np._core.multiarray._reconstruct,
                   np.dtypes.Int32DType, np.dtypes.Int64DType, np.dtypes.Float32DType]
        with torch.serialization.safe_globals(allowed):
            bundle = torch.load(BytesIO(content), map_location="cpu", weights_only=True)
        cfg = ModelConfig(**bundle["model_config"])
        ids = np.asarray(bundle["sensor_ids"])
        if (cfg.num_targets != 2 or not 1 <= cfg.seq_len <= 96 or not 1 <= cfg.horizon <= 96
                or ids.ndim != 1 or ids.size == 0 or ids.dtype.kind not in "iu"
                or np.any(ids < 0) or np.any(ids > np.iinfo(np.int32).max)
                or len(np.unique(ids)) != ids.size):
            raise ValueError("Checkpoint has an invalid forecast configuration or sensor axis")
        static, mean, std = (np.asarray(bundle[key], dtype=np.float32)
                             for key in ("static_features", "per_sensor_mean", "per_sensor_std"))
        if (static.shape != (ids.size, cfg.static_in_dim) or mean.shape != (ids.size, 2)
                or std.shape != mean.shape or not all(np.isfinite(array).all() for array in (static, mean, std))
                or (std <= 0).any()):
            raise ValueError("Checkpoint has invalid per-sensor features or scaling")
        state = bundle["model_state_dict"]
        model = SparseGWN_STID(ids.size, cfg, state["fwd_edge_index"], state["fwd_edge_weight"],
                               state["bwd_edge_index"], state["bwd_edge_weight"])
        model.load_state_dict(state, strict=True)
        return cls(model.to(device).eval(), ids.astype(np.int32),
                   torch.from_numpy(static).to(device), mean, std, digest(content))

    @property
    def history(self):
        return self.model.cfg.seq_len

    @property
    def horizon(self):
        return self.model.cfg.horizon

    @torch.no_grad()
    def predict_at(self, values, origin):
        if values.shape != (self.history, self.sensor_ids.size, 2):
            raise ValueError("Input shape differs from the checkpoint window and sensor axis")
        mask = np.isfinite(values).all(axis=-1, keepdims=True)
        normalized = np.where(mask, (values - self.mean) / self.std, 0)
        timestamps = np.array(
            [origin - (self.history - 1 - step) * SLOT for step in range(self.history)],
            dtype="datetime64[s]",
        ).astype(np.int64)
        device = self.static.device
        times = torch.from_numpy(compute_continuous_time_features(timestamps)).unsqueeze(0).to(device)
        normalized = torch.from_numpy(normalized).unsqueeze(0).to(device)
        observed = torch.from_numpy(mask.astype(np.float32)).unsqueeze(0).to(device)
        pred = self.model(normalized, observed, times, self.static)[0].cpu().numpy()
        expected = (self.horizon, self.sensor_ids.size, 2)
        if pred.shape != expected:
            raise ValueError(f"Prediction shape differs from checkpoint: {pred.shape} vs {expected}")
        raw = pred * self.std + self.mean
        if not np.isfinite(raw).all():
            raise ValueError("Model produced a nonfinite prediction")
        raw[:, :, 0] = np.maximum(raw[:, :, 0], 0)
        raw[:, :, 1] = np.clip(raw[:, :, 1], 0, 100)
        return raw
