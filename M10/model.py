"""SparseGWN-STID architecture and time features from the GO-MO forecast notebook."""

from dataclasses import asdict, dataclass
from typing import Optional, Tuple

import numpy as np
import torch
import torch.nn as nn
import torch.nn.functional as F


@dataclass
class ModelConfig:
    seq_len: int = 12       # 3 hours lookback (12 x 15-min)
    horizon: int = 12       # 3 hours forecast (+15m .. +180m)
    num_targets: int = 2    # [traffic_intensity, sensor_occupancy]

    # Dynamic input features per node & step:
    # 2 normalized targets + 1 obs_mask + 2 tod(sin,cos) + 2 dow(sin,cos) + 2 doy(sin,cos) = 9
    in_dim: int = 9
    static_in_dim: int = 11  # [3 element_type one-hot, utm_x, utm_y, lanes, max_speed, 4 train stats]

    node_emb_dim: int = 32
    static_emb_dim: int = 16
    residual_channels: int = 48
    dilation_channels: int = 48
    skip_channels: int = 96
    end_channels: int = 128

    num_blocks: int = 4     # 4 blocks x (dilation 1, 2) = 8 layers, receptive field = 13 steps
    diffusion_steps: int = 1  # 1-hop fwd/bwd per block (4 hops total + 2-hop at final step)
    adaptive_rank: int = 32   # O(N*R) linear adaptive spatial attention rank
    dropout: float = 0.15
    node_id_dropout: float = 0.10  # Teaches fallback to static metadata for unseen sensors

    def to_dict(self) -> dict:
        return asdict(self)


class _CachedCSRMatmul(torch.autograd.Function):
    """
    Zero-overhead sparse CSR matrix multiplication using pre-transposed CSR matrices.
    Eliminates runtime COO->CSR conversions during both forward and backward passes.
    """

    @staticmethod
    def forward(
        ctx, x_2d: torch.Tensor, adj_csr: torch.Tensor, adj_t_csr: torch.Tensor
    ) -> torch.Tensor:
        ctx.adj_t_csr = adj_t_csr
        return torch.sparse.mm(adj_csr, x_2d)

    @staticmethod
    def backward(ctx, grad_out: torch.Tensor):
        return torch.sparse.mm(ctx.adj_t_csr, grad_out), None, None


def _sparse_graph_mm(
    adj_csr: torch.Tensor, adj_t_csr: torch.Tensor, x: torch.Tensor
) -> torch.Tensor:
    """
    Fast CSR SpMM across batch & time without materializing [E, B*C*T].
    :param adj_csr: Pre-cached float32 CSR tensor of shape [N, N]
    :param adj_t_csr: Pre-transposed float32 CSR tensor of shape [N, N]
    :param x: Dense feature tensor of shape [B, C, N, T]
    :return: Propagated tensor of shape [B, C, N, T]
    """
    b, c, n, t = x.shape
    orig_dtype = x.dtype
    x_2d = x.permute(2, 0, 1, 3).reshape(n, b * c * t)

    with torch.amp.autocast(device_type=x.device.type, enabled=False):
        out_2d = _CachedCSRMatmul.apply(x_2d.float(), adj_csr, adj_t_csr)

    return out_2d.to(orig_dtype).reshape(n, b, c, t).permute(1, 2, 0, 3).contiguous()


def _linear_adaptive_mm(
    phi1: torch.Tensor, phi2: torch.Tensor, inv_deg: torch.Tensor, x: torch.Tensor
) -> torch.Tensor:
    """
    O(N * R) Low-Rank Linear Spatial Attention (BigST-style):
      A_adp X = D^{-1} * Phi1 * (Phi2^T * X)
    Runs natively on L4/A100 Tensor Cores (bf16), avoiding O(N^2) dense logits
    and slow sparse COO value gradients (`SparseAddmmBackward0`).
    """
    b, c, n, t = x.shape
    x_2d = x.permute(2, 0, 1, 3).reshape(n, b * c * t)
    p1 = phi1.to(x.dtype)
    p2 = phi2.to(x.dtype)
    d_inv = inv_deg.to(x.dtype)

    kv = p2.t() @ x_2d            # [R, B*C*T]
    out_2d = (p1 @ kv) * d_inv    # [N, B*C*T]
    return out_2d.reshape(n, b, c, t).permute(1, 2, 0, 3).contiguous()


class SparseDiffusionGraphConv(nn.Module):
    """
    Bidirectional K-hop sparse CSR route diffusion + O(N*R) linear adaptive spatial mixing.
    """

    def __init__(self, channels: int, diffusion_steps: int = 1, dropout: float = 0.15):
        super().__init__()
        self.diffusion_steps = diffusion_steps
        num_matrices = 1 + 2 * diffusion_steps + 1  # self + K*fwd + K*bwd + 1*linear_adaptive
        self.mlp = nn.Conv2d(num_matrices * channels, channels, kernel_size=(1, 1))
        self.dropout = nn.Dropout(dropout)

    def forward(
        self,
        x: torch.Tensor,
        adj_fwd: Tuple[torch.Tensor, torch.Tensor],
        adj_bwd: Tuple[torch.Tensor, torch.Tensor],
        phi1: torch.Tensor,
        phi2: torch.Tensor,
        inv_deg: torch.Tensor,
    ) -> torch.Tensor:
        out = [x]

        h_fwd = x
        for _ in range(self.diffusion_steps):
            h_fwd = _sparse_graph_mm(adj_fwd[0], adj_fwd[1], h_fwd)
            out.append(h_fwd)

        h_bwd = x
        for _ in range(self.diffusion_steps):
            h_bwd = _sparse_graph_mm(adj_bwd[0], adj_bwd[1], h_bwd)
            out.append(h_bwd)

        out.append(_linear_adaptive_mm(phi1, phi2, inv_deg, x))

        h = torch.cat(out, dim=1)
        h = self.mlp(h)
        return self.dropout(h)


class GatedTemporalLayer(nn.Module):
    """Causal Dilated Gated TCN layer (fast Tensor-Core 2D conv)."""

    def __init__(self, residual_channels: int, dilation_channels: int, dilation: int):
        super().__init__()
        self.filter_conv = nn.Conv2d(
            residual_channels, dilation_channels, kernel_size=(1, 2), dilation=(1, dilation)
        )
        self.gate_conv = nn.Conv2d(
            residual_channels, dilation_channels, kernel_size=(1, 2), dilation=(1, dilation)
        )
        self.proj = (
            nn.Conv2d(dilation_channels, residual_channels, kernel_size=(1, 1))
            if dilation_channels != residual_channels
            else nn.Identity()
        )
        self.norm = nn.GroupNorm(num_groups=4, num_channels=residual_channels)

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        z = torch.tanh(self.filter_conv(x)) * torch.sigmoid(self.gate_conv(x))
        z = self.proj(z)
        return self.norm(z + x[..., -z.size(-1) :])


class SparseGWNBlock(nn.Module):
    """
    2-layer Dilated Gated TCN (dilation=1, 2) followed by Spatial Graph Diffusion + Skip readout.
    Running spatial diffusion once per temporal block shrinks SpMM calls by ~5x on L4
    while preserving full multi-hop spatio-temporal receptive field.
    """

    def __init__(
        self,
        residual_channels: int,
        dilation_channels: int,
        skip_channels: int,
        diffusion_steps: int,
        dropout: float,
    ):
        super().__init__()
        self.tcn1 = GatedTemporalLayer(residual_channels, dilation_channels, dilation=1)
        self.tcn2 = GatedTemporalLayer(residual_channels, dilation_channels, dilation=2)
        self.gconv = SparseDiffusionGraphConv(
            residual_channels, diffusion_steps=diffusion_steps, dropout=dropout
        )
        self.skip_conv = nn.Conv2d(residual_channels, skip_channels, kernel_size=(1, 1))
        self.norm = nn.GroupNorm(num_groups=4, num_channels=residual_channels)

    def forward(
        self,
        x: torch.Tensor,
        adj_fwd: Tuple[torch.Tensor, torch.Tensor],
        adj_bwd: Tuple[torch.Tensor, torch.Tensor],
        phi1: torch.Tensor,
        phi2: torch.Tensor,
        inv_deg: torch.Tensor,
    ) -> Tuple[torch.Tensor, torch.Tensor]:
        h = self.tcn1(x)
        h = self.tcn2(h)
        g = self.gconv(h, adj_fwd, adj_bwd, phi1, phi2, inv_deg)
        h_next = self.norm(h + g)
        skip = self.skip_conv(h_next[..., -1:])  # [B, C_skip, N, 1]
        return h_next, skip


class SparseGWN_STID(nn.Module):
    """
    Sparse Graph WaveNet (CSR + O(N*R) Linear Adaptive Attention) fused with STID & Static Metadata
    for large-scale dual-target traffic forecasting ([traffic_intensity, sensor_occupancy]).
    """

    def __init__(
        self,
        num_nodes: int,
        cfg: ModelConfig,
        fwd_edge_index: torch.Tensor,
        fwd_edge_weight: torch.Tensor,
        bwd_edge_index: torch.Tensor,
        bwd_edge_weight: torch.Tensor,
    ):
        super().__init__()
        self.num_nodes = num_nodes
        self.cfg = cfg

        self.register_buffer("fwd_edge_index", fwd_edge_index.long())
        self.register_buffer("fwd_edge_weight", fwd_edge_weight.float())
        self.register_buffer("bwd_edge_index", bwd_edge_index.long())
        self.register_buffer("bwd_edge_weight", bwd_edge_weight.float())
        self._cached_device: Optional[torch.device] = None
        self._adj_fwd_pair: Optional[Tuple[torch.Tensor, torch.Tensor]] = None
        self._adj_bwd_pair: Optional[Tuple[torch.Tensor, torch.Tensor]] = None

        # 1) Sensor Identity: Learnable Node Embedding + Static Metadata MLP
        self.node_emb = nn.Parameter(torch.randn(num_nodes, cfg.node_emb_dim) * 0.02)
        self.static_mlp = nn.Sequential(
            nn.Linear(cfg.static_in_dim, cfg.static_emb_dim * 2),
            nn.GELU(),
            nn.Linear(cfg.static_emb_dim * 2, cfg.static_emb_dim),
        )
        identity_dim = cfg.node_emb_dim + cfg.static_emb_dim

        # Low-Rank Linear Adaptive Spatial Embeddings
        self.adp_e1 = nn.Parameter(torch.randn(num_nodes, cfg.adaptive_rank) * 0.1)
        self.adp_e2 = nn.Parameter(torch.randn(num_nodes, cfg.adaptive_rank) * 0.1)

        # 2) Input Stem
        dyn_in_dim = cfg.num_targets + 1
        self.dyn_stem = nn.Conv2d(dyn_in_dim, cfg.residual_channels, kernel_size=(1, 1))
        self.time_stem = nn.Linear(6, cfg.residual_channels)
        self.id_stem = nn.Linear(identity_dim, cfg.residual_channels)

        # 3) 4 Spatio-Temporal Blocks (8 Gated TCN layers; 2-hop diffusion at final T=1 block)
        self.blocks = nn.ModuleList()
        for b_idx in range(cfg.num_blocks):
            d_steps = max(cfg.diffusion_steps, 2) if b_idx == cfg.num_blocks - 1 else cfg.diffusion_steps
            self.blocks.append(
                SparseGWNBlock(
                    residual_channels=cfg.residual_channels,
                    dilation_channels=cfg.dilation_channels,
                    skip_channels=cfg.skip_channels,
                    diffusion_steps=d_steps,
                    dropout=cfg.dropout,
                )
            )

        # 4) STID Readout Head + Direct Linear Autoregressive Shortcut
        self.anchor_time_mlp = nn.Sequential(
            nn.Linear(6, cfg.static_emb_dim),
            nn.GELU(),
        )
        readout_in_dim = cfg.skip_channels + identity_dim + cfg.static_emb_dim
        self.readout = nn.Sequential(
            nn.ReLU(),
            nn.Conv2d(readout_in_dim, cfg.end_channels, kernel_size=(1, 1)),
            nn.GELU(),
            nn.Dropout(cfg.dropout),
            nn.Conv2d(cfg.end_channels, cfg.horizon * cfg.num_targets, kernel_size=(1, 1)),
        )
        self.ar_skip = nn.Linear(cfg.seq_len * (cfg.num_targets + 1), cfg.horizon * cfg.num_targets)

    def _get_physical_sparse_adjs(
        self,
    ) -> Tuple[Tuple[torch.Tensor, torch.Tensor], Tuple[torch.Tensor, torch.Tensor]]:
        dev = self.fwd_edge_index.device
        if self._adj_fwd_pair is None or self._cached_device != dev:
            n = self.num_nodes
            fwd_coo = torch.sparse_coo_tensor(
                self.fwd_edge_index, self.fwd_edge_weight, size=(n, n), check_invariants=False
            ).coalesce()
            bwd_coo = torch.sparse_coo_tensor(
                self.bwd_edge_index, self.bwd_edge_weight, size=(n, n), check_invariants=False
            ).coalesce()
            self._adj_fwd_pair = (
                fwd_coo.to_sparse_csr(),
                fwd_coo.t().coalesce().to_sparse_csr(),
            )
            self._adj_bwd_pair = (
                bwd_coo.to_sparse_csr(),
                bwd_coo.t().coalesce().to_sparse_csr(),
            )
            self._cached_device = dev
        return self._adj_fwd_pair, self._adj_bwd_pair

    def _get_adaptive_factors(self) -> Tuple[torch.Tensor, torch.Tensor, torch.Tensor]:
        """Compute O(N*R) positive adaptive factors once per forward pass."""
        phi1 = F.relu(self.adp_e1) + 1e-4  # [N, R]
        phi2 = F.relu(self.adp_e2) + 1e-4  # [N, R]
        deg = phi1 @ phi2.sum(dim=0, keepdim=True).t()  # [N, 1]
        inv_deg = 1.0 / torch.clamp(deg, min=1e-6)
        return phi1, phi2, inv_deg

    def forward(
        self,
        x_norm: torch.Tensor,
        x_obs: torch.Tensor,
        t_feat: torch.Tensor,
        static_features: torch.Tensor,
    ) -> torch.Tensor:
        b, seq_len, n, _ = x_norm.shape

        node_id_vec = self.node_emb
        if self.training and self.cfg.node_id_dropout > 0.0:
            keep = (
                torch.rand((n, 1), device=node_id_vec.device) >= self.cfg.node_id_dropout
            ).to(node_id_vec.dtype)
            node_id_vec = node_id_vec * keep / (1.0 - self.cfg.node_id_dropout)

        static_vec = self.static_mlp(static_features)
        sensor_identity = torch.cat([node_id_vec, static_vec], dim=-1)

        dyn_in = torch.cat([x_norm, x_obs], dim=-1)
        h = self.dyn_stem(dyn_in.permute(0, 3, 2, 1))
        t_proj = self.time_stem(t_feat).permute(0, 2, 1).unsqueeze(2)
        id_proj = self.id_stem(sensor_identity).t().unsqueeze(0).unsqueeze(-1)
        h = h + t_proj + id_proj

        target_rf = 1 + self.cfg.num_blocks * (1 + 2)
        if seq_len < target_rf:
            h = F.pad(h, (target_rf - seq_len, 0))
        elif seq_len > target_rf:
            h = h[..., -target_rf:]

        adj_fwd, adj_bwd = self._get_physical_sparse_adjs()
        phi1, phi2, inv_deg = self._get_adaptive_factors()

        skip_sum: Optional[torch.Tensor] = None
        for block in self.blocks:
            h, skip = block(h, adj_fwd, adj_bwd, phi1, phi2, inv_deg)
            skip_sum = skip if skip_sum is None else (skip_sum + skip)

        id_skip = sensor_identity.t().unsqueeze(0).unsqueeze(-1).expand(b, -1, n, 1)
        t_anchor = self.anchor_time_mlp(t_feat[:, -1, :]).unsqueeze(-1).unsqueeze(-1).expand(b, -1, n, 1)
        readout_in = torch.cat([skip_sum, id_skip, t_anchor], dim=1)

        out = self.readout(readout_in).squeeze(-1)
        out = out.reshape(b, self.cfg.horizon, self.cfg.num_targets, n).permute(0, 1, 3, 2)

        ar_in = dyn_in.permute(0, 2, 1, 3).reshape(b, n, seq_len * (self.cfg.num_targets + 1))
        ar_out = self.ar_skip(ar_in).reshape(b, n, self.cfg.horizon, self.cfg.num_targets).permute(0, 2, 1, 3)

        return out + ar_out


def compute_continuous_time_features(unix_seconds: np.ndarray) -> np.ndarray:
    """
    Compute 6 continuous cyclic temporal features from Unix timestamps (seconds):
      - sin/cos of Time-of-Day (supports arbitrary 5-10 min real-time inference triggers!)
      - sin/cos of Day-of-Week
      - sin/cos of Day-of-Year (captures Madrid summer August dip vs winter months)
    Returns array of shape [T, 6] in float32.
    """
    sec = unix_seconds.astype(np.float64)

    # Time of day in [0, 1)
    tod = (sec % 86400.0) / 86400.0
    # 1970-01-01 was a Thursday (dayofweek = 3 where Monday = 0)
    days_since_epoch = sec / 86400.0
    dow = ((days_since_epoch + 3.0) % 7.0) / 7.0
    # Continuous annual cycle (365.2425 days)
    doy = (days_since_epoch % 365.2425) / 365.2425

    two_pi = 2.0 * np.pi
    feats = np.stack(
        [
            np.sin(two_pi * tod),
            np.cos(two_pi * tod),
            np.sin(two_pi * dow),
            np.cos(two_pi * dow),
            np.sin(two_pi * doy),
            np.cos(two_pi * doy),
        ],
        axis=-1,
    )
    return feats.astype(np.float32)
