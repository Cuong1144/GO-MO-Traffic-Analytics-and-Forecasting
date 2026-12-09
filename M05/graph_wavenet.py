"""Reconstruct the observed time grid with adaptive Graph WaveNet layers."""

import torch
from torch import Tensor, nn
from torch.nn import functional as F


class _WaveNetBlock(nn.Module):
    """Apply time-aligned gating and two hops on the adaptive sensor graph."""

    def __init__(self, channels: int, dilation: int, dropout: float):
        super().__init__()
        kernel_size = 2
        self.left_padding = dilation * (kernel_size - 1)
        self.temporal = nn.Conv2d(
            channels, 2 * channels, (1, kernel_size), dilation=(1, dilation)
        )
        self.skip = nn.Conv2d(channels, channels, kernel_size=1)
        self.graph = nn.Conv2d(3 * channels, channels, kernel_size=1)
        self.dropout = nn.Dropout(dropout)
        # Normalize channels at each sensor and time independently.
        self.norm = nn.LayerNorm(channels)

    def forward(self, values: Tensor, adjacency: Tensor) -> tuple[Tensor, Tensor]:
        padded = F.pad(values, (self.left_padding, 0))
        signal, gate = self.temporal(padded).chunk(2, dim=1)
        gated = torch.tanh(signal) * torch.sigmoid(gate)
        skip = self.skip(gated)

        one_hop = torch.einsum("bcnt,nm->bcmt", gated, adjacency)
        two_hops = torch.einsum("bcnt,nm->bcmt", one_hop, adjacency)
        spatial = self.graph(torch.cat((gated, one_hop, two_hops), dim=1))
        residual = values + self.dropout(spatial)
        return self.norm(residual.movedim(1, -1)).movedim(-1, 1), skip


class GraphWaveNetImputer(nn.Module):
    """Reconstruct normalized values in [batch, metric, sensor, time] order.

    By default the model reconstructs flow and occupancy. The sensor axis
    follows the training order. Compute per-sensor scalers with valid training
    observations and invert them before publishing a recovered measurement.
    """

    def __init__(
        self,
        num_sensors: int,
        num_metrics: int = 2,
        *,
        channels: int = 32,
        embedding_dim: int = 10,
        dilations: tuple[int, ...] = (1, 2, 4, 8),
        dropout: float = 0.1,
        bidirectional: bool = True,
    ):
        super().__init__()
        if min(num_sensors, num_metrics, channels, embedding_dim) < 1:
            raise ValueError("Sensor, metric, channel and embedding counts must be positive")
        if not dilations or min(dilations) < 1:
            raise ValueError("At least one positive dilation is required")

        self.num_sensors = num_sensors
        self.num_metrics = num_metrics
        self.bidirectional = bidirectional
        self.source_embeddings = nn.Parameter(torch.randn(num_sensors, embedding_dim))
        self.target_embeddings = nn.Parameter(torch.randn(embedding_dim, num_sensors))
        self.start = nn.Conv2d(2 * num_metrics, channels, kernel_size=1)
        self.blocks = nn.ModuleList(
            _WaveNetBlock(channels, dilation, dropout) for dilation in dilations
        )
        head_channels = 2 * channels if bidirectional else channels
        self.output_head = nn.Sequential(
            nn.ReLU(),
            nn.Conv2d(head_channels, channels, kernel_size=1),
            nn.ReLU(),
            nn.Conv2d(channels, num_metrics, kernel_size=1),
        )

    def _check_inputs(self, values: Tensor, mask: Tensor) -> None:
        if (
            values.ndim != 4
            or values.shape[1:3] != (self.num_metrics, self.num_sensors)
            or values.shape[0] < 1
            or values.shape[3] < 1
            or not values.is_floating_point()
        ):
            raise ValueError("Values must be a nonempty floating tensor [B, K, N, T]")
        if mask.shape != values.shape or mask.dtype != torch.bool or mask.device != values.device:
            raise ValueError("The mask must be boolean and match the tensor's shape and device")

    def _encode(self, inputs: Tensor, adjacency: Tensor) -> Tensor:
        values = self.start(inputs)
        skipped = torch.zeros_like(values)
        for block in self.blocks:
            values, skip = block(values, adjacency)
            skipped = skipped + skip
        return skipped

    def forward(self, values: Tensor, visible_mask: Tensor) -> Tensor:
        """Reconstruct every input time using only the supplied observations."""
        self._check_inputs(values, visible_mask)
        measurements = values.masked_fill(~visible_mask, 0.0)
        if not torch.isfinite(measurements).all():
            raise ValueError("Visible measurements must be finite")
        inputs = torch.cat((measurements, visible_mask.to(values.dtype)), dim=1)
        adjacency = (self.source_embeddings @ self.target_embeddings).relu().softmax(dim=1)
        features = self._encode(inputs, adjacency)
        if self.bidirectional:
            reversed_features = self._encode(inputs.flip(-1), adjacency).flip(-1)
            features = torch.cat((features, reversed_features), dim=1)
        return self.output_head(features)

    def reconstruction_loss(
        self, values: Tensor, observed_mask: Tensor, holdout_mask: Tensor
    ) -> Tensor:
        """Hide selected observations and compute MAE on their known labels."""
        self._check_inputs(values, observed_mask)
        self._check_inputs(values, holdout_mask)
        targets = observed_mask & holdout_mask
        labels = values[targets]
        if labels.numel() == 0:
            raise ValueError("The holdout mask must select at least one observed measurement")
        if not torch.isfinite(labels).all():
            raise ValueError("Held-out measurements must have finite labels")

        visible = observed_mask & ~targets
        recovered = self(values, visible)
        return F.l1_loss(recovered[targets], labels)
