"""Check the GO-MO reconstruction shape, time alignment and mask semantics."""

import unittest
from unittest.mock import patch

import torch

from M05.graph_wavenet import GraphWaveNetImputer


class GraphWaveNetTests(unittest.TestCase):
    def test_reconstruction_preserves_time_at_each_window_length(self):
        model = GraphWaveNetImputer(3, channels=8, dilations=(1, 2, 4)).eval()
        with torch.no_grad():
            for steps in (1, 5, 16):
                with self.subTest(steps=steps):
                    values = torch.randn(2, 2, 3, steps)
                    visible = torch.ones_like(values, dtype=torch.bool)
                    visible[..., 0] = False
                    values[..., 0] = torch.nan
                    recovered = model(values, visible)
                    self.assertEqual(recovered.shape, (2, 2, 3, steps))
                    self.assertTrue(torch.isfinite(recovered).all())

    def test_backward_context_is_aligned_with_the_same_time(self):
        values = torch.linspace(0.0, 2.0, 20).reshape(1, 2, 2, 5)
        visible = torch.ones_like(values, dtype=torch.bool)
        changed = values.clone()
        changed[..., 3] += 12.0
        with torch.no_grad():
            for bidirectional in (False, True):
                with self.subTest(bidirectional=bidirectional):
                    torch.manual_seed(19)
                    model = GraphWaveNetImputer(
                        2, channels=8, dilations=(1, 2), bidirectional=bidirectional
                    ).eval()
                    original_step = model(values, visible)[..., 2]
                    new_step = model(changed, visible)[..., 2]
                    if bidirectional:
                        self.assertFalse(torch.allclose(original_step, new_step))
                    else:
                        torch.testing.assert_close(original_step, new_step)

    def test_held_out_zero_counts_and_unobserved_value_is_excluded(self):
        model = GraphWaveNetImputer(1, num_metrics=1, channels=4, dilations=(1,))
        values = torch.tensor([[[[0.0, float("nan"), 7.0]]]])
        observed = torch.tensor([[[[True, False, True]]]])
        holdout = torch.tensor([[[[True, True, False]]]])
        estimates = torch.tensor([[[[3.0, 100.0, 50.0]]]])

        with patch.object(model, "forward", return_value=estimates) as forward:
            loss = model.reconstruction_loss(values, observed, holdout)
        self.assertEqual(loss.item(), 3.0)
        torch.testing.assert_close(
            forward.call_args.args[1], torch.tensor([[[[False, False, True]]]])
        )

    def test_loss_backpropagates_to_output_head_and_adaptive_graph(self):
        torch.manual_seed(23)
        model = GraphWaveNetImputer(3, channels=8, dilations=(1, 2), dropout=0.0)
        values = torch.randn(2, 2, 3, 6)
        observed = torch.ones_like(values, dtype=torch.bool)
        holdout = torch.zeros_like(observed)
        holdout[..., 2:4] = True
        loss = model.reconstruction_loss(values, observed, holdout)
        loss.backward()
        for parameter in (model.output_head[-1].weight, model.source_embeddings):
            self.assertTrue(torch.isfinite(parameter.grad).all())
            self.assertGreater(parameter.grad.abs().sum().item(), 0.0)


if __name__ == "__main__":
    unittest.main()
