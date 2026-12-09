import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import numpy as np

from M09.batch import plan_windows, read_orc
from M09.common import GAPS, GROUPS, METRICS, SLOT, WINDOW, digest, encoded, labels, quality, slot
from M09.model import ARCHITECTURE, FILES, package
from M09.prepare import eligibility


class RecoveryTests(unittest.TestCase):
    def test_zero_is_observed_and_bits_are_independent(self):
        self.assertEqual(quality(0, 0, "N", "010"), "observed")
        self.assertEqual(quality(1, 0, "N", "010"), "gomo_interpolated")
        self.assertEqual(quality(1, 0, "N", "001"), "observed")
        self.assertEqual(quality(1, 101, "N", "0"), "out_of_range")
        self.assertEqual(quality(0, 0, None, "0"), "source_quality_unknown")

    def test_hive_readback_preserves_keys_across_jdbc_timestamp_format(self):
        row = "10\t2024-07-08 21:30:00.0\ttraffic_intensity\t400.5\trecovered\tabsent_row\tclean\tmodel\trecovery"
        with patch("M09.batch.hive", return_value=row):
            self.assertEqual(read_orc("gomo_recovered.recovered_data"),
                             [(10, "2024-07-08 21:30:00", "traffic_intensity", "400.500000",
                               "recovered", "absent_row", "clean", "model", "recovery")])

    def test_capability_evidence_schedule_and_madrid_clock(self):
        actual = ("supported", "observation", "2024-07-08 10:00:00")
        clock = ("supported", "effective_metadata", "")
        self.assertEqual(eligibility(slot("2024-07-08 09:45:00"), actual, []), "before_capability_evidence")
        self.assertEqual(eligibility(slot("2024-07-08 10:00:00"), actual, []), "expected")
        self.assertEqual(eligibility(slot("2024-07-08 10:00:00"), ("unsupported", "", ""), []), "unsupported")
        for ambiguous in ("2024-03-31 02:00:00", "2024-10-27 02:15:00"):
            self.assertEqual(eligibility(slot(ambiguous), clock, []), "madrid_clock_transition")
        schedule = [(None, None, {"windows": [{"weekday": 1, "start": "10:00", "end": "11:00"}]})]
        self.assertEqual(eligibility(slot("2024-07-08 11:00:00"), actual, schedule), "outside_operating_schedule")

    def test_plan_respects_target_anchors_gaps_and_simultaneous_sensor_limit(self):
        start = slot("2024-07-08 08:00:00")
        dates = list(labels(start, start + 16*SLOT))
        hours = {dt.replace(minute=0) for dt in dates}
        reasons = np.full((2, 6, 16), "observed", dtype="<U40")
        reasons[0, 0, 3:7] = "missing_value"
        reasons[0, 1, 6:11] = "absent_row"
        reasons[0, 2:, 8] = "absent_row"
        reasons[1, 0, 11] = "unknown_capability"
        reasons[1, 0, -1] = "missing_value"
        observed = reasons == "observed"
        rows = plan_windows(dates, hours, observed, reasons, dates[4], dates[12])
        self.assertEqual(dict(rows), {0: [(0, 0, 4), (0, 0, 5), (0, 0, 6)]})
        self.assertFalse(plan_windows(dates, hours-{dates[4]}, observed, reasons, dates[4], dates[12]))

    def test_checked_model_manifest_rejects_wrong_scaler_order_and_checksum(self):
        with TemporaryDirectory() as temporary:
            directory = Path(temporary)
            for name in ("checkpoint.pt", "evaluation.json"):
                (directory / name).write_bytes(b"fixture")

            def write_scaler(order):
                scale = dict(sensor_ids=order, metrics=METRICS, mean=[[1, 2], [1, 2]], std=[[1, 1], [1, 1]])
                (directory / "scaler.json").write_bytes(encoded(scale))
                manifest = dict(schema_version=1, sensor_ids=[10, 20], metrics=METRICS, window=WINDOW,
                                gap_lengths=GAPS, max_simultaneous_sensors=max(GROUPS), architecture=ARCHITECTURE,
                                files={name: digest((directory / name).read_bytes()) for name in FILES})
                manifest["model_version"] = digest(encoded(manifest))
                (directory / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

            write_scaler([20, 10])
            with self.assertRaisesRegex(ValueError, "ordering"):
                package(directory)
            write_scaler([10, 20])
            self.assertEqual(package(directory)[0]["sensor_ids"], [10, 20])
            (directory / "checkpoint.pt").write_bytes(b"changed")
            with self.assertRaisesRegex(ValueError, "checksum"):
                package(directory)


if __name__ == "__main__":
    unittest.main()
