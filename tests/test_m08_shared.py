"""Regression tests for shared analytics reconciliation and publication recovery."""
from copy import deepcopy
from decimal import Decimal
import json
import unittest
from unittest.mock import patch

from M08 import analytics
from M08.shared_checks import observations, verify_pig
from M09.common import digest, encoded


class M08SharedTests(unittest.TestCase):
    def test_only_approved_model_values_can_replace_input(self):
        stamp = "2024-07-08 21:00:00"
        baseline = ["0", "80", "30", "N", "010", "true", "snapshot", "NULL", "NULL", "NULL", "NULL", "50"]
        recovered = (10, stamp, "sensor_occupancy", "75.000000", "recovered",
                     "gomo_interpolated", "clean", "model", "release")
        document = dict(date_madrid="2024-07-08", included_hours="21", sensor_snapshot_id="snapshot",
                        rows_by_hour={"21": 1})
        release = dict(target_start=stamp, target_end="2024-07-08 22:00:00", model_version="model",
                       recovery_id="release", rows_sha256=digest(encoded([recovered])), rows=1)
        inputs = {
            "c21": [["10", stamp, *baseline]],
            "input": [["10", stamp, *baseline, "0", "75", "30", "original", "model_recovered", "original",
                       "clean", "NULL", "gomo_interpolated", "21"]],
            "recovered": [[str(value) for value in recovered]],
        }
        clean = {"21": {"rows": 1, "clean_version": "clean"}}
        correct = observations(inputs, document, clean, release)
        self.assertEqual(correct["10", stamp][0], (0, 75, 30))

        changed = deepcopy(inputs)
        changed["input"][0][14] = "1"
        with self.assertRaisesRegex(ValueError, "Shared value or origin differs"):
            observations(changed, document, clean, release)

    def test_pig_sensor_groups_fail_when_scope_totals_differ(self):
        stamp = "2024-07-08 21:00:00"
        baseline = ["0", "80", "30", "N", "100", "true", "snapshot", "NULL", "NULL", "NULL", "NULL", "60"]
        data = {("10", stamp): ((Decimal(0), Decimal(80), Decimal(30)),
                               ("source_interpolated", "original", "original"), baseline)}
        outputs = {
            "traffic_variation": [["10", stamp, "0", "", "", "", "source_interpolated", "", "N", "100"]],
            "traffic_levels": [["10", stamp, "80", "HIGH", "30", "60", "SIGNAL", "original", "original", "N", "100"]],
            "sensor_groups": [["10", "1", "1", "1", "1", "1"]],
            "anomalies": [], "congestion": [],
        }
        verify_pig(outputs, data)
        outputs["sensor_groups"][0][1] = "2"
        with self.assertRaisesRegex(ValueError, "Pig sensor groups differ"):
            verify_pig(outputs, data)

    def test_retry_rejects_changed_branches_and_checkpoint(self):
        version = "f"*64
        work, target = "/gomo/input", "/gomo/archive"
        manifest = {"orc_location": work+"/analytics_input/data"}
        for tampered in (False, True):
            with self.subTest(tampered=tampered):
                saved = {"identity": {"version": version, "target": target, "sources": {"old": []}, "inputs": {}},
                         "verified": {}}
                wrapper = {"data": saved, "sha256": digest(encoded(saved)) if not tampered else "wrong"}
                with (patch.object(analytics, "read_input", return_value=(manifest, version)),
                      patch.object(analytics, "input_references", return_value=({}, None, None, {})),
                      patch.object(analytics.hive_branch, "locations", return_value={}),
                      patch.object(analytics, "snapshot_outputs", return_value={"changed": []}),
                      patch.object(analytics, "exists", return_value=True),
                      patch.object(analytics, "dfs", return_value=json.dumps(wrapper).encode()),
                      patch.object(analytics, "checked_outputs") as checks):
                    with self.assertRaisesRegex(ValueError, "checkpoint checksum differs" if tampered else "branch checksum changed"):
                        analytics.complete_archive(work, version, target, "none")
                    checks.assert_not_called()


if __name__ == "__main__":
    unittest.main()
