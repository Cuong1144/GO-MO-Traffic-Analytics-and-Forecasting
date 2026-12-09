from datetime import datetime
import json
import unittest
from unittest.mock import patch

from M06 import shared
from M08.analytics import reconcile
from M09.common import digest, encoded
from M09.release import read_ready


class SharedAnalyticsTests(unittest.TestCase):
    def test_match_hourly_decimal_values_and_scope(self):
        manifest = {"date_madrid": "2024-07-08", "included_hours": "21", "rows_by_hour": {"21": 2}, "model_cells": 1}
        hive = []
        for hour in ("21", "DAY"):
            hive.extend([
                ["version", "2024-07-08", "21", hour, "traffic_intensity", "2", "1", "0", "1", "0", "100",
                 "320.123456", "80.123456", "80.030864", "20.030864", "25.0289"],
                ["version", "2024-07-08", "21", hour, "sensor_occupancy", "2", "1", "0", "0", "1", "50",
                 "NULL", "NULL", "NULL", "NULL", "NULL"],
                ["version", "2024-07-08", "21", hour, "avg_speed", "2", "0", "0", "0", "2", "0",
                 "NULL", "NULL", "NULL", "NULL", "NULL"],
            ])
        pig = [["21", "2024-07-08", "version", "2", "1", "0", "1", "0", "320.123456", "80.123456"]]
        self.assertEqual(reconcile(manifest, "version", hive, pig)["21"][:5], (2, 1, 0, 1, 0))
        pig[0][-1] = "80.123455"
        with self.assertRaisesRegex(ValueError, "Hourly Hive and Pig results differ"):
            reconcile(manifest, "version", hive, pig)

    def test_m09_missing_row_requires_approved_grid_evidence(self):
        stamp = "2024-07-08 21:30:00"
        version, model, release = "c"*64, "a"*64, "b"*64
        row = (1001, stamp, "traffic_intensity", "2.500000", "recovered", "absent_row", version, model, release)
        manifest = dict(model_version=model, recovery_id=release, rows=1, rows_sha256=digest(encoded([row])))
        start, end = datetime(2024, 7, 8, 21), datetime(2024, 7, 8, 22)
        with patch.object(shared, "hive", return_value="\t".join(map(str, row))) as read:
            with self.assertRaisesRegex(ValueError, "Unapproved recovered cell"):
                shared.recovery_values(manifest, {}, start, end, {"21": version}, "data")
            self.assertEqual(shared.recovery_values(manifest, {row[:3]: "absent_row"}, start, end, {"21": version}, "data"), 1)
            read.return_value += "\n" + read.return_value
            with self.assertRaisesRegex(ValueError, "Unapproved recovered cell"):
                shared.recovery_values(manifest, {row[:3]: "absent_row"}, start, end, {"21": version}, "data")

    def test_read_ready_detects_changed_prepared_evidence(self):
        release = "b"*64
        root = f"/gomo/fixture/recovery_id={release}"
        files = {"file": {"sha256": "approved"}}
        manifest = dict(schema_version=1, status="published", rows=1, recovery_id=release,
                        orc_location=root+"/data", files=files, prepared_files=files)
        content = json.dumps(manifest).encode()
        with (patch("M09.release.dfs", side_effect=[content, digest(content).encode()]),
              patch("M09.release.relative_files", side_effect=[files, {}])):
            with self.assertRaisesRegex(ValueError, "eligibility evidence differs"):
                read_ready(root+"/_RECOVERED_READY")


if __name__ == "__main__":
    unittest.main()
