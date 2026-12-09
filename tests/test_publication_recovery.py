"""Check that publication recovery rejects changed input or altered archives."""
from datetime import date
import json
import unittest
from unittest.mock import patch

from M07 import steps
from M08 import results


class PublicationRecoveryTests(unittest.TestCase):
    day = date(2025, 1, 16)

    def test_changed_sources_stop_before_archive_copy(self):
        day_part = "year=2025/month=01/day=16"
        with (patch.object(results, "exists", side_effect=[False, True]),
              patch.object(results, "hive", return_value=f"{day_part}/hour=00") as hive,
              patch.object(results, "inventory", return_value={"different-file": {"checksum": "new"}}),
              patch.object(results, "hdfs") as hdfs):
            with self.assertRaisesRegex(RuntimeError, "changed since the publication checkpoint"):
                results.archive(self.day, "test_recovery", "test_recovery", expected_sources={})
        hive.assert_called_once()
        hdfs.assert_not_called()

    def test_committed_archive_with_changed_file_is_rejected(self):
        run_id = "test_recovery"
        manifest = {
            "status": "verified", "archive_run_id": run_id, "pig_run_id": run_id,
            "date_madrid": self.day.isoformat(), "source_hdfs_files": {},
            "hive_rows": dict.fromkeys(steps.hive_branch.TABLES),
            "pig_rows": dict.fromkeys(steps.pig_branch.TABLES),
            "archived_hdfs_files": {"pig/sensor_groups/part-00000": {"checksum": "old"}},
        }
        with (patch.object(steps, "hdfs", return_value=json.dumps(manifest)),
              patch.object(steps, "inventory", return_value={})):
            with self.assertRaisesRegex(RuntimeError, "Existing archive files differ"):
                steps.verify_existing_archive("/example/archive", self.day, run_id, {})

    def test_pig_without_checkpoint_is_rejected(self):
        with (patch.object(steps, "exists", side_effect=[False, True]),
              patch.object(steps, "hdfs") as hdfs):
            with self.assertRaisesRegex(RuntimeError, "no publication checkpoint"):
                steps.publication_checkpoint("/example/work", {"hour": "00"}, self.day, "/example/pig")
        hdfs.assert_not_called()

    def test_clean_ready_requires_the_pinned_sensor_metadata_version(self):
        run_id = "test_recovery"
        state = {"hour": "00", "snapshot": "sqoop_example",
                 "sensor_metadata": {"version": "current", "path": "/metadata/current"}}
        manifest = {"schema_version": 1, "run_id": run_id, "date_madrid": self.day.isoformat(),
                    "sensor_snapshot_id": state["snapshot"], "partitions": {"00": {}},
                    "sensor_metadata": {"version": "old", "path": "/metadata/old"}}
        manifest["clean_version"] = steps.clean_version(manifest)
        with (patch.object(steps, "hdfs", return_value=json.dumps(manifest)),
              patch.object(steps, "clean_files") as files):
            with self.assertRaisesRegex(RuntimeError, "sensor metadata version"):
                steps.require_ready_clean("/example/work", state, self.day, run_id, manifest["clean_version"])
        files.assert_not_called()


if __name__ == "__main__":
    unittest.main()
