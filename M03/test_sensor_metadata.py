import json
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from M03 import sensor_metadata as metadata


class SensorMetadataTests(unittest.TestCase):
    def test_activity_preserves_effective_interval_and_schedule(self):
        checksum = "a" * 64
        with TemporaryDirectory() as folder:
            path = Path(folder) / "schedule.json"
            records = [{"sensor_id": 0, "effective_from": "2022-01-01T07:00:00+01:00",
                        "effective_until": "2022-02-01T07:00:00+01:00",
                        "schedule": {"timezone": "Europe/Madrid", "windows": [
                            {"weekday": 1, "start": "07:00", "end": "20:00"}]}}]
            document = dict(schema_version=1, sensor_source_sha256=checksum, source="source schedule", records=records)
            path.write_text(json.dumps(document), encoding="utf-8")
            self.assertEqual(metadata.operating_metadata(path, checksum, {"0"}),
                             dict(status="provided", source="source schedule", records=records))
            self.assertEqual(metadata.operating_metadata(None, checksum, {"0"})["status"], "unknown")
            with self.assertRaisesRegex(ValueError, "source mismatch"):
                metadata.operating_metadata(path, "b" * 64, {"0"})
            records[0]["effective_until"] = None
            records[0]["effective_from"] = "2022-02-30T07:00:00+01:00"
            path.write_text(json.dumps(document), encoding="utf-8")
            with self.assertRaises(ValueError):
                metadata.operating_metadata(path, checksum, {"0"})

    def test_m01_catalog_requires_matching_snapshot_and_content(self):
        checksum = "a" * 64
        with TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "coverage").mkdir()
            (root / "profile.json").write_bytes(b"{}")
            catalog = root / "coverage/2022.csv"
            catalog.write_bytes(b"sensor_id\n0\n")
            manifest = catalog.with_name("manifest.json")
            manifest.write_text(json.dumps(dict(
                schema_version=1, timezone="Europe/Madrid", interval_minutes=15,
                sensors={"sha256": checksum}, profile={"sha256": sha256(b"{}").hexdigest()},
                years=[{"file": catalog.name, "sha256": sha256(catalog.read_bytes()).hexdigest()}],
            )), encoding="utf-8")
            self.assertIn("m01/coverage/2022.csv", metadata.capability_files(manifest, checksum))
            self.assertEqual(metadata.capability_files(manifest, "b" * 64), {})
            with self.assertRaisesRegex(ValueError, "different Sensors CSV"):
                metadata.capability_files(manifest, "b" * 64, explicit=True)
            catalog.write_bytes(b"changed")
            with self.assertRaisesRegex(ValueError, "does not match the catalog"):
                metadata.capability_files(manifest, checksum)


if __name__ == "__main__":
    unittest.main()
