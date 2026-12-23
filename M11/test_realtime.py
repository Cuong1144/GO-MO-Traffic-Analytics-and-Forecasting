from contextlib import closing
from datetime import datetime, timedelta
from hashlib import sha256
from importlib.resources import files
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from M03.sensor_metadata import json_bytes
from M11.inputs import decode_minute
from M11 import comparison, store
from M11.realtime import status
from M11.store import apply_forecast, apply_minute, connect, initialize


STREAM = "sim_m11_test"


def minute(stamp, entries, expected=(1, 2)):
    marker = f"/gomo/simulation/{STREAM}/minute-ready/{stamp:%Y%m%dT%H%M}.json"
    payload = "".join(f"{sid},{stamp},{data}\n" for sid, data in entries).encode()
    meta = json_bytes({"schema_version": 1, "sample_time": str(stamp), "rows": len(entries),
                       "received_utc": "2026-12-09T03:00:00+00:00", "sha256": sha256(payload).hexdigest(),
                       "expected_sensor_ids": list(expected)})
    return decode_minute(marker, meta, payload)


class LiveTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "test.sqlite"
        initialize(self.path)
        self.first = datetime(2025, 1, 17, 1, 0)

    def test_network_and_sensor_commit_replay_and_late(self):
        one = minute(self.first, [(1, "0,0,0,N,0"), (2, "60,10,40,N,0")])
        two = minute(self.first + timedelta(minutes=1), [(1, "60,20,30,N,010")])
        three = minute(self.first + timedelta(minutes=2), [(2, "120,30,50,N,0")])
        with closing(connect(self.path)) as db:
            self.assertEqual(apply_minute(db, *one), 1)
            self.assertEqual(apply_minute(db, *three), 2)
        with closing(connect(self.path)) as db:
            self.assertIsNone(apply_minute(db, *one))
            self.assertEqual(apply_minute(db, *two), 3)
            with self.assertRaisesRegex(ValueError, "different checksum"):
                apply_minute(db, *minute(self.first, [(1, "60,0,0,N,0")]))
        data = status(self.path, STREAM, 1)["observed"]
        self.assertEqual(data["revision"], 3)
        self.assertEqual(data["latest"]["quality"]["missing_sensors"], 1)
        self.assertEqual(data["latest"]["metrics"]["flow"]["mean"], 120)
        self.assertEqual(data["day_metrics"]["flow"], {"mean": 60, "valid": 4, "sum": 240})
        self.assertEqual(data["day_metrics"]["occupancy"]["valid"], 3)
        self.assertEqual(data["day_metrics"]["speed"]["valid"], 3)
        self.assertEqual(data["sensor"]["last_15_minutes"]["flow"]["mean"], 30)
        self.assertFalse(data["sensor"]["in_latest_batch"])
        self.assertIsNone(data["sensor"]["flow_delta_previous_minute"])

    def test_routing_replay_and_coverage(self):
        meta, rows = minute(self.first, [(1, "0,0,0,N,0"), (2, "15,5,20,N,0")])
        kafka = dict(meta, source="kafka", marker="kafka:test", checksum="a"*64)
        with closing(connect(self.path)) as db:
            store.configure(db, [(STREAM, "kafka"), ("other", "hdfs")])
            self.assertIsNone(apply_minute(db, meta, rows))
            self.assertEqual(apply_minute(db, kafka, rows[::-1]), 1)
            store.configure(db, [(STREAM, "hdfs")])
            self.assertIsNone(apply_minute(db, meta, rows))
            with self.assertRaisesRegex(ValueError, "Cross-source"):
                apply_minute(db, meta, rows[:1])
        data = status(self.path, STREAM, 1)["observed"]
        self.assertEqual(data["day_metrics"]["samples"], 2)
        self.assertEqual(data["selected_source"], "hdfs")
        self.assertEqual(data["latest"]["source"], "kafka")
        self.assertEqual(data["latest"]["coverage"], 1)
        self.assertEqual(data["sensor"]["windows"]["5"]["flow"]["coverage"], 0.2)
        self.assertEqual(data["sensor"]["windows"]["5"]["speed"]["coverage"], 0)

    def test_verified_hour_separate_late_and_quality(self):
        import json
        root = Path(self.path.parent)
        version = "b"*64
        payload = ("manifest_version,date_madrid,included_hours,clock_hour,metric,row_keys,original_slots,"
                   "source_interpolated_slots,model_slots,missing_slots,estimated_passages\n" +
                   "".join(f"{version},2025-01-17,01,01,{name},4,4,0,0,0,{amount}\n"
                           for name, amount in zip(comparison.METRICS, ["60", "", ""]))).encode()
        (root / comparison.REPORT).write_bytes(payload)
        metadata = dict(schema_version=3, status="verified", analytics_input_version=version, stream_id=STREAM,
                        archive_run_id="test", included_hours=["01"], date_madrid="2025-01-17",
                        report_sha256={comparison.REPORT:sha256(payload).hexdigest()})
        (root / "manifest.json").write_text(json.dumps(metadata))
        with self.assertRaises(ValueError):
            comparison.load("other", str(root))
        records = comparison.load(STREAM, str(root))
        with closing(connect(self.path)) as db:
            comparison.save(db, records)
            for i in range(59):
                apply_minute(db, *minute(self.first+timedelta(minutes=i), [(1, "60,10,25,N,0")]))
            comparison.refresh(db)
            self.assertEqual(comparison.comparisons(db, STREAM)[0]["state"], "waiting")
            apply_minute(db, *minute(self.first+timedelta(minutes=59), [(1, "60,10,25,N,0")]))
            comparison.save(db, records)
            comparison.refresh(db)
            data = status(self.path, STREAM)
            self.assertEqual(data["observed"]["day_metrics"]["samples"], 60)
            self.assertEqual(len(data["comparisons"]), 1)
            # A legacy stream label alone cannot establish the version of the source.
            self.assertEqual(data["comparisons"][0]["state"], "source")
            self.assertIsNone(data["comparisons"][0]["delta"])
            self.assertEqual(data["comparisons"][0]["direct"]["passages"], 60)
            summary = json.loads(records[0][-1])
            summary["verified"]["traffic_intensity"].update(recovered=1, original=3)
            comparison.save(db, [(*records[0][:3], json.dumps(summary))])
            self.assertEqual(comparison.comparisons(db, STREAM)[0]["state"], "quality")
            self.assertIsNone(comparison.comparisons(db, STREAM)[0]["delta"])
        (root / comparison.REPORT).write_bytes(payload+b"x")
        with self.assertRaises(ValueError):
            comparison.load(STREAM, str(root))

    def test_faults_and_atomic_rollback(self):
        batch = minute(self.first, [
            (1, "20,15,0,N,0"), (1, "20,16,0,N,0"),
            (2, "xx,20,40,N,0"), (2, "xx,20,40,N,0"), (7, "5,10,20,N,0"),
            (None, "20,10,40,N,0"),
        ], expected=(1, 2, 3))
        with closing(connect(self.path)) as db:
            db.execute("CREATE TRIGGER interruption BEFORE INSERT ON minute_batch "
                       "BEGIN SELECT RAISE(ABORT, 'simulated interruption'); END")
            with self.assertRaisesRegex(sqlite3.IntegrityError, "simulated interruption"):
                apply_minute(db, *batch)
            for table in ("observation", "observed_total", "minute_batch"):
                self.assertEqual(db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0], 0)
            db.execute("DROP TRIGGER interruption")
            apply_minute(db, *batch)
        data = status(self.path, STREAM, 2)["observed"]
        quality = data["latest"]["quality"]
        self.assertEqual((quality["duplicate_rows"], quality["conflicting_sensors"], quality["missing_sensors"],
                          quality["unexpected_sensor_rows"], quality["malformed_rows"], quality["invalid_measure_cells"]),
                         (2, 1, 1, 1, 1, 1))
        self.assertEqual(data["latest"]["metrics"]["occupancy"]["mean"], 20)
        self.assertIsNone(data["day_metrics"]["flow"]["mean"])
        self.assertIsNone(data["sensor"]["latest"]["flow"])

    def test_minute_marker_rejects_moved_or_changed_file(self):
        payload = b"1,2025-01-17 01:00:00,60,10,20,N,0\n"
        marker = f"/gomo/simulation/{STREAM}/minute-ready/20250117T0101.json"
        with self.assertRaisesRegex(ValueError, "checksum mismatch"):
            decode_minute(marker, json_bytes({"schema_version": 1, "sample_time": str(self.first), "rows": 1,
                          "received_utc": "2026-12-09T03:00:00+00:00", "sha256": sha256(payload).hexdigest()}), payload)

    def test_forecast_replacement_uses_latest_origin_and_keeps_both_levels(self):
        import numpy as np
        import pyarrow as pa
        from pyarrow import orc
        from M10 import batch

        environment = patch.dict(os.environ, {"TZDIR": str(files("tzdata").joinpath("zoneinfo"))})
        environment.start()
        self.addCleanup(environment.stop)

        def release(ident, origin, values):
            identity = {"forecast_origin": str(origin), "sensors": 2, "horizon": 2, "model": "fixture",
                        "checkpoint_sha256": "c" * 64, "timezone": "Europe/Madrid"}
            table = batch.arrow_table(origin, np.array([1, 2], dtype=np.int32), np.array(values))
            sink = pa.BufferOutputStream()
            orc.write_table(table, sink, compression="snappy")
            checked = batch.forecast_table(sink.getvalue(), identity)
            return {"forecast_id": ident, "identity": identity, "sensors_with_history": 2,
                    "clean_as_of": "2026-12-09T00:00:00+00:00"}, checked

        old = release("a" * 64, self.first, [[[30, 10], [50, 50]], [[50, 5], [90, 15]]])
        new = release("b" * 64, self.first + timedelta(minutes=15),
                      [[[100, 10], [140, 30]], [[160, 20], [200, 40]]])
        when = "2026-12-09T03:00:00+00:00"
        with closing(connect(self.path)) as db:
            self.assertTrue(apply_forecast(db, "/new", *new, when))
            self.assertTrue(apply_forecast(db, "/old", *old, when))
            self.assertFalse(apply_forecast(db, "/new", *new, when))
        data = status(self.path, forecast_sensor=2)["forecast"]
        self.assertEqual(data["release"]["id"], "b" * 64)
        self.assertEqual([item["flow_mean"] for item in data["network"]], [120, 180])
        self.assertEqual([item["sensors"] for item in data["network"]], [2, 2])
        self.assertEqual([item["flow"] for item in data["sensor"]["points"]], [140, 200])
        self.assertEqual(status(self.path, forecast_sensor=9)["forecast"]["sensor"]["points"], [])
        archived = status(self.path, forecast_sensor=2, forecast_id="a" * 64)["forecast"]
        self.assertEqual([item["flow"] for item in archived["sensor"]["points"]], [50, 90])


if __name__ == "__main__":
    unittest.main()

