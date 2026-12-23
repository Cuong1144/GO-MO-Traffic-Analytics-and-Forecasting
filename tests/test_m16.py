import json
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import numpy as np

from M09.common import digest, encoded
from M10 import batch
from M11 import store
from M11.realtime import status
from M13.events import event, instant, simulation
from M16 import raw, forecast
from M16.protocol import messages


class SinkTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "test.sqlite"
        store.initialize(self.path)
        self.db = store.connect(self.path)
        self.addCleanup(self.db.close)
        raw.initialize(self.db)
        forecast.initialize(self.db)
        self.model = SimpleNamespace(sensor_ids=np.array([1001, 1002]), history=12, horizon=12, version="a"*64)

    def parts(self, hour=3, fault=False):
        start = datetime(2022, 1, 1, hour)
        values = np.ones((12, 2, 2))
        if fault:
            values[0, 0, 1] = 110
        table = batch.arrow_table(start, self.model.sensor_ids, values)
        return json.loads(json.dumps(list(messages(table, stream_id="sim_demo", window_version="b"*64,
                checkpoint_sha256=self.model.version, origin=start, as_of=datetime.now(timezone.utc),
                sensors_with_history=2, observed_sensor_slots=24, part_size=8))))

    def test_g01_ownership_survives_identical_csv_and_different_stream(self):
        m02 = raw.flume
        hour = "2022-01-04T10"
        part = m02.partition(hour)
        dest = f"{m02.ROOT}/{part}"
        source = self.path.with_suffix(".csv")
        source.write_bytes(b"test\n")
        info = dict(hour=hour, stream_id="sim_first", sha256=digest(source.read_bytes()))
        receipt = f"/gomo/stream/raw/stream=sim_first/{part}/_W2.json"
        other = receipt.replace("sim_first", "sim_second")
        stored = {receipt: encoded(info), other: encoded(dict(info, stream_id="sim_second")),
                  dest+"/_G01_OWNER": encoded(info), dest+"/traffic-flume.csv":source.read_bytes()}
        batches = [(hour,source,1)]
        with patch.object(m02,"files",return_value=[{"pathSuffix":"traffic-flume.csv"}]) as listing, \
                patch.object(m02,"read",side_effect=stored.__getitem__), patch.object(m02,"dfs") as put:
            with self.assertRaisesRegex(RuntimeError,"another source"):
                m02.plan(batches,receipt)
            listing.return_value.append({"pathSuffix":"_G01_OWNER"})
            self.assertEqual(m02.plan(batches,receipt),([],1))
            with self.assertRaisesRegex(RuntimeError,"Different G01 owner"):
                m02.plan(batches,other)
            with self.assertRaisesRegex(RuntimeError,"reserved"):
                m02.plan(batches)
            source.write_bytes(b"changed\n")
            with self.assertRaisesRegex(ValueError,"differs"):
                m02.plan(batches,receipt)
            put.assert_not_called()

    def test_pending_preserves_last_and_recovers_after_rollback(self):
        first, second = self.parts(), self.parts(4)
        for part in first:
            forecast.stage(self.db, "G06", part)
        forecast.drain(self.db, "G06", self.model)
        for part in [second[2], second[1], second[1], second[0]]:
            forecast.stage(self.db, "G06", part)
        data = status(self.path)
        self.assertEqual(data["forecast"]["release"]["id"], first[0]["forecast_id"])
        self.assertEqual(data["forecast_pending"][0]["received"], 2)
        forecast.stage(self.db, "G06", second[3])
        self.db.execute("CREATE TRIGGER fault BEFORE INSERT ON forecast_release BEGIN SELECT RAISE(ABORT,'fault'); END")
        with self.assertRaisesRegex(store.sqlite3.IntegrityError, "fault"):
            forecast.drain(self.db, "G06", self.model)
        self.assertEqual(self.db.execute("SELECT count(*) FROM forecast_point").fetchone()[0], 24)
        self.db.execute("DROP TRIGGER fault")
        forecast.drain(self.db, "G06", self.model)
        self.assertEqual(status(self.path)["forecast"]["release"]["id"], second[0]["forecast_id"])
        self.assertFalse(status(self.path)["forecast_pending"])

    def test_invalid_part_conflict_and_out_of_range(self):
        parts = self.parts(fault=True)
        with self.assertRaises(ValueError):
            forecast.stage(self.db, "G06", dict(parts[1], checksum="a"*64))
        for part in parts:
            forecast.stage(self.db, "G06", part)
        changed = list(reversed(parts[1]["rows"]))
        with self.assertRaises(ValueError):
            forecast.stage(self.db, "G06", dict(parts[1], rows=changed, checksum=digest(encoded(changed))))
        with self.assertRaises(ValueError):
            forecast.drain(self.db, "G06", self.model)
        self.assertIsNone(status(self.path)["forecast"])

    def test_g06_stream_selection_and_archive_replay(self):
        store.configure(self.db, [("sim_demo", "hdfs")])
        parts = self.parts()
        for part in parts:
            forecast.stage(self.db, "G06", part)
        forecast.drain(self.db, "G06", self.model)
        self.assertIsNone(status(self.path)["forecast"])
        manifest, table = forecast.assemble(self.db, "G06", parts[0]["forecast_id"], self.model)
        store.configure(self.db, [("sim_demo", "kafka")])
        forecast.drain(self.db, "G06", self.model)
        store.configure(self.db, [("sim_demo", "auto")])
        self.assertFalse(store.apply_forecast(self.db, "/archive", manifest, table, store.utc_now()))
        data = status(self.path, forecast_stream="sim_demo")["forecast"]
        self.assertEqual(len(data["releases"]), 1)
        self.assertEqual(data["release"]["coverage"], 1)
        self.assertGreaterEqual(data["release"]["age_seconds"], 0)
        self.assertEqual(data["release"]["source"], "kafka")
        self.assertIsNone(status(self.path, forecast_stream="other")["forecast"]["release"])

    def test_g07_no_marker_before_hive(self):
        for part in self.parts():
            forecast.stage(self.db, "G07", part)
        files = {}
        with patch.object(forecast, "dfs", side_effect=lambda op,*a: files[a[-1]] if op=="-cat" else None), \
             patch.object(batch, "write_once", side_effect=files.setdefault), \
             patch.object(batch, "register", side_effect=RuntimeError("Hive down")):
            with self.assertRaisesRegex(RuntimeError, "Hive down"):
                forecast.drain(self.db, "G07", self.model)
        self.assertFalse(any(p.endswith("_FORECAST_READY") for p in files))
        self.assertTrue(any(p.endswith("predictions.orc") for p in files))

    def add(self, item, off):
        raw.stage(self.db, 0, off, encoded(dict(item, ingested_at="2026-12-12T00:00:00+00:00")).strip())
        self.db.execute("UPDATE journal SET archived=1")

    def test_raw_hour_missing_duplicate_conflict_and_flags(self):
        rows = list(simulation([1001], instant("2022-01-01T03:00"), 60, "demo"))
        def result():
            return raw.hourly(self.db, "sim_demo", "2022-01-01T03", {1001})
        for i, row in enumerate(rows[:-1]):
            self.add(row, i)
        self.add(rows[0], 60)
        self.assertIsNone(result())
        self.add(rows[-1], 59)
        self.assertEqual(result()[0].splitlines()[0], b"1001,2022-01-01 03:00:00,771,19,22,N,0")
        self.add(event("sim", "demo", 1001, instant(rows[0]["event_time"]), 1, [0,0,0], "N","0"), 61)
        self.assertIsNone(result())

    def test_history_bypasses_w2(self):
        for i in range(4):
            self.add(event("history", "demo", 1001, instant(f"2022-01-01T03:{15*i:02d}"),
                           15, [0, None, 0], "E", "010"), i)
        output, _ = raw.hourly(self.db, "history_demo", "2022-01-01T03", {1001})
        self.assertEqual(len(output.splitlines()), 4)
        self.assertIn(b"03:15:00,0,,0,E,010", output)
