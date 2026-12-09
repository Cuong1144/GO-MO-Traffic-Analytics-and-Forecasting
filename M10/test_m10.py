"""Exercise Clean selection and publication with real ORC and the supplied checkpoint."""

from datetime import datetime, timedelta, timezone
from importlib.resources import files
import json
import os
from pathlib import Path
import subprocess
from threading import Barrier
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

import numpy as np
import pyarrow as pa
from pyarrow import orc
import torch

from M09.common import digest, encoded, slot
from M10 import batch, inputs
from M10.inference import Predictor


ROOT = Path(__file__).resolve().parents[1]
CHECKPOINT = ROOT / "model_du_bao" / "best_model.pt"
SNAPSHOT = "sqoop_fixture"
METADATA = {"version": "1" * 64}
WHEN = datetime(2026, 12, 9, tzinfo=timezone.utc)
ANCHOR = "/gomo/oozie/m07/runs/m10-anchor/_CLEAN_READY"


class FileSystem:
    def __init__(self):
        self.files = {}
        self.times = {}
        self.dirs = set()

    def exists(self, path):
        return path in self.files or path in self.dirs

    def command(self, action, *args, data=None):
        if action == "-cat":
            return b"".join(self.files[path] for path in args)
        if action == "-stat" and args[0] == "%Y":
            return str(int(self.times[args[1]].timestamp() * 1000)).encode()
        if action == "-ls" and args[0] == "-C":
            return "\n".join(path for path in self.files if path.rsplit("/", 1)[0] == args[1]).encode()
        if action == "-mkdir" and args[0] == "-p":
            self.dirs.add(args[1])
        elif action == "-put" and args[0] == "-":
            self.files[args[1]] = data
        elif action == "-mv":
            source, target = args
            if target in self.files:
                raise subprocess.CalledProcessError(1, action)
            self.files[target] = self.files.pop(source)
        elif action == "-rm" and args[0] == "-f":
            self.files.pop(args[1], None)
        else:
            raise AssertionError((action, args))
        return b""

    def hourly(self, marker, stamp, minutes, *, sensor=1001, published=WHEN, catalog=True):
        hour = slot(stamp)
        times = [hour.replace(minute=minute) for minute in minutes]
        content = pa.BufferOutputStream()
        orc.write_table(pa.table({
            "sensor_id": pa.array([sensor] * len(times), type=pa.int32()),
            "entry_date": pa.array(times, type=pa.timestamp("ns")),
            "traffic_intensity": pa.array([630] * len(times), type=pa.int32()),
            "sensor_occupancy": pa.array([14] * len(times), type=pa.int32()),
        }), content, compression="snappy")
        payload = content.getvalue().to_pybytes()
        spec = inputs.hour_partition(hour)
        location = f"/gomo/clean/{marker.split('/')[-2]}/traffic_enriched/{spec}"
        path = f"{location}/part.orc"
        self.files[path] = payload
        key = hour.strftime("%H")
        manifest = {"schema_version": 1, "date_madrid": str(hour.date()),
                    "sensor_snapshot_id": SNAPSHOT, "sensor_metadata": METADATA,
                    "partitions": {key: {"partition": spec, "quality_counts": {"clean_rows": len(times)},
                                         "tables": {"traffic_enriched": {
                                             "location": location, "rows": len(times),
                                             "files": {path: {"bytes": len(payload), "sha256": digest(payload)}},
                                         }}}}}
        manifest["clean_version"] = digest(encoded(manifest).removesuffix(b"\n"))
        self.files[marker] = encoded(manifest)
        self.times[marker] = published
        if catalog:
            directory = f"{inputs.CATALOG}/{SNAPSHOT}/{METADATA['version']}/{spec.rsplit('/', 1)[0]}"
            self.dirs.add(directory)
            self.files[f"{directory}/{key}-{manifest['clean_version']}.json"] = encoded({
                "hour": key, "marker": marker, "published_at": published.isoformat(),
                "clean_version": manifest["clean_version"],
            })
        return path


def hive_result(query):
    if query.startswith("DESCRIBE "):
        fields = [(name, kind) for name, kind, _ in batch.FIELDS] + [("forecast_id", "string")]
        # Beeline displays a blank/NULL separator before repeating partition columns.
        return "\n".join(f"{name}\t{kind}" for name, kind in fields) + (
            "\n\tNULL\n# Partition Information\tNULL\nforecast_id\tstring"
        )
    if "DESCRIBE FORMATTED" in query:
        return "Location:\thdfs://gomo" + query.split("LOCATION '", 1)[1].split("'", 1)[0]
    return ""


class ForecastTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        torch.set_num_threads(2)

    def setUp(self):
        env = patch.dict(os.environ, {"TZDIR": str(files("tzdata").joinpath("zoneinfo"))})
        env.start()
        self.addCleanup(env.stop)
        self.fs = FileSystem()
        for module in (inputs, batch):
            for name in ("dfs", "exists"):
                mock = patch.object(module, name, self.fs.command if name == "dfs" else self.fs.exists)
                mock.start()
                self.addCleanup(mock.stop)

    @unittest.skipUnless(CHECKPOINT.is_file(), "GO-MO checkpoint is required")
    def test_publish_and_retry_with_real_model_across_midnight(self):
        for hour, minutes in ((21, [30, 45]), (22, [0, 15, 30, 45]), (23, [0, 15, 30, 45])):
            self.fs.hourly(f"/gomo/oozie/m07/runs/m10-{hour}/_CLEAN_READY",
                           f"2024-05-31 {hour}:00:00", minutes)
        self.fs.hourly("/gomo/oozie/m07/runs/m10-late/_CLEAN_READY", "2024-05-31 23:00:00", [45],
                       published=WHEN + timedelta(minutes=1))
        self.fs.hourly(ANCHOR, "2024-06-01 00:00:00", [0, 15])
        arguments = (ANCHOR, CHECKPOINT, batch.OUT, batch.DATABASE, inputs.CATALOG, "cpu")
        with patch.object(batch, "hive", side_effect=RuntimeError("Hive unavailable")):
            with self.assertRaisesRegex(RuntimeError, "Hive unavailable"):
                batch.run(*arguments)
        self.assertFalse(any(path.endswith(batch.READY) for path in self.fs.files))

        with patch.object(batch, "hive", side_effect=hive_result), patch.object(
                Predictor, "predict_at", side_effect=AssertionError("The retry recomputed predictions")):
            result = batch.run(*arguments, timings=True)
            manifest = batch.verify_ready(result["ready"])
        self.assertTrue(result["reused"])
        self.assertIsNone(result["timings_s"]["before_model"])
        self.assertIsNone(result["timings_s"]["inference"])
        self.assertGreater(result["timings_s"]["total"], 0)
        self.assertEqual(result["origin"], "2024-06-01 00:15:00")
        self.assertEqual(result["rows"], 53268)
        self.assertEqual(manifest["observed_sensor_slots"], 12)
        self.assertEqual(manifest["sensors_at_origin"], 1)
        self.assertFalse(manifest["missing_hours"])
        self.assertNotIn("m10-late", json.dumps(manifest["identity"]["sources"]))
        path = f"{manifest['orc_location']}/{batch.FILE}"
        table = orc.ORCFile(pa.BufferReader(self.fs.files[path])).read()
        self.assertEqual(table["target_time"][0].as_py(), datetime(2024, 6, 1, 0, 30))
        self.assertEqual(table["target_time"][-1].as_py(), datetime(2024, 6, 1, 3, 15))
        self.fs.files[path] = b"corrupt"
        with self.assertRaises(ValueError):
            batch.verify_ready(result["ready"])
        del self.fs.files[path]
        with self.assertRaisesRegex(ValueError, "missing its ORC"):
            batch.run(*arguments)

    def test_masks_missing_history_and_rejects_unmatched_anchor(self):
        self.fs.hourly(ANCHOR, "2024-06-01 08:00:00", [45], sensor=800001)
        with self.assertRaisesRegex(ValueError, "no complete observation"):
            inputs.prepare(ANCHOR, inputs.CATALOG, [1001, 1002], 12, 12)
        self.fs.hourly(ANCHOR, "2024-06-01 08:00:00", [45])
        window = inputs.prepare(ANCHOR, inputs.CATALOG, [1001, 1002], 12, 12)
        self.assertEqual(window.missing_hours, ["year=2024/month=06/day=01/hour=06",
                                               "year=2024/month=06/day=01/hour=07"])
        self.assertEqual(window.values[-1, 0].tolist(), [630, 14])
        self.assertTrue(np.isnan(window.values[:-1]).all())

    def test_detects_changed_clean_bytes(self):
        path = self.fs.hourly(ANCHOR, "2024-06-01 08:00:00", [45])
        self.fs.files[path] += b"changed"
        with self.assertRaisesRegex(ValueError, "ORC bytes differ"):
            inputs.prepare(ANCHOR, inputs.CATALOG, [1001], 12, 12)

    @unittest.skipUnless(CHECKPOINT.is_file(), "GO-MO checkpoint is required")
    def test_queued_windows_activate_two_or_three_models_and_keep_independent_results(self):
        markers = [f"/gomo/oozie/m07/runs/queued-{index}/_CLEAN_READY" for index in range(3)]
        invalid = "/gomo/oozie/m07/runs/queued-invalid"
        for index, marker in enumerate(markers):
            self.fs.hourly(marker, f"2024-06-01 {8 + index:02d}:00:00", [45])

        predict_at = Predictor.predict_at
        for count, extra in ((2, []), (3, [invalid])):
            with self.subTest(workers=count):
                active = Barrier(count, timeout=20)

                def predict(predictor, values, origin):
                    active.wait()
                    return predict_at(predictor, values, origin)

                submitted = [*markers[:count], markers[0], *extra]
                with patch.object(Predictor, "predict_at", predict), patch.object(batch, "hive", hive_result):
                    result = batch.run_many(submitted, CHECKPOINT, f"{batch.OUT}/test-{count}",
                                            batch.DATABASE, inputs.CATALOG, "cpu",
                                            reader=inputs.SHELL_READS, timings=True, max_workers=3)
                jobs = result["results"]
                self.assertEqual(result["workers_started"], count)
                self.assertEqual([job["clean_ready"] for job in jobs], [*markers[:count], *extra])
                self.assertEqual(result["status"], "error" if extra else "published")
                if extra:
                    self.assertEqual(jobs[-1]["status"], "error")
                published = jobs[:count]
                self.assertEqual(len({job["worker"] for job in published}), count)
                self.assertEqual(len({job["forecast_id"] for job in published}), count)
                for job in published:
                    self.assertEqual(job["status"], "published")
                    self.assertGreater(job["timings_s"]["inference"], 0)
                    self.assertEqual(batch.verify_ready(job["ready"])["file"]["rows"], 53268)

    def test_webhdfs_reads_the_same_window_and_propagates_permission_errors(self):
        history = "/gomo/oozie/m07/runs/m10-previous/_CLEAN_READY"
        self.fs.hourly(history, "2024-06-01 07:00:00", [45])
        self.fs.hourly(ANCHOR, "2024-06-01 08:00:00", [0, 15])
        arguments = (ANCHOR, inputs.CATALOG, [1001, 1002], 12, 12)
        reference = inputs.prepare(*arguments)
        web = inputs.WebReads("http://localhost:19870")

        def request(_, path, op, **kwargs):
            if path == "/gomo/denied":
                raise HTTPError(path, 403, "permission denied", {}, None)
            if not self.fs.exists(path):
                raise HTTPError(path, 404, "missing", {}, None)
            if op == "OPEN":
                return self.fs.files[path]
            if op == "GETFILESTATUS":
                return {"FileStatus": {"modificationTime": int(self.fs.times[path].timestamp() * 1000)}}
            if op == "LISTSTATUS":
                filenames = self.fs.command("-ls", "-C", path).decode().splitlines()
                return {"FileStatuses": {"FileStatus": [{"pathSuffix": Path(f).name} for f in filenames]}}
            raise AssertionError(op)

        with patch.object(inputs, "request", side_effect=request):
            result = inputs.prepare(*arguments, reader=web)
            self.assertTrue(web.exists(ANCHOR))
            self.assertFalse(web.exists("/gomo/missing"))
            with self.assertRaises(HTTPError):
                web.exists("/gomo/denied")
        np.testing.assert_array_equal(result.values, reference.values)
        self.assertEqual(result.sources, reference.sources)
        self.assertEqual(result.missing_hours, reference.missing_hours)
        self.assertEqual(result.availability, reference.availability)

    def test_rejects_ambiguous_local_forecast_horizon(self):
        self.fs.hourly(ANCHOR, "2024-10-27 00:00:00", [45])
        with self.assertRaisesRegex(ValueError, "ambiguous or nonexistent"):
            inputs.prepare(ANCHOR, inputs.CATALOG, [1001], 12, 12)


if __name__ == "__main__":
    unittest.main()
