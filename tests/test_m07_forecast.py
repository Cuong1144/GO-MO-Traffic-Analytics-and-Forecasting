"""M07.14 with real M10 weights/ORC and in-memory HDFS and Hive fixtures."""
from contextlib import ExitStack
import json
from pathlib import Path
import unittest
from unittest.mock import patch
from xml.etree import ElementTree

from M07 import forecast, recovery
from M09.common import digest, encoded, slot
from M10 import batch, inputs
from M10.test_m10 import CHECKPOINT, FileSystem, hive_result


class ForecastTests(unittest.TestCase):
    def setUp(self):
        self.run_id = "workflow-01"
        self.work = f"{recovery.ROOT}/runs/{self.run_id}"
        self.marker = f"{self.work}/_CLEAN_READY"
        self.fs = FileSystem()
        self.fs.hourly(self.marker, "2022-01-01 03:00:00", [0, 15, 30, 45], catalog=False)
        clean = json.loads(self.fs.files[self.marker])
        del clean["clean_version"]
        clean["run_id"] = self.run_id
        self.version = digest(encoded(clean).rstrip(b"\n"))
        self.fs.files[self.marker] = encoded(dict(clean, clean_version=self.version))
        self.sha = digest(CHECKPOINT.read_bytes())
        self.args = (self.run_id, self.marker, self.version, self.sha, CHECKPOINT)
        self.refs = [{"marker": self.marker, "clean_version": self.version}]
        stack = ExitStack()
        self.addCleanup(stack.close)
        for module in (batch, inputs, recovery):
            stack.enter_context(patch.object(module, "dfs", self.fs.command))
            stack.enter_context(patch.object(module, "exists", self.fs.exists))
        stack.enter_context(patch.object(forecast, "WebReads", return_value=inputs.SHELL_READS))

    def test_wrong_marker_version_or_checkpoint_stops_before_inference(self):
        with patch.object(batch, "run") as run:
            for index, incorrect in [(1, "/gomo/other/_CLEAN_READY"), (2, "e" * 64), (3, "f" * 64)]:
                args = list(self.args)
                args[index] = incorrect
                with self.subTest(index=index), self.assertRaises(ValueError):
                    forecast.publish(*args)
            run.assert_not_called()
        self.assertNotIn(f"{self.work}/forecast.json", self.fs.files)

    def test_hive_failure_and_retry_reuse_the_same_release(self):
        with patch.object(batch, "hive", side_effect=RuntimeError("Hive offline")):
            with self.assertRaisesRegex(RuntimeError, "Hive offline"):
                forecast.publish(*self.args)
        self.assertNotIn(f"{self.work}/forecast.json", self.fs.files)
        self.assertFalse(any(p.endswith(batch.READY) for p in self.fs.files))
        orc = next(p for p in self.fs.files if p.endswith(batch.FILE))
        with patch.object(batch, "hive", side_effect=hive_result), patch.object(
                batch.Predictor, "predict_at", side_effect=AssertionError("Unexpected recomputation")):
            result = forecast.publish(*self.args)
            self.assertEqual(forecast.publish(*self.args), result)
        self.assertIn(result["forecast_id"], orc)
        self.assertEqual(result["rows"], 53268)
        self.assertEqual(recovery.checked_forecast(self.run_id, self.sha, self.refs), result)
        self.assertEqual(batch.verify_ready(result["forecast_ready"])["forecast_id"], result["forecast_id"])
        self.fs.files[result["forecast_ready"]] = b"bad"
        with self.assertRaisesRegex(ValueError, "publication"):
            recovery.checked_forecast(self.run_id, self.sha, self.refs)

    def test_checkpoint_changes_receipt_key(self):
        state = dict(raw_fingerprint=["CRC"], recovery={}, receipt="/gomo/x")
        def key(version):
            return recovery.receipt_path(dict(state, forecast_checkpoint=version), self.refs, [],
                                         slot("2022-01-01 04:00:00"), "recovery_disabled")
        self.assertNotEqual(key(self.sha), key("0" * 64))

    def test_only_fresh_verified_clean_triggers_forecast(self):
        root = Path(__file__).resolve().parents[1] / "M07"
        wf = ElementTree.parse(root / "workflow.xml")
        actions = {node.get("name"): node for node in wf.findall("{*}action")}
        self.assertEqual(actions["verify-clean"].find("{*}ok").get("to"), "forecast-m10")
        self.assertEqual(actions["verify-clean"].find("{*}error").get("to"), "failed")
        self.assertEqual(actions["verify-replay"].find("{*}ok").get("to"), "choose-replay-recovery")
        node = actions["forecast-m10"]
        self.assertEqual(node.find("{*}ok").get("to"), "choose-recovery")
        self.assertEqual(node.find("{*}error").get("to"), "failed")
        self.assertIsNotNone(node.find(".//{*}capture-output"))
        args = [arg.text for arg in node.findall(".//{*}argument")]
        self.assertIn("${wf:actionData('verify-clean')['cleanReady']}", args)
        self.assertIn("${forecastCheckpointSha256}", args)
        coord = ElementTree.parse(root / "coordinator.xml")
        props = {p.findtext("{*}name"): p.findtext("{*}value") for p in coord.findall(".//{*}property")}
        self.assertEqual(props["forecastCheckpointSha256"], "${forecastCheckpointSha256}")


if __name__ == "__main__":
    unittest.main()
