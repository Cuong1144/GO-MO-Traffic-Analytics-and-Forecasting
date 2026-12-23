from http.server import ThreadingHTTPServer
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
import unittest
from unittest.mock import patch
from urllib.request import urlopen

from M11.realtime import handler
from M11.store import initialize
from M13.events import HEADER, history, instant, simulation, sensor_events
from M13.producer import publish, snapshot


class RawTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        folder = Path(temp.name)
        self.csv = folder / "traffic.csv"
        self.preview = folder / "preview.json"
        self.db = folder / "state.sqlite"
        self.csv.write_text(",".join(HEADER) + "\n"
                            "1001,2022-01-01 00:15:00,0,0,0,N,010\n"
                            "1002,2022-01-01 00:00:00,,,40,,0\n"
                            "1001,2022-01-01 00:00:00,10,1,60,N,0\n")

    def test_order_timezones_quality_and_id(self):
        events = list(history(self.csv, "demo"))
        self.assertEqual([x["sensor_id"] for x in events], [1001, 1002, 1001])
        self.assertEqual(events[0]["event_time"], "2021-12-31T23:00:00+00:00")
        self.assertIsNone(events[1]["read_error"])
        self.assertIsNone(events[1]["traffic_intensity"])
        self.assertEqual(events[2]["avg_speed"], 0)
        self.assertEqual(events[2]["is_interpolated"], "010")
        self.assertEqual(events[:2], list(history(self.csv, "demo", end=instant("2021-12-31T23:15Z"))))
        minute = next(simulation([1001], instant("2022-01-01T00:00"), 1, "demo"))
        self.assertNotEqual(minute["stream_id"], events[0]["stream_id"])
        self.assertTrue(minute["w1_eligible"])
        self.assertFalse(events[0]["w1_eligible"])

    def test_dst_and_invalid_interval(self):
        for text in ("2022-10-30T02:15", "2022-03-27T02:00"):
            with self.assertRaises(ValueError):
                instant(text)
        self.assertNotEqual(instant("2022-10-30T02:15+01:00"), instant("2022-10-30T02:15+02:00"))
        with self.csv.open("a") as fp:
            fp.write("1,2022-10-30 02:00:00,1,2,3,N,0\n")
        rejects = self.csv.with_name("bad.csv")
        self.assertEqual(len(list(history(self.csv, "demo", dst_rejects=rejects))), 3)
        self.assertIn("2022-10-30", rejects.read_text())
        bad = dict(next(history(self.csv, "demo", end=instant("2022-02-01T00:00"))), interval_min=5)
        with self.assertRaises(ValueError):
            next(sensor_events([json.dumps(bad)], "live"))

    def test_delivery_failure_and_pacing(self):
        events = list(history(self.csv, "demo"))
        with patch("M13.producer.producer") as make, patch("M13.producer.time.monotonic", return_value=1), \
                patch("M13.producer.time.sleep") as sleep:
            client = make.return_value
            client.flush.return_value = 0
            client.partition.return_value = 0
            client.offset.side_effect = [10,11,12]
            client.produce.side_effect = lambda *a, **kw: kw["on_delivery"](None, client)
            result = publish(events, speed=90)
            sleep.assert_called_once_with(10)
            self.assertEqual(result["acknowledged"], 3)
            self.assertEqual(result["next_offsets"], {0:13})
            self.assertEqual(json.loads(client.produce.call_args.kwargs["value"])["event_id"], events[-1]["event_id"])
            client.produce.side_effect = lambda *a, **kw: kw["on_delivery"]("failed", None)
            with self.assertRaises(RuntimeError):
                publish(events, preview=self.preview)
            self.assertFalse(self.preview.exists())

    def test_dashboard_preview_excludes_history_from_minute_stats(self):
        initialize(self.db)
        snapshot(self.preview, next(history(self.csv, "demo")), 1)
        with ThreadingHTTPServer(("127.0.0.1", 0), handler(self.db, raw_preview=self.preview)) as server:
            thread = Thread(target=server.handle_request, daemon=True)
            thread.start()
            with urlopen(f"http://127.0.0.1:{server.server_port}/api/status", timeout=5) as response:
                data = json.load(response)
            thread.join(2)
        self.assertEqual(data["raw_preview"]["event"]["interval_min"], 15)
        self.assertEqual(data["raw_preview"]["time_madrid"], "2022-01-01T00:00:00+01:00")
        self.assertEqual(data["observed"], {"streams": [], "latest": None, "sensor": None})


if __name__ == "__main__":
    unittest.main()
