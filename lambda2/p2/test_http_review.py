"""Offline checks of HTTP thresholds. Does not require the WSL environment."""
import unittest

from .http_review import CASES, compare


class HttpReviewTests(unittest.TestCase):
    def setUp(self):
        self.raw = {}
        for case, n in CASES.items():
            mode, level = case.split("/")
            for port in ([8767,28771,18767] if level=="1" else [8767,28771]):
                self.raw[f"{mode}/{port}/{level}"] = [20. if port==18767 else 10.]*n

    def test_equal_at_threshold(self):
        rows = compare(self.raw)
        self.assertTrue(all(row["passed"] for row in rows.values()))
        self.assertEqual(rows["repeat/1"]["reduction_pct"],50.)
        self.assertNotIn("control_p95_ms",rows["repeat/2"])

    def test_one_failing_case(self):
        self.raw["rotate/28771/2"][-5:] = [15.]*5
        self.assertEqual([case for case,row in compare(self.raw).items() if not row["passed"]],["rotate/2"])

    def test_incomplete(self):
        self.raw["repeat/8767/1"].pop()
        with self.assertRaises(ValueError):
            compare(self.raw)

    def test_invalid_measurement(self):
        for bad in (float("nan"),float("inf"),0,-1):
            self.raw["new_sensor/28771/1"][0] = bad
            with self.assertRaises(ValueError):
                compare(self.raw)
