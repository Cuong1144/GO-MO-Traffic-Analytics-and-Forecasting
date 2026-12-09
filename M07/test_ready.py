"""Check winter, summer and DST folds in the Flume readiness time mapping."""
from datetime import datetime
import unittest

from M07.ready import utc_hours


class ReadyTest(unittest.TestCase):
    def test_madrid_hour_maps_to_utc_coordinates(self):
        cases = {
            "2022-01-01T03:00": ["2022-01-01T02:00:00+00:00"],
            "2022-07-01T03:00": ["2022-07-01T01:00:00+00:00"],
            "2022-03-27T02:00": [],
            "2022-10-30T02:00": ["2022-10-30T00:00:00+00:00", "2022-10-30T01:00:00+00:00"],
        }
        for actual, expected in cases.items():
            with self.subTest(actual=actual):
                self.assertEqual([utc.isoformat() for utc in utc_hours(datetime.fromisoformat(actual))], expected)


if __name__ == "__main__":
    unittest.main()
