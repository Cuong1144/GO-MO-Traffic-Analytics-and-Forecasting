import csv
import json
import subprocess
import tempfile
import unittest
from pathlib import Path

import profile_gomo as profile
from coverage_gomo import METADATA_FIELDS, load_capabilities, read_splits, write_year


class ProfileTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        work = tempfile.TemporaryDirectory()
        cls.addClassCleanup(work.cleanup)
        cls.scanner = Path(work.name) / "scan.exe"
        subprocess.run(
            ["g++", "-std=c++20", "-O3", profile.HERE / "scan.cpp", "-o", cls.scanner],
            check=True,
        )

    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.directory = Path(work.name)

    def write_csv(self, name, header, rows):
        path = self.directory / name
        with path.open("w", encoding="utf-8", newline="") as file:
            writer = csv.writer(file)
            writer.writerow(header)
            writer.writerows(rows)
        return path

    def test_traffic_missing_and_duplicates(self):
        original = [1001, "2024-02-29 00:15:00", 420, 2, 61, "N", "010"]
        missing = [1002, "2024-02-29 00:00:00", "", "", 0, "", "001"]
        changed = [1001, "2024-02-29 00:15:00", 421, 2, 61, "N", "010"]
        path = self.write_csv("traffic_data_2024.csv", profile.TRAFFIC,
                              [original, missing, changed, original])
        result, ids = profile.traffic(path, self.scanner, {1001})

        self.assertEqual(result["rows"], 4)
        self.assertEqual(result["incomplete"], 1)
        self.assertEqual(result["missing"]["traffic_intensity"], 1)
        self.assertEqual(result["missing"]["sensor_occupancy"], 1)
        self.assertEqual(result["missing"]["read_error"], 1)
        self.assertEqual(result["missing"]["avg_speed"], 0)
        self.assertEqual(result["measures"]["avg_speed"]["zeros"], 1)
        self.assertEqual(result["key_duplicates"], 2)
        self.assertEqual(result["exact_duplicates"], 1)
        self.assertEqual(result["is_interpolated"], {"010": 3, "001": 1})
        self.assertEqual(result["first"], "2024-02-29 00:00:00")
        self.assertEqual(ids, {1001, 1002})
        self.assertEqual(result["unmatched_ids"], [1002])
        self.assertEqual(result["matched_rows"], 3)

    def test_traffic_rejects_invalid_rows(self):
        timestamp = "2024-01-01 00:15:00"
        for row, error in [
            ([1001, "2024-01-01 00:05:00", 12, 2, 0, "N", "0"], "15-minute grid"),
            ([1001, "2023-01-01 00:15:00", 12, 2, 0, "N", "0"], "15-minute grid"),
            ([1001, timestamp, 12, 2, 0, "N"], "Wrong field count"),
            ([1001, timestamp, "xyz", 2, 0, "N", "0"], "Expected integer"),
        ]:
            with self.subTest(row=row):
                path = self.write_csv("traffic_data_2024.csv", profile.TRAFFIC, [row])
                result = subprocess.run([self.scanner, path, "2024"],
                                        capture_output=True, text=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(error, result.stderr)

    def test_sensors_quoted_text_and_duplicate_id(self):
        row = [0, "URB", "7.0", "00A", "Calle de Alcalá, Madrid",
               440000, 4477000, -3.7, 40.4, "3.0", "50.0", ""]
        modified = row.copy()
        modified[4] = "Calle de Alcalá"
        path = self.write_csv("traffic_sensors.csv", profile.SENSORS, [row, modified, row])
        result, ids = profile.sensors(path)

        self.assertEqual(ids, {0})
        self.assertEqual(result["names_with_comma"], 2)
        self.assertEqual(result["ranges"]["district"], [7, 7])
        self.assertEqual(result["missing"]["osm_name"], 3)
        self.assertEqual(result["key_duplicates"], 2)
        self.assertEqual(result["exact_duplicates"], 1)

    def test_schema_matches_source_headers(self):
        schema = json.loads((profile.HERE / "schema.json").read_text(encoding="utf-8"))
        sources = {"sensors": ["traffic_sensors.csv"],
                   "traffic": [f"traffic_data_{year}.csv" for year in range(2022, 2025)]}
        for dataset, files in sources.items():
            expected = [column["name"] for column in schema[dataset]["columns"]]
            for name in files:
                with self.subTest(source=name):
                    with (profile.DATA / name).open(encoding="utf-8-sig", newline="") as file:
                        self.assertEqual(next(csv.reader(file)), expected)

    def publish_year(self, rows, declarations=()):
        path = self.write_csv("traffic_data_2024.csv", profile.TRAFFIC, rows)
        metadata = self.write_csv("capabilities.csv", METADATA_FIELDS, declarations)
        intermediate = self.directory / "coverage.tsv"
        ids = {1001, 1002, 1003, 1004}
        raw, _ = profile.traffic(path, self.scanner, ids, intermediate)
        output = self.directory / "2024.csv"
        write_year(intermediate, raw, 2024, ids, load_capabilities(metadata, ids), read_splits(), output)
        with output.open(encoding="utf-8", newline="") as stream:
            return {(row["sensor_id"], row["month"], row["metric"]): row for row in csv.DictReader(stream)}, raw

    def test_monthly_coverage_distinguishes_zero_gaps_quality_and_dst(self):
        def october(time, flow, occupancy, speed, error="N", bits="0"):
            return [1001, f"2024-10-27 {time}:00", flow, occupancy, speed, error, bits]

        rows = [
            october("05:15", 12, 0, 51),
            october("05:00", 0, 0, 45),
            october("01:30", 0, 0, 42),
            october("02:00", 999, 1, 77),
            october("03:00", 0, 0, 0, "E"),
            october("03:15", "", 3, 0, "S"),
            october("03:30", 0, 4, 40, bits="010"),
            october("03:45", 33, 0, 0, bits="100"),
            october("04:15", 0, 5, 55, bits="001"),
            october("04:30", 0, 0, 0, ""),
            october("04:45", 20, 1, 40, bits="11"),
            october("05:00", 13, 2, 40),
            [1002, "2024-03-31 01:45:00", 0, 0, 0, "N", "000"],
            [1002, "2024-03-31 02:15:00", 0, 0, 99, "N", "0"],
            [1002, "2024-03-31 03:00:00", 0, 0, 0, "N", "0"],
            [1003, "2024-09-01 00:00:00", 7, 0, 0, "N", "0"],
            [1003, "2024-10-01 00:00:00", 7, 0, 0, "N", "0"],
        ]
        published, raw = self.publish_year(
            rows, [[1003, "avg_speed", "2024-10-01", "2024-11-01", "unsupported", "source-A"]])
        flow = published["1001", "2024-10", "traffic_intensity"]
        self.assertEqual([flow[key] for key in ("calendar_slots", "expected_slots", "observed_slots",
                                               "valid_zeros", "absent_row_slots", "unobserved_present_slots",
                                               "gap_count", "longest_gap_slots")],
                         ["2972", "12", "4", "3", "2", "6", "4", "3"])
        self.assertEqual(flow["longest_gap_start"], "2024-10-27 04:30:00")
        self.assertEqual(flow["valid_zero_ratio"], "0.75")
        speed = published["1001", "2024-10", "avg_speed"]
        self.assertEqual(speed["observed_slots"], "3")
        self.assertEqual(speed["unresolved_speed_zeros"], "4")
        self.assertEqual(speed["valid_zeros"], "0")
        flow = published["1002", "2024-03", "traffic_intensity"]
        self.assertEqual((flow["expected_slots"], flow["gap_count"], flow["split"]), ("2", "0", "validation"))
        unknown = published["1002", "2024-03", "avg_speed"]
        self.assertEqual((unknown["capability"], unknown["expected_slots"], unknown["unknown_capability_zeros"]),
                         ("unknown", "", "2"))
        self.assertEqual(published["1003", "2024-09", "avg_speed"]["capability"], "unknown")
        unsupported = published["1003", "2024-10", "avg_speed"]
        self.assertEqual((unsupported["capability"], unsupported["expected_slots"], unsupported["unsupported_zeros"]),
                         ("unsupported", "0", "1"))
        self.assertEqual(unsupported["evidence_source"], "source-A")
        self.assertEqual(published["1004", "2024-10", "avg_speed"]["raw_zero_ratio"], "")
        self.assertEqual(raw["key_duplicates"], 1)
        self.assertEqual(raw["excluded_clock"]["spring_nonexistent"]["source_rows"], 1)
        self.assertEqual(raw["excluded_clock"]["autumn_ambiguous"]["source_rows"], 1)

    def test_interpolation_bits_are_independent(self):
        flags = ["0", "000", "001", "010", "011", "100", "101", "110", "111"]
        rows = [[1001, f"2024-01-01 {i // 4:02d}:{i % 4 * 15:02d}:00", 0, 0, 40, "N", flag]
                for i, flag in enumerate(flags)]
        rows.append([1001, "2024-01-01 03:00:00", -1, 101, -1, "N", "0"])
        published, _ = self.publish_year(rows)
        for metric in profile.TRAFFIC[2:5]:
            self.assertEqual(published["1001", "2024-01", metric]["observed_slots"], "5")
        self.assertEqual(published["1001", "2024-01", "avg_speed"]["valid_zeros"], "0")

    def test_metadata_overlap_and_contradiction_are_rejected(self):
        declaration = [1001, "avg_speed", "2024-01-01", "2024-02-01", "unsupported", "source-B"]
        path = self.write_csv("capabilities.csv", METADATA_FIELDS, [declaration, declaration])
        with self.assertRaisesRegex(ValueError, "Overlapping"):
            load_capabilities(path, {1001})
        with self.assertRaisesRegex(ValueError, "contradicts"):
            self.publish_year([[1001, "2024-01-01 00:00:00", 0, 0, 30, "N", "0"]], [declaration])


if __name__ == "__main__":
    unittest.main()
