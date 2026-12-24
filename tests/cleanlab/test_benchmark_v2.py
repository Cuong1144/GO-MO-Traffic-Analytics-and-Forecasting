"""Check published benchmark artifacts without the private WSL receipts."""
import csv
import re
import unittest
from pathlib import Path
from statistics import median
from xml.etree import ElementTree

BASE = Path(__file__).resolve().parents[2] / "benchmarks"


class BenchmarkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with (BASE/"runs.csv").open(encoding="utf8", newline="") as f:
            cls.rows = list(csv.DictReader(f))
        cls.report = (BASE/"README.md").read_text(encoding="utf8")

    def test_totals_and_rates(self):
        self.assertEqual(len(self.rows), 5)
        self.assertEqual(len({r["stream"] for r in self.rows}), 5)
        for row in self.rows:
            duration = float(row["elapsed_s"])
            phases = ("raw_s", "speed_s", "forecast_archive_s", "batch_phase_s", "publish_verify_s")
            self.assertAlmostEqual(sum(float(row[k]) for k in phases), duration, places=5)
            self.assertAlmostEqual(float(row["records_s"]), int(row["records"])/duration, places=5)
            self.assertAlmostEqual(float(row["replay_x"]), 10800/duration, places=5)
            self.assertEqual(sum(int(row[f"raw_p{p}"]) for p in range(3)), int(row["records"]))
            self.assertLess(float(row["m17_s"]), duration)
            self.assertEqual(int(row["end_lag"]), 0)
        for field in ("records", "forecasts", "samples", "during_batch"):
            self.assertIn(f'{sum(int(r[field]) for r in self.rows):,}'.replace(",", "."), self.report)

    def test_report_and_chart(self):
        svg = ElementTree.parse(BASE/"timings.svg")
        text = " ".join(svg.getroot().itertext())
        for row in self.rows:
            self.assertIn(row["run"], text)
            self.assertIn(f'{float(row["elapsed_s"]):.1f} s'.replace(".", ","), text)
        fields = ("elapsed_s", "records_s", "replay_x", "w1_p95_ms", "inference_ms", "api_p95_ms")
        summary = {f:median(float(r[f]) for r in self.rows) for f in fields}
        for row in self.rows + [summary]:
            key = row.get("run", "Trung vị")
            line = next(l for l in self.report.splitlines() if l.startswith("|") and key in l)
            cells = [s.strip() for s in line.strip("|").split("|")][2:]
            for cell,field,digits in zip(cells,fields,(1,0,2,1,1,2),strict=True):
                value = float(cell.strip("*×").replace(".", "").replace(",", "."))
                self.assertEqual(value, round(float(row[field]), digits), (key,field))
        for link in re.findall(r"\]\(([^)]+)\)", self.report):
            self.assertTrue((BASE/link.split("#")[0]).is_file(), link)
