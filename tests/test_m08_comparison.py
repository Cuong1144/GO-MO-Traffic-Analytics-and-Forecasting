"""M11 discovers M08 reports by hour, never adding an archive to minute totals."""
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from M08 import sources
from M11 import comparison, store
from M14 import windows


class Comparison(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        path = Path(temp.name)/"test.sqlite"
        store.initialize(path)
        self.db = store.connect(path)
        self.addCleanup(self.db.close)
        self.start = datetime(2022,1,4,9,tzinfo=timezone.utc)
        self.stream = "sim_hour"
        self.version = "a"*64
        csv = "".join(f"1,2022-01-04 10:{m:02d}:00,60,10,25,N,0\n" for m in range(0,60,15))
        self.link = dict(stream_id=self.stream, hour="2022-01-04T10", source_version=sha256(csv.encode()).hexdigest(),
                         coverage_hash=sources.coverage_hash({"1":[[15,15,15]]*4}), sensor_count=1, interval_min=1,
                         unit="vehicles",policy=sources.POLICY,sensor_hash=sources.coverage_hash([1]))
        self.report = ("manifest_version,date_madrid,included_hours,clock_hour,metric,row_keys,original_slots,"
                       "source_interpolated_slots,model_slots,missing_slots,estimated_passages\n" +
                       "".join(f"{self.version},2022-01-04,10,10,{m},4,4,0,0,0,60\n"
                               for m in comparison.METRICS)).encode()
        self.meta = dict(schema_version=3,status="verified",analytics_input_version=self.version,
                         date_madrid="2022-01-04",included_hours=["10"],archive_run_id="run",
                         report_sha256={comparison.REPORT:sha256(self.report).hexdigest()})
        for i in range(60):
            stamp = (self.start+timedelta(minutes=i)).isoformat()
            meta = dict(stream=self.stream, event=stamp, day_madrid="2022-01-04", source="kafka",
                        marker=f"kafka:{i}",checksum="a"*64,quality={})
            store.apply_minute(self.db,meta,[(1,60,10,25)])

    def result(self):
        comparison.refresh(self.db)
        return comparison.comparisons(self.db,self.stream)[0]

    def test_appears_later_and_reloads_without_adding(self):
        seen = set()
        with patch.object(sources,"directories",side_effect=[[],[(1,"a")],[(1,"a")],[(1,"a")]]), \
             patch.object(sources,"get",side_effect=lambda p: self.report if p.endswith(".csv") else json.dumps(self.meta)), \
             patch.object(sources,"resolve",return_value={"10":self.link}):
            comparison.discover(self.db,seen)
            self.assertEqual(comparison.comparisons(self.db,self.stream),[])
            for cache in (seen,seen,set()):
                comparison.discover(self.db,cache)
                self.assertEqual(self.result()["delta"],0)
        self.assertEqual(self.db.execute("SELECT count(*) FROM verified_hour").fetchone()[0],1)
        self.assertEqual(self.db.execute("SELECT samples FROM observed_total WHERE sid=-1").fetchone()[0],60)

    def test_exclusions(self):
        for changes,state in [({"coverage_hash":"x"},"coverage"),({"unit":"vehicles/hour"},"unit"),
                              ({"source_version":"b"*64},"source"),({"policy":"other"},"policy"),
                              ({"hour":"2022-01-04T11"},"source"),({"interval_min":15},"source")]:
            with self.subTest(changes=changes):
                comparison.save(self.db,comparison.parse(self.meta,self.report,links={"10":dict(self.link,**changes)}))
                self.assertEqual(self.result()["state"],state)
                self.assertIsNone(self.result()["delta"])
        for field in ("interpolated","recovered"):
            s,t,v,summary = comparison.parse(self.meta,self.report,links={"10":self.link})[0]
            item = json.loads(summary)
            item["verified"]["avg_speed"].update({field:1,"original":3})
            comparison.save(self.db,[(s,t,v,json.dumps(item))])
            self.assertEqual(self.result()["state"],"quality")
            self.assertIsNone(self.result()["delta"])

    def test_only_complete_final_minute_advances(self):
        self.db.execute("CREATE TABLE m14_sample(branch,stream,sid,minute,step)")
        minute = int(self.start.timestamp()/60)
        comparison.save(self.db,comparison.parse(self.meta,self.report,links={"10":self.link}))
        for i in range(60):
            self.assertEqual(windows.confirmed_end(self.db,self.stream,minute+59),minute+59)
            self.db.execute("INSERT INTO m14_sample VALUES('G03',?,1,?,1)",(self.stream,minute+i))
        self.assertEqual(windows.confirmed_end(self.db,self.stream,minute+59),minute+60)

    def test_corrupt_or_unbound_legacy(self):
        with self.assertRaises(ValueError):
            comparison.parse(self.meta,self.report+b"x",links={"10":self.link})
        self.assertEqual(comparison.parse(self.meta,self.report,links={}),[])
        self.assertEqual(len(comparison.parse(self.meta,self.report,self.stream)),1)

