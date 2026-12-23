from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from M11 import store
from M13.events import instant, event, encode, sensor_events
from M14 import worker, windows
from M14.clean import clean


class Windows(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        path = Path(tmp.name)/"test.sqlite"
        store.initialize(path)
        self.db = store.connect(path)
        self.addCleanup(self.db.close)
        worker.initialize(self.db)
        self.start = instant("2022-01-01T10:00")
        self.minute = int(self.start.timestamp())//60

    def item(self, i=0, readings=(0,0,0), error="N", flags="0"):
        raw = event("sensor","demo",7,self.start+timedelta(minutes=i),1,readings,error,flags)
        raw["ingested_at"] = self.start.isoformat()
        return raw

    def test_quality(self):
        for fields, bits, expected in [((0,0,0),"0",(0,0,None)), ((20,10,30),"010",(20,None,30)),
                                       ((None,101,-1),"0",(None,None,None))]:
            item = clean(self.item(readings=fields,flags=bits), b"7")
            self.assertEqual(tuple(item[k] for k in windows.FIELDS),expected)
            for name in windows.FIELDS:
                self.assertEqual(bool(item["quality"][name]["reasons"]), item[name] is None)
        for error in ("E","S",None):
            self.assertIsNone(clean(self.item(error=error), b"7")["traffic_intensity"])
        for change in ({"schema_version":2},{"event_id":"bad"},{"sensor_id":-1},{"interval_min":0}):
            with self.assertRaises(ValueError):
                clean(dict(self.item(), **change), b"7")
        with self.assertRaises(ValueError):
            clean(self.item(), b"7", {42})

    def test_counts(self):
        row = self.item(readings=[3,0,40])
        row["units"] = dict(row["units"], traffic_intensity="vehicles")
        row["observation_seconds"] = 30
        row = dict(next(sensor_events([encode(row)], "demo")), ingested_at=row["ingested_at"])
        self.assertEqual(clean(row,b"7")["traffic_intensity"],360)
        from M16.raw import observed
        self.assertEqual(observed(row)[0],360)

    def test_w1_slide(self):
        for i in range(6):
            item = clean(self.item(i,(i,i,0),flags="010" if i==1 else "0"),b"7")
            worker.accept(self.db,"G03",encode(item),b"7")
        self.db.commit()
        for minute, mean, occ in [(5,2,4),(6,3,4)]:
            windows.close(self.db,"G03",None,through=("sensor_demo",self.minute+minute))
            data = store.observed(self.db,"sensor_demo",7)
            w = data["sensor"]["windows"]["5"]
            self.assertEqual(w["flow"]["mean"],mean)
            self.assertEqual(w["occupancy"]["valid"],occ)
            self.assertEqual(w["speed"]["valid"],0)
            self.assertEqual(w["received"],5)

    def test_w2_wait_late_and_coverage(self):
        emit = []
        for i in (14,0,1):
            row = clean(self.item(i,(i,20,10)),b"7")
            windows.stage(self.db,"G04",row)
            windows.stage(self.db,"G04",row)
        self.db.commit()
        for m in (15,16,17,18):
            windows.close(self.db,"G04",emit.append,grace=2,threshold=0.3,
                          through=("sensor_demo",self.minute+m))
            self.assertEqual(len(emit),int(m>=17))
        self.assertEqual(emit[0]["event_time"],self.start.isoformat())
        self.assertEqual(emit[0]["coverage"]["traffic_intensity"],0.2)
        self.assertIsNone(emit[0]["traffic_intensity"])
        with self.assertRaisesRegex(ValueError,"late_after_close"):
            windows.stage(self.db,"G04",clean(self.item(8),b"7"))

    def test_complete_grid_waits_for_partition_and_seals_last_minute(self):
        self.db.execute("INSERT INTO m14_grid VALUES('sensor_demo',?,?,'[7]')",
                        (self.minute,self.minute+15))
        outputs=[]
        for minutes in (range(1,15),[0],[0]):
            for i in minutes:
                row=clean(self.item(i,(i,20,10)),b"7")
                for group in ("G03","G04"):
                    windows.stage(self.db, group, row)
            self.db.commit()
            windows.close(self.db,"G03",None)
            windows.close(self.db,"G04",outputs.append)
            expected=0 if 0 not in minutes else 15
            self.assertEqual(self.db.execute("SELECT count(*) FROM minute_batch").fetchone()[0],expected)
            self.assertEqual(len(outputs),expected//15)
        self.assertEqual(outputs[0]["received"],15)
        self.assertEqual(store.observed(self.db,"sensor_demo",7)["day_metrics"]["samples"],15)

    def test_concurrent_dashboard_commit_between_batches(self):
        for i in range(3):
            windows.stage(self.db,"G03",clean(self.item(i),b"7"))
        self.db.commit()
        other = store.connect(self.db.execute("PRAGMA database_list").fetchone()[2])
        self.addCleanup(other.close)
        def publish(*args):
            with other:
                other.execute("INSERT OR REPLACE INTO w3_progress VALUES('test','{}')")
            return store.apply_minute(*args)
        with patch.object(windows,"apply_minute",side_effect=publish):
            windows.close(self.db,"G03",None)
        self.assertEqual(self.db.execute("SELECT count(*) FROM minute_batch").fetchone()[0],2)

    def test_upcoming(self):
        import json
        summary = json.dumps(dict(origin_madrid="2022-01-01 10:00:00",published_utc="2022-01-01T09:15:00+00:00"))
        self.db.execute("INSERT INTO forecast_release VALUES('a','m','o','c','r','p',?)",(summary,))
        for minute in (15,30):
            self.db.execute("INSERT INTO forecast_point VALUES('a',7,?,?,1,2)",(minute,f"2022-01-01 10:{minute}:00"))
        with patch.object(store,"datetime",wraps=datetime) as clock:
            clock.now.return_value = self.start+timedelta(minutes=15)
            result = store.forecast(self.db,7)
        self.assertEqual(len(result["sensor"]["points"]),2)
        self.assertEqual([p["horizon"] for p in result["upcoming"]["points"]],[30])
