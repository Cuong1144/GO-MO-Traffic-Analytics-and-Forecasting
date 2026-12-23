"""No writes to the serving store. Faults are injected into the isolated reader."""
from concurrent.futures import ThreadPoolExecutor
from itertools import product
import sqlite3
import unittest
from unittest.mock import MagicMock, patch

from .candidate import Rows, Snapshot, serve
from .pilot import Pilot, RECENT, LATEST, DAILY, FORECAST

MYSQL = dict.fromkeys(serve.FEATURES,"mysql")


class CacheTests(unittest.TestCase):
    def setUp(self):
        self.db = MagicMock()
        self.cursor = self.db.cursor.return_value.__enter__.return_value
        self.cursor.fetchone.return_value = (2,)
        self.reader = Snapshot()
        self.connect = patch.object(serve,"connect",return_value=self.db).start()
        self.render = patch.object(serve,"render",side_effect=lambda *a,mysql_reader,**kw:
                                   mysql_reader.execute("SELECT ?",(a[-1],))).start()
        self.execute = patch.object(serve.Reader,"execute",side_effect=lambda sql,v: [(v[0],)]).start()
        self.addCleanup(patch.stopall)

    def read(self, sensor=42):
        return self.reader(MYSQL,None,"test",2,sensor)

    def test_sensor_arguments_and_fresh_lists(self):
        self.read().clear()
        self.assertEqual(self.read(43),[(43,)])
        self.assertEqual(self.read(),[(42,)])
        self.assertEqual(self.execute.call_count,2)
        self.assertEqual(self.render.call_count,3)
        self.assertEqual(self.db.rollback.call_count,3)
        self.assertEqual(self.cursor.fetchone.call_count,3)

    def test_new_publication(self):
        self.read()
        self.cursor.fetchone.return_value = (3,)
        self.execute.side_effect = lambda *a: [(99,)]
        self.assertEqual(self.read(),[(99,)])
        self.assertEqual(self.reader.rows.gen,3)

    def test_no_publication(self):
        self.read()
        self.cursor.fetchone.return_value = None
        with self.assertRaises(ValueError):
            self.read()
        self.assertFalse(self.reader.rows.entries)
        self.db.close.assert_called_once()

    def test_lost_connection(self):
        self.read()
        self.cursor.fetchone.side_effect = OSError("offline")
        with self.assertRaises(OSError):
            self.read()
        self.cursor.fetchone.side_effect = None
        self.assertEqual(self.read(),[(42,)])
        self.assertEqual(self.execute.call_count,2)
        self.assertEqual(self.connect.call_count,2)

    def test_lru_and_size(self):
        rows = Rows(limit=2)
        rows.bind(2,serve.Reader(self.db))
        for sensor in (1,2,1,3,1):
            rows.execute("SELECT ?",(sensor,))
        self.assertEqual((rows.evictions,rows.hits),(1,2))
        self.assertNotIn(("SELECT ?",(2,)),rows.entries)
        rows = Rows(budget=1)
        rows.bind(2,serve.Reader(self.db))
        self.assertEqual(rows.execute("SELECT ?",(1,)),[(1,)])
        self.assertFalse(rows.entries)

    def test_concurrent_requests(self):
        with ThreadPoolExecutor(4) as pool:
            values = list(pool.map(self.read,[1,2]*20))
        self.assertEqual(values,[[(1,)],[(2,)]]*20)
        self.assertEqual(self.execute.call_count,2)
        self.assertEqual(self.db.rollback.call_count,40)

    def test_mixed_route_uses_original(self):
        self.render.side_effect = None
        cfg = dict(MYSQL,forecast="sqlite")
        self.reader(cfg,None,"test",2,1)
        self.render.assert_called_once_with(cfg,None,"test",2,1)
        self.connect.assert_not_called()


class ReadAheadTests(unittest.TestCase):
    def setUp(self):
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.executescript("""
            CREATE TABLE observation(stream,sid,flow,occupancy,speed,event);
            INSERT INTO observation VALUES ('s',1,0,NULL,42,'2022-01-01T01:00:00+00:00'),
                                           ('s',2,9,8,3,'2022-01-01T00:59:00+00:00');
            CREATE TABLE observed_total(stream,day,sid,samples,flow_sum,flow_n,occupancy_sum,
                                          occupancy_n,speed_sum,speed_n);
            INSERT INTO observed_total VALUES ('s','day',1,1,0,1,0,0,42,1);
            CREATE TABLE forecast_point(id,sid,horizon,target,flow,occupancy);
            INSERT INTO forecast_point VALUES ('f',1,1,'target',0,7);
        """)
        self.end = "2022-01-01T01:00:00+00:00"
        self.pilot = Pilot(db,"s","f","day",self.end,mysql=False)

    def test_fields_and_missing(self):
        rows = self.pilot.get(RECENT,("s",1,"2022-01-01T00:01:00+00:00",self.end))
        self.assertIsNone(rows[0]["occupancy"])
        self.assertEqual(rows[0]["flow"],0)
        self.assertEqual(self.pilot.get(LATEST,("s",1)).fetchone(),rows[0])
        self.assertEqual(self.pilot.get(DAILY,("s","day",1))[0]["speed_sum"],42)
        self.assertEqual(self.pilot.get(FORECAST,("f",1))[0]["target"],"target")

    def test_uncovered_queries_fall_through(self):
        for sql,args in [(LATEST,("s",2)),(LATEST,("other",1)),(FORECAST,("new",1)),
                         (DAILY,("s","yesterday",1)),(RECENT,("s",1,"earlier",self.end)),
                         (LATEST+" OFFSET 1",("s",1))]:
            self.assertIsNone(self.pilot.get(sql,args))

    def test_advance_removes_projection(self):
        rows = Rows()
        db = MagicMock()
        rows.bind(2,db)
        rows.pilot = self.pilot
        self.assertEqual(rows.execute(LATEST,("s",1))[0]["flow"],0)
        db.execute.assert_not_called()
        rows.bind(3,db)
        db.execute.return_value = []
        self.assertEqual(rows.execute(LATEST,("s",1)),[])
        db.execute.assert_called_once()
        self.assertIsNone(rows.pilot)


class IntegrationTests(unittest.TestCase):
    def test_frozen_readers(self):
        # Exercise all eight combinations in memory, without writing P2 readers.json.
        from lambda2.p2.verify import stable, difference
        from .common import STREAM, base, p4
        base.guard()
        password = (base.STATE/"read.secret").read_text()
        args = (p4.p3.REF,password,p4.p3.reference["generation"],STREAM,1001,1001,None,STREAM)
        reader = Snapshot()
        self.addCleanup(reader.close)
        reference = stable(serve.render(dict.fromkeys(serve.FEATURES,"sqlite"),*args))
        for modes in product(("mysql","sqlite"),repeat=3):
            cfg = dict(zip(serve.FEATURES,modes))
            difference(reference,stable(serve.render(cfg,*args)),str(modes))
            difference(reference,stable(reader(cfg,*args)),str(modes))
        self.assertEqual(reader.reads,1)


if __name__=="__main__":
    unittest.main(verbosity=2)
