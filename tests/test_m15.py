from datetime import timedelta
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

import numpy as np

from M11 import store
from M13.events import instant
from M14.windows import quarter, DEFAULT_METADATA
from M15.window import Network
from M15.worker import flush
from M16.protocol import inspect


class Grid(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)/"test.sqlite"
        store.initialize(self.path)
        self.db = store.connect(self.path)
        self.addCleanup(self.db.close)
        self.model = SimpleNamespace(sensor_ids=np.array([7,1,2]), version="b"*64,
            history=12,horizon=12,predict_at=Mock(return_value=np.ones((12,3,2))))
        self.net = Network(self.db,self.model)
        self.start = instant("2022-01-01T07:15")
        self.stream = "history_a"

    def add(self,i,sid,p=0,meta=DEFAULT_METADATA,rate=None):
        stamp = self.start + timedelta(minutes=15*i)
        sample = dict(sid=sid,step=15,flow=sid+i if rate is None else rate,occ=0,speed=0,eid="a"*64)
        item = quarter(self.stream,int(stamp.timestamp())//60,[sample],0,meta)
        self.net.stage(item,str(sid).encode(),p,int(stamp.timestamp()*1000))

    def close(self,**kwargs):
        self.db.commit()
        return list(self.net.advance(self.stream,grace=60,**kwargs))

    def test_barrier_timeout_replay_and_late(self):
        self.add(0,1)
        self.add(3,1)
        self.add(3,7,1)
        self.assertEqual(self.close(now=2**34),[])  # replay ignores wall clock
        self.add(1,2,2)
        self.assertEqual(self.close(),[])  # all partitions present, still within grace
        self.add(2,2,2)
        self.assertEqual(len(self.close()),1)
        with self.assertRaisesRegex(ValueError,"Late"):
            self.add(0,7)
        with self.assertRaisesRegex(ValueError,"metadata"):
            self.add(3,2,meta="f"*64)
        with self.assertRaisesRegex(ValueError,"Conflicting"):
            self.add(3,1,rate=33)
        self.assertEqual(len(self.close(through=self.start.timestamp()+3600)),3)

    def test_gap_axis_overlap_and_retry(self):
        for i in reversed(range(13)):
            if i!=4:
                for sid in (1,2,7,88):
                    self.add(i,sid)
        self.add(12,7)
        results = self.close()
        self.assertEqual(results[-1]["outside"],1)
        self.assertEqual(results[-1]["missing_slots"],1)
        self.assertEqual(self.model.predict_at.call_count,2)
        first,second = [c.args[0] for c in self.model.predict_at.call_args_list]
        np.testing.assert_equal(first[0,:,0],[7,1,2])
        self.assertTrue(np.isnan(first[4]).all())
        np.testing.assert_equal(first[1:],second[:-1])
        self.assertEqual(self.close(),[])
        writer = Mock()
        writer.flush.return_value = 1
        with self.assertRaises(RuntimeError):
            flush(self.db,writer,"")
        rows = self.db.execute("SELECT payload FROM g05_out ORDER BY id").fetchall()
        self.assertEqual([inspect(json.loads(r[0])) for r in rows],[-1,0,-1,0])
        writer.flush.return_value = 0
        flush(self.db,writer,"")
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM g05_out").fetchone()[0],0)

    def test_coverage_and_live_deadline(self):
        self.stream = "sensor_live"
        for i in range(12):
            self.add(i,1)
        end = self.start.timestamp()+12*900
        self.assertEqual(len(self.close(now=end+59)),11)
        record, = self.close(now=end+60)
        self.assertEqual(record["state"],"coverage")
        self.assertAlmostEqual(record["coverage"],1/3)
        self.model.predict_at.assert_not_called()

    def test_madrid_dst(self):
        self.start = instant("2022-10-30T00:00")
        for i in range(12):
            for sid in (1,2,7):
                self.add(i,sid)
        self.assertEqual(self.close()[-1]["state"],"madrid")
        self.model.predict_at.assert_not_called()
