import unittest
from .handover import capacity

class Capacity(unittest.TestCase):
    def setUp(self):
        self.sample=dict(at=100,pending=0,pause_s=10,restart_s=10,reserve_s=5,monitors={},rates=[])
        for port,n in (("8767",7),("18767",8)):
            positions=[]
            for i in range(1,n+1):
                for p in range(3):
                    group=f"G{i:02}"
                    positions.append([group,p,5,5,0])
                    self.sample["rates"].append(dict(group=port+"/"+group,partition=p,begin=0,next=5,end=5,
                        arrival_rps=1,service_rps=3,oldest_age_s=0,ttl_s=60,retained_bytes=0,
                        limit_bytes=10000,write_Bps=10))
            self.sample["monitors"][port]=dict(positions=positions,alerts=[],stale=False)

    def test_worst(self):
        self.sample["rates"][-1]["ttl_s"]=40
        self.assertEqual(capacity(self.sample,101)["margin_s"],5)

    def test_stale(self):
        with self.assertRaises(ValueError):
            capacity(self.sample,200)

    def test_gap(self):
        self.sample["rates"].pop()
        with self.assertRaises(ValueError):
            capacity(self.sample,101)

    def test_fail_closed(self):
        for change in [dict(next=4),dict(next=6,end=6),dict(service_rps=1),dict(limit_bytes=40),dict(ttl_s=35)]:
            with self.subTest(change=change):
                self.setUp()
                self.sample["rates"][0].update(change)
                with self.assertRaises(ValueError):
                    capacity(self.sample,101)
