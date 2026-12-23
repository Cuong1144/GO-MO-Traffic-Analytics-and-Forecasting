"""Offline negative tests. No Kafka or WSL required."""
import sqlite3
import unittest
from .acceptance import BRANCHES,monitor_check
from .display import build
from . import ledger


class SchedulerTest(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.key = ("s","v",1)
        self.periods = ["10","11","12","DAY"]
        self.assertEqual(ledger.schedule(self.db,self.key,self.periods),4)

    def test_crash_between_markers(self):
        self.assertEqual(ledger.claim(self.db,self.key),4)
        self.assertEqual(ledger.confirm(self.db,self.key,"10","a",7),1)
        self.assertEqual(ledger.schedule(self.db,self.key,self.periods),0)
        self.assertEqual(ledger.claim(self.db,self.key),3)
        self.assertEqual(ledger.confirm(self.db,self.key,"10","a",7),0)
        for k in self.periods[1:]:
            ledger.confirm(self.db,self.key,k,"b",10)
        self.assertEqual(ledger.claim(self.db,self.key),0)
        self.assertEqual([j["attempts"] for j in ledger.jobs(self.db,self.key)],[1,2,2,2])

    def test_repeat_period(self):
        self.assertRaises(ValueError,ledger.schedule,self.db,self.key,["a","a"])

    def test_unclaimed_or_unknown(self):
        for k in ("11","13"):
            self.assertRaises(ValueError,ledger.confirm,self.db,self.key,k,"a",7)

    def test_rewritten_marker(self):
        ledger.claim(self.db,self.key)
        ledger.confirm(self.db,self.key,"10","a",7)
        for hash_,at in (("a",8),("b",7)):
            self.assertRaises(ValueError,ledger.confirm,self.db,self.key,"10",hash_,at)

    def test_version_isolation(self):
        for key in [("s","v",2),("s","next",1),("s2","v",1)]:
            self.assertEqual(ledger.schedule(self.db,key,self.periods),4)
        self.assertEqual(ledger.claim(self.db,self.key),4)

    def test_incompatible_page(self):
        self.assertRaises(ValueError,build,b"<html></html>")


class MonitoringTest(unittest.TestCase):
    def setUp(self):
        self.samples,self.fixes = [],[]
        for seq in range(3):
            rows = []
            for g,topic in BRANCHES.items():
                for p in range(3):
                    rows.append(dict(branch=g,partition=p,group="id-"+g,topic="gomo.id."+topic,
                        begin=0,committed=int(seq==2),end=int(seq>0),cursor=int(seq==2),
                        lag=int(seq==1),alerts=[],retention_ms=100000,retention_bytes=10000,
                        oldest_unread_ms=15 if seq==1 else None,unread_bytes_upper=10))
            self.samples.append(dict(seq=seq,at_ms=1000+5000*seq,stream="sim_id",partitions=rows,
                windows=[],faults=[],alerts=[],unavailable=[],m07=dict(state="waiting")))
        self.row = self.samples[1]["partitions"][0]

    def check_log(self):
        return monitor_check(self.samples,"sim_id",{k:[1,1,1] for k in BRANCHES.values()},self.fixes)

    def test_ok(self):
        self.assertEqual(self.check_log()["positions"],24)

    def test_bad_group(self):
        self.row["group"] = "legacy"
        self.assertRaises(ValueError,self.check_log)

    def test_missing_partition(self):
        self.samples[1]["partitions"].pop()
        self.assertRaises(ValueError,self.check_log)

    def test_extra_delay(self):
        self.samples[-1]["at_ms"]+=60001
        self.assertRaises(ValueError,self.check_log)

    def test_uncommitted(self):
        self.samples[-1]["partitions"][0].update(committed=0,cursor=0,lag=1)
        self.assertRaises(ValueError,self.check_log)

    def test_missing_age(self):
        self.row.update(oldest_unread_ms=None,alerts=["unknown_age"])
        self.samples[1]["alerts"]=["G01:unknown_age"]
        self.assertRaises(ValueError,self.check_log)
        self.fixes.append(dict(seq=1,branch="G01",partition=0,offset=1,timestamp=5990,age_ms=10))
        self.assertRaises(ValueError,self.check_log)
        self.fixes[0]["offset"]=0
        self.assertEqual(self.check_log()["ages_recovered"],1)

    def test_alert(self):
        self.samples[0]["alerts"].append("other")
        self.assertRaises(ValueError,self.check_log)

    def test_retention(self):
        self.row["oldest_unread_ms"]=81000
        self.assertRaises(ValueError,self.check_log)
