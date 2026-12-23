"""Offline safety checks. No WSL services or network access required."""
from collections import namedtuple
from contextlib import closing
from datetime import datetime
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

from lambda2 import baseline, guard, routing as p, restore


class Recovery(unittest.TestCase):
    def test_backup_open_wal(self):
        with TemporaryDirectory() as tmp:
            source, target = (Path(tmp)/n for n in ("live.sqlite", "saved.sqlite"))
            with closing(sqlite3.connect(source)) as live:
                live.execute("PRAGMA journal_mode=WAL")
                live.execute("CREATE TABLE m14_queue(payload)")
                live.execute("INSERT INTO m14_queue VALUES(1)")
                live.commit()
                live.execute("INSERT INTO m14_queue VALUES(2)")
                self.assertEqual(restore.backup(source,target)["pending"], {"m14_queue":1})
                live.commit()
                with closing(sqlite3.connect(target)) as db:
                    self.assertEqual(db.execute("SELECT * FROM m14_queue").fetchall(),[(1,)])
                with self.assertRaises(FileExistsError):
                    restore.backup(source,target)

    def test_unsafe_positions(self):
        rows = [dict(branch=g,partition=i,begin=0,end=4,local_next=3,committed=3,alerts=[])
                for g in list(p.INPUTS)[:7] for i in range(3)]
        self.assertEqual(restore.offsets(rows),[])
        for change in (dict(begin=4),dict(end=2),dict(local_next=1),dict(committed=None)):
            self.assertEqual(len(restore.offsets([{**rows[0],**change}]+rows[1:])),1)
        with self.assertRaises(ValueError):
            restore.offsets(rows[1:]+[rows[-1]])

    def test_percentiles(self):
        self.assertEqual(baseline.stats(range(1,101)),dict(n=100,p50=50,p95=95,p99=99))
        self.assertIsNone(baseline.stats([])["p99"])

    def test_shutdown_evidence_is_required(self):
        stamp = int(datetime(2026,12,16,0,13,57).timestamp()*1000)
        rows = [dict(branch=g,partition=i,begin=0,end=4,local_next=4,committed=4,alerts=[])
                for g in list(p.INPUTS)[:7] for i in range(3)]
        saved = dict(at_ms=stamp-500,partitions=rows,alerts=[],faults=[],unavailable=[])
        error = dict(at_ms=stamp+1200,reason="NOT_LEADER_FOR_PARTITION Failed to get watermark offsets")
        current = dict(saved,faults=[error])
        log = ["[2026-12-16 00:13:57,000] INFO Terminating process due to signal SIGTERM"]
        self.assertEqual(guard.explain(saved,current,log)["last_clean_ms"],stamp-500)
        with self.assertRaises(ValueError):
            guard.explain(saved,current,[])
        with self.assertRaises(ValueError):
            guard.explain(saved,dict(current,faults=[dict(error,reason="SQL failure")]),log)
        with self.assertRaises(ValueError):
            guard.explain(saved,dict(current,faults=[dict(error,at_ms=stamp-1)]),log)
        with self.assertRaises(ValueError):
            guard.explain(saved,dict(current,partitions=[dict(rows[0],end=6)]+rows[1:]),log)


class Lifecycle(unittest.TestCase):
    def test_owner_matches_pid_topic_and_every_partition(self):
        parts = [SimpleNamespace(topic=p.TOPICS["RAW"],partition=i) for i in range(3)]
        owner = SimpleNamespace(client_id="gomo-G02-123",assignment=SimpleNamespace(topic_partitions=parts))
        group = SimpleNamespace(state=SimpleNamespace(name="STABLE"),members=[owner])
        self.assertTrue(p.owns(group,"G02",123))
        self.assertFalse(p.owns(group,"G02",124))
        parts[0].topic = "gomo.traffic.raw"
        self.assertFalse(p.owns(group,"G02",123))
        parts.pop(0)
        self.assertFalse(p.owns(group,"G02",123))
        group.members.append(owner)
        self.assertFalse(p.owns(group,"G02",123))

    def test_views_and_shared_workers(self):
        self.assertEqual(p.refs(["view"]), {"M11":1})
        self.assertEqual(p.refs(["live","live"]), p.refs(["live"]))
        self.assertEqual(p.refs(["live","forecast"])["G02"],2)
        self.assertTrue(p.refs(["live"])["G04"])
        self.assertFalse(p.refs(["live"])["G05"])
        self.assertGreater(p.refs(["full"])["kafka"],1)
        self.assertNotIn("G08",p.refs(["full"]))
        self.assertNotIn("G01",p.refs(["batch","recovery"]))
        self.assertNotIn("M11",p.refs(["batch","recovery"]))
        self.assertEqual(set(p.ORDER),set(p.STOP)-{"G08"})
        self.assertLess(p.STOP.index("G05"),p.STOP.index("G06"))
        self.assertLess(p.STOP.index("G02"),p.STOP.index("G04"))
        for n in p.STOP:
            self.assertTrue(p.unit(n).startswith("gomo-v2-"))
        for n in ("gomo-kafka","gomo-stack-g01","mysql","*"):
            with self.assertRaises(ValueError):
                p.unit(n)

    def test_monitor(self):
        rows = [dict(lag=0,alerts=[]) for _ in range(3)]
        need = p.refs(["full"])
        self.assertEqual(p.state("G08",need,False,rows),"scheduled")
        self.assertEqual(p.state("G01",{},False,rows),"off")
        self.assertEqual(p.state("G05",need,True,rows,True),"warming_w3")
        self.assertEqual(p.state("G05",need,True,rows,False),"ready")
        self.assertEqual(p.state("G07",need,True,rows,degraded=True),"degraded")
        self.assertEqual(p.state("G01",need,False,rows),"error")
        rows[0]["lag"] = 1
        self.assertEqual(p.state("G03",need,True,rows),"catching_up")
        rows[0]["alerts"] = ["retention_gap"]
        self.assertEqual(p.state("G03",need,True,rows),"error")

    def test_fail_closed_producer(self):
        Route = namedtuple("Route", "module group_id topic")
        old = {k:v.replace(".v2.",".") for k,v in p.TOPICS.items()}
        sent = []
        clients = SimpleNamespace(**old, TOPICS=dict.fromkeys(old.values()),
                  producer=lambda: SimpleNamespace(produce=lambda t,**kw: sent.append(t)),
                  GROUPS={g: Route("V1","old",old[k]) for g,k in p.INPUTS.items() if g!="G08"}, Route=Route)
        p.bind(clients)
        writer = clients.producer()
        for name in old.values():
            with self.assertRaises(ValueError):
                writer.produce(name)
        self.assertFalse(sent)
        writer.produce(clients.RAW)
        self.assertEqual(sent,["gomo.v2.traffic.raw"])
        self.assertEqual(len(clients.GROUPS)*3,24)
        for g,r in clients.GROUPS.items():
            self.assertTrue(r.group_id.startswith("gomo-v2-"))
            self.assertIn(r.topic, p.TOPICS.values())
            self.assertTrue(p.DB[g].is_relative_to(p.BASE))
        self.assertNotEqual(p.PORT,8767)
        self.assertEqual(p.HDFS,"/gomo/v2")


if __name__=="__main__":
    unittest.main()
