import tempfile
import unittest
import json
from pathlib import Path
from .ledger import Ledger,STEPS,validate
from .observe import wait_w1


def proof(f="W1",minute=60):
    part = dict(begin=0,next=12,end=12,arrival=1,service=2,age=0,reserve=10,ttl=60,bytes=0,limit=100)
    return dict(stream="pilot",feature=f,from_minute=minute,watermark=minute-1,digest="D",keys=5,ids=["1"],
                snapshot="S",checkpoint="C",release="R",reference="test",pending=0,open=[],faults=[],
                partitions={str(p):dict(part) for p in range(3)})


class Cases(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)/"log.sqlite"
        self.b = Ledger(self.path,"pilot","replay")

    def move(self,f="W1",g=0,t=60,owner="v2",**kw):
        p = dict(proof(f,t),**kw)
        return self.b.change(g,f,t,owner,p,p,"test")

    def test_cas(self):
        self.move()
        with self.assertRaisesRegex(ValueError,"stale"):
            self.move()
        self.assertEqual(Ledger(self.path,"pilot","replay").read()[0],1)

    def test_order(self):
        for step in STEPS[1:]:
            with self.assertRaisesRegex(ValueError,"previous"):
                self.move(step)
        self.assertEqual(self.b.read()[0],0)

    def test_late(self):
        self.move()
        self.assertEqual(self.b.read(minute=59)[1]["W1"],"v1")
        self.assertEqual(self.b.read(minute=60)[1]["W1"],"v2")
        self.assertEqual(self.b.read("other")[1]["W1"],"v1")

    def test_corruption(self):
        p = proof()
        for k,v in (("checkpoint","X"),("snapshot","Z"),("keys",0),("digest","changed"),("ids",[])):
            with self.assertRaises(ValueError):
                validate(p,dict(p,**{k:v}))
        for patch in (dict(pending=1),dict(open=[1]),dict(faults=[1]),dict(keys=0),dict(partitions={})):
            with self.assertRaises(ValueError):
                self.move(**patch)

    def test_capacity(self):
        for patch in (dict(service=1),dict(end=70),dict(next=13),dict(age=51),dict(bytes=100)):
            p = proof()
            p["partitions"]["2"].update(patch)
            with self.assertRaises(ValueError):
                validate(p,p)

    def test_scope(self):
        with self.assertRaises(ValueError):
            self.move(stream="other")
        with self.assertRaises(ValueError):
            self.move(from_minute=30)
        with self.assertRaises(ValueError):
            self.move("G06",t=59)
        with self.assertRaises(ValueError):
            Ledger(self.path,"pilot","wall")

    def test_history(self):
        self.move()
        for patch in (dict(ids=[]),dict(watermark=56),dict(snapshot="X"),dict(checkpoint="X")):
            with self.assertRaises(ValueError):
                self.move(g=1,t=61,owner="v1",**patch)
        self.move(g=1,t=62,owner="v1")
        self.assertEqual(self.b.read(minute=61)[1]["W1"],"v2")
        self.assertEqual(self.b.read()[1]["W1"],"v1")

    def test_freeze(self):
        self.move()
        self.b.freeze(1,"W1","unrepresentable correction")
        with self.assertRaises(ValueError):
            self.move(g=1,owner="v1")
        with self.assertRaises(ValueError):
            self.b.checkpoint(1,"W1",{})
        self.b.checkpoint(1,"other",{})

    def test_measured(self):
        self.b = Ledger(self.path.with_name("wall"),"pilot","wall")
        self.move()
        with self.assertRaisesRegex(ValueError,"too early"):
            self.b.approve(1,"W1",dict(verified=True,errors=0,minutes=60,hour_boundary=True,observed_s=3600))

    def test_insufficient(self):
        self.move()
        for data in (dict(minutes=59,hour_boundary=True),dict(minutes=60,hour_boundary=False)):
            with self.assertRaises(ValueError):
                self.b.approve(1,"W1",dict(verified=True,errors=0,**data))
        with self.assertRaisesRegex(ValueError,"previous"):
            self.move("G06",g=1)

    def test_follow(self):
        out = self.path.parent
        doc = dict(clock="wall",run=out.name,status="PASS",observed_s=3600,minutes=60,errors=0,hour_boundary=True)
        for changes in (dict(clock="replay"),dict(run="another"),dict(status="HOLD"),dict(minutes=59),
                        dict(errors=1),dict(observed_s=3599),dict(hour_boundary=False)):
            (out/"02-w1.json").write_text(json.dumps(dict(doc,**changes)))
            with self.assertRaises(ValueError):
                wait_w1(out)
        (out/"02-w1.json").write_text(json.dumps(doc))
        wait_w1(out)
        (out/"02-aligned.json").touch()
        with self.assertRaises(ValueError):
            wait_w1(out)
        (out/"stop").touch()
        with self.assertRaises(RuntimeError):
            wait_w1(out)
