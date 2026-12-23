from hashlib import sha256
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from .budget import available
from .ledger import Ledger,STEPS,verify_catalog,verify_timers
from .recheck import verify_receipts
from .timing import handoffs


def archive_example():
    ids = list("abcde")
    old = {k:dict(id=k,store="v1",sha=k*64) for k in ids}
    index = dict(v1=old,v2=dict(old,e=dict(old["e"],store="v2")))
    data = (json.dumps(index,sort_keys=True,separators=(",",":"))+"\n").encode()
    return index,dict(ids=ids,forecast_id="e",retained_ids=5,sha="e"*64,catalog_sha=sha256(data).hexdigest())


class Publication(unittest.TestCase):
    def test_routing(self):
        index,evidence = archive_example()
        verify_catalog(index,evidence,evidence)
        with self.assertRaisesRegex(ValueError,"digest"):
            verify_catalog(index,dict(evidence,sha="0"*64),evidence)
        index["v2"]["a"] = dict(index["v1"]["a"],store="v2")
        with self.assertRaisesRegex(ValueError,"routing"):
            verify_catalog(index,evidence,evidence)
        del index["v2"]["a"]
        with self.assertRaisesRegex(ValueError,"coverage"):
            verify_catalog(index,evidence,evidence)

    def test_foreign(self):
        with TemporaryDirectory() as temp:
            book = Ledger(Path(temp)/"test.sqlite","pilot","replay")
            index,_ = archive_example()
            for name in ("Batch-M08","G07"):
                book.checkpoint(0,name,index)
            self.assertEqual(book.read("pilot",with_catalog=True)[3],index["v1"])
            self.assertEqual(book.read("other",with_batch=True,with_catalog=True)[3:],(None,None))

    def test_worker_reuse(self):
        receipts = [c*32 for c in "abcd"]
        evidence = dict(timers=receipts,attempts=[1,2,1])
        verify_timers(evidence)
        for patch in (dict(timers=receipts[:3]),dict(timers=receipts[:3]+receipts[:1]),
                      dict(timers=receipts[:3]+["invalid"]),dict(attempts=[1,1,1])):
            with self.assertRaises(ValueError):
                verify_timers(dict(evidence,**patch))

    def test_receipt_history(self):
        jobs = dict(timers=list("abcd"),generation=7,markers={"60":5,"120":8,"180":11})
        receipts = [dict(index=i,token=str(i),invocation=key,gen=7,start=60,
                    markers=dict(list(jobs["markers"].items())[:i+1])) for i,key in enumerate(jobs["timers"])]
        verify_receipts(jobs,60,receipts)
        for patch in (dict(index=2),dict(invocation="b"),dict(gen=6),dict(token="0"),dict(start=0),
                      dict(markers=dict(jobs["markers"],**{"120":15}))):
            with self.assertRaises(ValueError):
                verify_receipts(jobs,60,receipts[:3]+[dict(receipts[-1],**patch)])

    def test_pressure(self):
        live = dict(started=0,at=62,minutes=2,seconds=1,errors=[])
        self.assertTrue(available(78,0,live,False))
        self.assertFalse(available(78,5,live,False))
        self.assertFalse(available(78,5,live,True))
        for now in (60,69,108,120,138):
            self.assertFalse(available(now,0,live,False))
        for patch in (dict(seconds=6),dict(minutes=1),dict(errors=["M17"])):
            self.assertFalse(available(78,0,dict(live,**patch),False))

    def test_monitors(self):
        rows = [dict(feature=f,generation=g,decision="continue",
                     positions={port:[["branch",p,g,g,0] for p in range(n)]
                                for port,n in (("8767",21),("18767",24))})
                for g,f in enumerate(STEPS,1)]
        self.assertEqual(handoffs(rows,True)["partitions"],45)
        self.assertEqual(handoffs(rows[1:],True)["generations"],list(range(2,8)))
        self.assertEqual(handoffs(rows[:3])["generations"],[1,2,3])
        for missing in (rows[:-1],rows[2:],rows[:3]+rows[4:]):
            with self.assertRaises(ValueError):
                handoffs(missing,True)
        for cursor in (["branch",0,1,1,0],["branch",0,7,8,1],["other",0,7,7,0],
                       ["branch",1,7,7,0],["branch",0,None,None,0]):
            rows[-1]["positions"]["8767"][0] = cursor
            with self.assertRaises(ValueError):
                handoffs(rows,True)
