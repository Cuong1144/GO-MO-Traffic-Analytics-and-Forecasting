from contextlib import closing
from copy import deepcopy
from hashlib import sha256
import sqlite3
import unittest

from .branch import Metadata,record,verified_json
from .legacy_scope import fixture,classify,disposition,scope,BASE,read
from .review_branch import optimized


class BranchTests(unittest.TestCase):
    @unittest.skipUnless((BASE/"p8d1/06-v2.json").is_file(),"Needs independent read")
    def test_v2_only(self):
        path = scope("p8d1")
        out,scan,tables,ind = [read(path/(k+".json")) for k in
                              ("06-v2","04-scan","03-tables","05-independent")]
        optimized(out,scan,tables,ind)
        for change in (dict(markers={}),dict(get={"p2":2,"p5":92,"legacy":1}),dict(publish=True),
                       dict(proofs={}),dict(hours=[]),dict(keys=0)):
            with self.assertRaises(ValueError):
                optimized(dict(out,**change),scan,tables,ind)

    def setUp(self):
        self.doc = dict(marker="good",raw="data")
        self.other = dict(marker="later",states=["TIMEDOUT","WAITING"])

    def test_unplanned(self):
        self.assertEqual(disposition(self.other,self.doc,False,False),"outside_fixture")

    def test_partial_input_requires_review(self):
        for m,r in [(True,False),(False,True),(True,True)]:
            self.assertEqual(disposition(self.other,self.doc,m,r),"manual_review")

    def test_new_status_never_excluded(self):
        self.assertEqual(disposition(dict(self.other,states=["RUNNING"]),self.doc,False,False),"manual_review")

    def test_known_missing_never_excluded(self):
        with self.assertRaises(ValueError):
            disposition(self.doc,self.doc,True,False)

    def test_invalid_run(self):
        for name in ("p8s2","p8d0","p8d1/other","../p8d1"):
            with self.assertRaises(ValueError):
                scope(name)

    def test_metadata_cache_respects_time_and_scope(self):
        def find(d,s,t):
            return d[str(s)] if t<10 else None
        seen = []
        def normalize(row):
            seen.append(row)
            return row[1]
        x = Metadata({"1":["1","a"]},find,normalize)
        y = Metadata({"1":["1","b"]},find,normalize)
        self.assertEqual([x.get(1,1),x.get(1,9),y.get(1,1)],["a","a","b"])
        self.assertEqual(len(seen),2)
        with self.assertRaises(ValueError):
            x.get(1,10)

    def test_checksum_required(self):
        a = dict(path="x",sha=sha256(b"[]").hexdigest())
        self.assertEqual(verified_json(lambda _:b"[]",a),[])
        with self.assertRaises(ValueError):
            verified_json(lambda _:b"[1]",a)

    def test_conflict_rolls_back(self):
        with closing(sqlite3.connect(":memory:")) as db:
            a = {"one":"a"*64}
            self.assertEqual(record(db,"s","v",1,a),1)
            self.assertEqual(record(db,"s","v",1,a),0)
            with self.assertRaises(ValueError):
                record(db,"s","v",1,{"two":"d"*64,"one":"b"*64})
            self.assertEqual(db.execute("select period from verified").fetchall(),[("one",)])
            self.assertEqual(record(db,"s","v",2,a),1)

    @unittest.skipUnless((BASE/"p8s2/markers.json").exists(),"Needs test fixture")
    def test_tampered_times_and_duplicates(self):
        old = read(BASE/"p8s2/markers.json")["actions"]
        live = [dict(actionNumber=a["action"],nominalTime=a["nominal"],status=a["state"]) for a in old]
        doc = fixture()
        self.assertEqual(len(classify(doc,old,live)),23)
        for key,val in (("actionNumber",1),("nominalTime",live[1]["nominalTime"])):
            broken = deepcopy(live)
            broken[0][key] = val
            with self.assertRaises(ValueError):
                classify(doc,old,broken)
        with self.assertRaises(ValueError):
            classify(doc,old,live[:-1])
