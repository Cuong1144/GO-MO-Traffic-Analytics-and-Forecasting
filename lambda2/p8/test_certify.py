"""Counterexamples for the short P8 acceptance gates."""
from copy import deepcopy
import unittest
from .certify import check_stage, transport, scope, finish, resources, schedule_check
from .drill import simulate
from .markers import paths
from lambda2.p6.review import BASE,read


class ShortGates(unittest.TestCase):
    def test_madrid_closed_hour(self):
        marker,raw = paths("Sun, 13 Dec 2026 13:45:00 GMT")
        self.assertTrue(marker.endswith("day=13/hour=12/_READY"))
        self.assertTrue(raw.endswith("day=13/hour=13/traffic-flume.csv"))
        self.assertEqual(paths("Sun, 13 Dec 2026 13:00:00 GMT"),(marker,raw))

    def test_madrid_fold_distinct_markers(self):
        first = paths("Sun, 25 Oct 2026 01:15:00 GMT")
        second = paths("Sun, 25 Oct 2026 02:15:00 GMT")
        self.assertNotEqual(first[0],second[0])
        self.assertEqual(first[1],second[1])

    def test_schedule_incomplete(self):
        before = dict(retire=False,running=dict(coord=1),coordinators=[dict(coordJobId="abc")])
        job = dict(id="abc",states={"WAITING":4},returned=4,limit=200,waiting_with_missing_input=4)
        schedule_check(before,before,dict(retire=False,jobs=[job]))
        for cases in ([],[dict(job,id="xyz")],[dict(job,returned=5)],[dict(job,limit=4)],
                      [dict(job,waiting_with_missing_input=5)]):
            with self.assertRaises(ValueError):
                schedule_check(before,before,dict(retire=False,jobs=cases))

    def test_local_run_only(self):
        for bad in ("../p8s1","p6sa2","p8s0","p8s99999","p8s1/state"):
            with self.assertRaises(ValueError):
                scope(bad)

    def test_probe_and_resource_rejections(self):
        base = dict(positions=[[1,2,2,0]],pids=[1])
        ok = dict(stage="r1",run="p8s2",start=1,end=23,samples=[2,18],before=base,after=base,
                  promote=False,status="PASS",cpu=.65,mem_mib=1024,memory_events=dict(oom=0,oom_kill=0))
        def check(**changes):
            check_stage(dict(ok,**changes),"p8s2","r1",base,0)
        check()
        for failure in (dict(after={}),dict(before={}),dict(cpu=1),dict(mem_mib=768),dict(promote=True),
                        dict(end=100),dict(samples=[2,2]),dict(memory_events=dict(oom=1,oom_kill=0))):
            with self.subTest(failure=failure),self.assertRaises(ValueError):
                check(**failure)

    def test_policy(self):
        d = simulate("s",65,100)
        self.assertFalse(d["delete"])
        self.assertEqual(d["counts"],dict(out_of_scope_or_history=66,in_use_or_unknown=4,
            unverified=2,dedup_protected=1,not_expired=1,manual_review=1))

    def test_reject_mixed_settings_and_lost_delivery(self):
        rows = [dict(settings={"batch.num.messages":n,"compression.type":"lz4" if i==5 else "none"},
                 ack=17756,flushes=3,offsets=[6060,6060,5636],w1=["x","y","z"],commit_s=[.1]*3,
                 log_bytes=[20]*3,payload_bytes=[30]*3,rps=8878,send_s=2)
                for i,n in enumerate([10000,32,10000,64,10000,10000,10000])]
        d = dict(rows=rows,decision="KEEP_DEFAULTS",closed=True,cluster="private",sensor=[
            dict(settings=r["settings"],ack=64,flushes=65,offsets=[22,22,20]) for r in rows[:3]])
        self.assertEqual(transport(d)["messages"],124292)
        for bad in (dict(ack=17755),dict(flushes=2),dict(offsets=[6061,6059,5636]),dict(w1=["x","y","a"]),
                    dict(settings={"batch.num.messages":64,"compression.type":"lz4"}),dict(commit_s=[6]*3)):
            x = deepcopy(d)
            x["rows"][5].update(bad)
            with self.assertRaises(ValueError):
                transport(x)
        d["sensor"][1]["flushes"] = 1
        with self.assertRaises(ValueError):
            transport(d)

    @unittest.skipUnless((BASE/"p8s2/finish.json").exists(),"Needs clone evidence")
    def test_restored_data_and_reversal(self):
        d = read(BASE/"p8s2/finish.json")["result"]
        finish(d)
        for key in ("lost_ack_idempotent","conflict_rejected","late_rejected","scale"):
            with self.assertRaises(ValueError):
                finish(dict(d,**{key:not d[key]}))
        d["ledger"]["steps"].pop()
        with self.assertRaises(ValueError):
            finish(d)

    @unittest.skipUnless((BASE/"p8s2/r4.json").exists(),"Needs clone evidence")
    def test_batch_mismatch(self):
        data = [read(BASE/f"p8s2/r{i}.json")["result"] for i in range(5)]
        resources(data,data[0]["w1"]["version"])
        data[2]["batch"]["changed"] = 1
        with self.assertRaises(ValueError):
            resources(data,data[0]["w1"]["version"])
