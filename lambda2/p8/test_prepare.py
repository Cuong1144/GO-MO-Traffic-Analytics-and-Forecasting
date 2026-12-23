import copy
import json
import math
from tempfile import TemporaryDirectory
from pathlib import Path
import unittest
from unittest.mock import patch

from .limits import observation,one_change,expiry
from .performance import trial,compare
from .prepare import BASE,positions,gates,recovery_template
from .review import budget,evaluate


def sample():
    positions = {str(port):dict(alerts=[],stale=False,positions=[
        [f"G{i:02}",p,100,100,0] for i in range(1,n+1) for p in range(3)])
        for port,n in ((8767,7),(18767,8))}
    return dict(at=10,pending=0,monitors=positions)


class Offline(unittest.TestCase):
    def test_positions(self):
        s = sample()
        self.assertEqual(len(positions(s,11)),45)
        for bad in (dict(pending=1),dict(at=-100),dict(at=1000)):
            with self.assertRaises(ValueError):
                positions(dict(s,**bad),10)

    def test_monitor_block(self):
        for change in (dict(alerts=["bad"]),dict(stale=True),dict(positions=[])):
            s = sample()
            s["monitors"]["8767"].update(change)
            with self.assertRaises(ValueError):
                positions(s,11)
        for pos in (["G03",0,100,100,0],["G01",0,None,None,0],["G01",0,99,100,1]):
            s = sample()
            s["monitors"]["8767"]["positions"][0]=pos
            with self.assertRaises(ValueError):
                positions(s,11)

    def test_retention_worst(self):
        doc = recovery_template(dict(at=10,positions=positions(sample(),10),fresh=True))
        doc.update(measured_at=10,pause_s=5,restart_s=5,reserve_s=5)
        with self.assertRaises(ValueError):
            budget(doc)
        for row in doc["rows"]:
            row.update(begin=0,end=120,arrival_rps=2,service_rps=6,oldest_age_s=10,ttl_s=100,
                       retained_bytes=50,limit_bytes=500,write_Bps=5)
        doc["rows"][-1]["limit_bytes"]=200
        self.assertEqual(budget(doc),dict(group="18767/G08",partition=2,catchup_s=10,margin_s=5))
        for change in (dict(begin=101),dict(service_rps=2),dict(service_rps=math.inf),
                       dict(oldest_age_s=75),dict(limit_bytes=175),dict(remaining=100,write_Bps=0),
                       dict(partition=1),dict(ttl_s=None)):
            bad = copy.deepcopy(doc)
            bad["rows"][-1].update(change)
            with self.assertRaises(ValueError):
                budget(bad)
        with self.assertRaises(ValueError):
            budget(dict(doc,rows=doc["rows"][:-1]))

    def test_stale_snapshot(self):
        doc = recovery_template(dict(at=10,positions=positions(sample(),10),fresh=False))
        self.assertEqual(len(doc["rows"]),45)
        self.assertIsNone(doc["checkpoint"])
        self.assertTrue(all(r["next"] is None and r["end"] is None for r in doc["rows"]))
        with self.assertRaises(ValueError):
            budget(doc)

    def test_observation(self):
        rows = [dict(cut=100,at=100+i*3600,stream="test",mode="wall",scope="whole_stream",
                     healthy=True,fallback_verified=True,high_load=i==2,madrid_rollover_verified=i==24)
                for i in range(169)]
        self.assertFalse(observation(100,rows,3600)["promote"])
        for bad in (rows[:-1],rows[1:],rows[:12]+rows[13:],rows+rows[-1:],
                    [dict(x,high_load=False) for x in rows],[dict(x,madrid_rollover_verified=False) for x in rows]):
            with self.assertRaises(ValueError):
                observation(100,bad,3600)
        for patch_row in (dict(mode="replay"),dict(stream="different"),dict(cut=101),
                          dict(scope="pilot"),dict(fallback_verified=False),dict(healthy=False)):
            with self.assertRaises(ValueError):
                observation(100,[dict(rows[0],**patch_row)]+rows[1:],3600)

    def test_factors(self):
        self.assertEqual(one_change({"cpu_quota":50},{"cpu_quota":55}),"cpu_quota")
        for a,b in (({},{}),({"a":1},{"b":1}),({"workers":1},{"workers":2}),
                    ({"expiry_dry_run":True},{"expiry_dry_run":False}),
                    ({"cpu_quota":50,"memory_max":256},{"cpu_quota":55,"memory_max":512})):
            with self.assertRaises(ValueError):
                one_change(a,b)

    def test_expiry(self):
        row = dict(stream="one",kind="temporary",verified=True,backup_verified=True,
                   retry=False,pending=False,open_window=False,fallback_needed=False,dedup_until=9,expires=8)
        rows = [row,dict(row,stream="two"),dict(row,kind="history"),dict(row,verified=False),
                dict(row,retry=True),dict(row,pending=True),dict(row,dedup_until=10),dict(row,expires=11),
                dict(row,backup_verified=False),dict(row,fallback_needed=True),dict(row,open_window=True)]
        rows.extend({a:b for a,b in row.items() if a!=key} for key in row)
        result = expiry(rows,"one",10)
        self.assertFalse(result["delete"])
        self.assertEqual(result["counts"]["manual_review"],1)
        self.assertEqual(sum(result["counts"].values()),len(rows))

    def test_no_approval(self):
        self.assertIn("T06",gates(dict(run="old"),dict(trial="p7x"),{}, {})["pending_trials"])
        good = gates(dict(run="p6e",state="FINAL",minutes=1440,w2=96,forecasts=85,drift_indices=[]),
                    dict(trial="p7d",mode="wall",state="REHEARSAL_COMPLETE",w1_check=dict(samples=60),
                         forecasts=4,batch=dict(hours=24),handoffs=dict(partitions=45),timer_receipts=4),
                    dict(finished=True,t06_status="PASS",status="PASS",minutes=1440),
                    dict(run="p7d",clock="wall",status="PASS",elapsed_day_observed=True,failed_probe_sessions=[]))
        self.assertEqual(good["pending_trials"],[])
        self.assertEqual(good["status"],"HOLD")
        self.assertFalse(good["promote"] or good["retire"] or good["delete"])

    def test_paths(self):
        for folder in ("../p6e","p7d/../p6e","D:",""):
            with self.assertRaises(ValueError):
                evaluate("week",folder)


@unittest.skipUnless((BASE/"p6perf3/t07.json").is_file(),"clone evidence required")
class Measurements(unittest.TestCase):
    @staticmethod
    def read(name):
        return json.loads((BASE/name).read_bytes())

    def test_integrity(self):
        def bad(name):
            data = self.read(name)
            if name.endswith("http-ms.json"):
                data["repeat/8767/1"][0]=float("nan")
            return data
        with self.assertRaises(ValueError):
            trial("p6perf3",bad)
        a,b = (trial(t,self.read) for t in ("p6perf2","p6perf3"))
        self.assertEqual(compare(a,b)["kind"],"repeatability")
        for key in ("pilot","w1","batch_id","source"):
            with self.assertRaises(ValueError):
                compare(a,dict(b,**{key:"different"}))

    def test_compare_cli(self):
        with TemporaryDirectory() as tmp,patch("lambda2.p8.review.BASE",Path(tmp)):
            case = Path(tmp)/"p8prep"/"demo"
            for label,src in (("before","p6perf2"),("after","p6perf3")):
                (case/label).mkdir(parents=True)
                for path in ("t07","readiness","services","parity","http-ms"):
                    name = path+".json"
                    (case/label/name).write_bytes((BASE/src/name).read_bytes())
            # Fictional settings for validating the input format only.
            (case/"settings.json").write_text('{"before":{"cpu_quota":50},"after":{"cpu_quota":51}}')
            self.assertFalse(evaluate("compare","demo")["promote"])
