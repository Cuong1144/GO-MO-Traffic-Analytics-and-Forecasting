"""Unit tests for the decision logic only. In-memory clocks never count as T06 samples."""
import contextlib
import io
import unittest
from unittest.mock import patch
from . import audit


class Decision(unittest.TestCase):
    def assess(self,minutes=1440,fail=False,lag=0,slow=False,trial=False,missing=False):
        records = []
        for i in range(minutes):
            item = dict(i=i,t=1000+i,raw=4439,unique=4439,day=str(i//720),at=i*60,
                        w1_s=1,from_raw_s=2,from_boundary_s=3,positions={p:i for p in "012"},
                        peak_kib=1024,arrival_s=0)
            if i%15==14:
                item["w2"]=str(i)
                if i>=179 and not (fail and i==179):
                    item.update(fid=str(i),g06_s=4,quarter_end_s=5)
            records.append(item)
        data = dict(watch=[dict(t=0),dict(t=2)],live=records,resources=[
            dict(monitors={"X":dict(alerts=[],positions=[["b",i,0,lag,lag] for i in range(45)])})])
        if trial:
            data["watch"] = [dict(t=i) for i in range(0,86401,60)]
            monitor = data["resources"][0]["monitors"]
            monitor["X"]["stale"] = False
            data["resources"] = [dict(at=i,monitors=monitor,pilot=dict(ms=7,control_ms=20))
                                 for i in range(0,86401,60)]
            if missing:
                data["resources"].pop(1)
        fake = dict(ready=True,services={},seconds=86400,raw=803459*8,keys=1440*4439,w2=96)
        with patch.object(audit,"RUN","p6c" if trial else "p6"), \
             patch.object(audit,"fixed",return_value=["2"] if slow else []), \
             patch.object(audit,"read",return_value=fake),patch.object(audit,"previous",return_value=fake), \
             patch.object(audit,"lines",side_effect=data.__getitem__),patch.object(audit,"OUT") as out, \
             patch.object(audit,"save") as save,contextlib.redirect_stdout(io.StringIO()):
            (out/"live.json").is_file.return_value = True
            audit.assess(True)
            return save.call_args.args[1]

    def test_incomplete(self):
        self.assertIn("incomplete_24h",self.assess(minutes=1439)["blockers"])

    def test_lost_forecast(self):
        with self.assertRaises(ValueError):
            self.assess(fail=True)

    def test_backlog(self):
        self.assertEqual(self.assess(lag=1)["status"],"HOLD")

    def test_slow(self):
        self.assertEqual(self.assess(slow=True)["source"],"V1")
        self.assertEqual(self.assess(slow=True)["status"],"HOLD")

    def test_complete(self):
        self.assertEqual(self.assess()["status"],"PASS")

    def test_pilot_does_not_promote(self):
        report = self.assess(trial=True,slow=True)
        self.assertEqual(report["t06_status"],"PASS")
        self.assertEqual(report["status"],"HOLD")
        self.assertEqual(report["source"],"V1")

    def test_pilot_gap(self):
        report = self.assess(trial=True,missing=True)
        self.assertEqual(report["t06_status"],"HOLD")
        self.assertIn("pilot_monitor_gap",report["blockers"])


if __name__=="__main__":
    unittest.main()
