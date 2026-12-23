"""Synthetic negative tests for the laptop verdict. Never submit these as runtime evidence."""
import unittest
from lambda2.p6.short_review import verify
from .laptop import monitor_window,case


def samples(hour):
    ref = []
    for i in range(180):
        n = (i+1)*4439+4439
        ref.append(dict(t=1000+i,sha=str(i),raw=8878 if not i else 4439,
                        positions={"0":n-2*(i+1),"1":i+1,"2":i+1}))
    rows = []
    for i in range(225 if hour else 1440):
        row = dict(ref[i%180],i=i,t=1000+i,unique=4439,at=10000+60*(i-165 if hour else i)+1,
                   w1_s=.05,from_boundary_s=1,peak_kib=512,day=int(i>=800))
        row["positions"] = {k:v+(i//180)*ref[-1]["positions"][k] for k,v in row["positions"].items()}
        if i%15==14:
            row["w2"] = str(i)
            if i>=179:
                row.update(fid=str(i),g06_s=2.)
        rows.append(row)
    monitors = [dict(at=10000+i*30,positions=45,peak_lag=0) for i in range(121)]
    return ["hour" if hour else "day",rows,ref,monitors,10000,13600,len(rows)*4439]


class LaptopTests(unittest.TestCase):
    def test_hour(self):
        args = samples(True)
        result = verify(*args)
        self.assertEqual((result["measured"],result["forecasts"]),(60,4))
        self.assertFalse(result["elapsed_24h"] or result["promote"])

    def test_short_or_missing(self):
        for index in (1,3,5):
            args = samples(True)
            if index==5:
                args[5] -= 1
            elif index==1:
                args[1].pop()
            else:
                del args[3][10:12]
            with self.assertRaises(ValueError):
                verify(*args)

    def test_drift(self):
        for field,value in (("at",14000),("g06_s",15),("fid","194"),("sha","bad"),("positions",{})):
            args = samples(True)
            args[1][179][field] = value
            with self.subTest(field=field),self.assertRaises(ValueError):
                verify(*args)

    def test_day(self):
        args = samples(False)
        result = verify(*args)
        self.assertEqual((result["raw"],result["keys"],result["w2"],result["forecasts"]),
                         (6427672,6392160,96,85))
        for row in args[1]:
            row["day"] = 0
        with self.assertRaises(ValueError):
            verify(*args)

    def test_w1_latency_and_monitor(self):
        args = samples(True)
        for row in args[1][-5:]:
            row["w1_s"] = 5.
        with self.assertRaises(ValueError):
            verify(*args)
        for key,v in (("peak_lag",1),("positions",44)):
            args = samples(True)
            args[3][-1][key] = v
            with self.assertRaises(ValueError):
                verify(*args)

    def test_observation(self):
        probes = samples(True)[3][:61]
        self.assertEqual(monitor_window(probes,10000)["seconds"],1800)
        for bad in (probes[1:],probes[:5]+probes[7:],probes[:-2]+[dict(probes[-1],peak_lag=1)]):
            with self.assertRaises(ValueError):
                monitor_window(bad,10000)

    def test_separate_trial(self):
        for name in ("p6f","p6sa1/../p6sb1","p6sb1","p6sa01x"):
            with self.assertRaises(ValueError):
                case(name,"p6sa")
