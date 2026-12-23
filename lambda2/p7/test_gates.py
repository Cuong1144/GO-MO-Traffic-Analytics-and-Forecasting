from datetime import date,datetime
import json
from pathlib import Path
import tempfile
import unittest
from zoneinfo import ZoneInfo
from .day_grid import METRICS,compare_grid,hours,normalize
from .timing import day,forecasts,w1
from .history_check import read_control,compare_hour,fingerprint,SCOPE
from .ledger import Ledger,verify_ranges,validate
from .test_ledger import proof
from .test_publication import archive_example
from unittest.mock import patch


class Calendar(unittest.TestCase):
    def test_dst(self):
        tz = ZoneInfo("Europe/Madrid")
        for d,n in ((date(2022,3,27),23),(date(2022,1,9),24),(date(2022,10,30),25)):
            grid = hours(d,tz)
            self.assertEqual(len(grid),n)
            self.assertTrue(all(datetime.fromtimestamp(h*60,tz).date()==d for h in grid))
            self.assertNotEqual(datetime.fromtimestamp(grid.stop*60,tz).date(),d)

    def test_normalize(self):
        record = ["1001","2022-01-09 00:00:00","0","101","-1","N","010"]
        self.assertEqual(normalize(record)[2:],(0,None,None,"N","010"))
        with self.assertRaises(ValueError):
            normalize([record[0],"2022-01-09 00:01:00",*record[2:]])

    def test_grid(self):
        row = {k:[4,3,0,0,1,0,0] for k in METRICS}
        compare_grid({1:row},{1:row})
        for v in ({},{1:{}},{1:dict(row,avg_speed=[4,2,0,0,1,0,0])},
                  {1:dict(row,avg_speed=[4,3,0,0,1,1,0])}):
            with self.assertRaises(ValueError):
                compare_grid(v,{1:row})


class Times(unittest.TestCase):
    def test_w1(self):
        with tempfile.TemporaryDirectory() as folder:
            out = Path(folder)
            def write(name,items):
                (out/name).write_text("".join(json.dumps(item)+"\n" for item in items))
            ref = [dict(t=i,sha=str(i),positions={"0":i}) for i in range(120)]
            log = [dict(v,i=i,at=60*i+1,keys=4439) for i,v in enumerate(ref)]
            write("w1.jsonl",log)
            write("switches.jsonl",[dict(at=3600,cut=60,feature="W1",generation=1,
                  proof=dict(release=out.name,watermark=59))])
            write("02-w1.json",[dict(clock="wall",run=out.name,status="PASS",errors=0,observed_s=3600,
                  at=7200,end=120,positions=ref[-1]["positions"],requests=720)])
            report = dict(errors=[],count=720,last=[[1,120,"id",10]],p95_ms=10,max_gap_s=5)
            write("http.jsonl",[report])
            self.assertEqual(w1(out,ref)["samples"],60)
            for change in (dict(max_gap_s=50),dict(errors=["stale"]),dict(count=1)):
                write("http.jsonl",[dict(report,**change)])
                with self.assertRaises(ValueError):
                    w1(out,ref)
            write("http.jsonl",[report])
            for change in (dict(at=4600),dict(i=72),dict(sha="wrong"),dict(keys=1),dict(positions={})):
                write("w1.jsonl",log[:70]+[dict(log[70],**change)]+log[71:])
                with self.assertRaises(ValueError):
                    w1(out,ref)

    def test_forecast(self):
        ids = ["old","a","b","c","d"]
        log = [dict(t=15*i,fid=ids[i+1],rows=53268,at=(i+1)*900+3) for i in range(4)]
        self.assertEqual(forecasts(log,0,0,ids)["samples"],4)
        for change in (dict(t=0),dict(fid="a"),dict(at=42),dict(rows=111),dict(rechecked=True)):
            with self.assertRaises(ValueError):
                forecasts([log[0],dict(log[1],**change),*log[2:]],0,0,ids)

    def test_recovered_hour(self):
        log = [dict(h=60*i,through=i+1,at=(i+1)*3600+2) for i in range(24) if i!=7]
        self.assertEqual(day(log,0,0)["hours"],24)
        for change in (dict(h=420),dict(through=8),dict(at=36100)):
            with self.assertRaises(ValueError):
                day([*log[:7],dict(log[7],**change),*log[8:]],0,0)

    def test_time_and_proof(self):
        with tempfile.TemporaryDirectory() as folder:
            book = Ledger(Path(folder)/"ledger","pilot","wall")
            base = dict(errors=0,verified=True)
            cases = [
                ("W1",3600,dict(minutes=60,hour_boundary=True)),
                ("G06",3600,dict(consecutive=4,history=True,ids=list("abcde"),timing=dict(samples=4))),
                ("G07",0,dict(hive=True,retry=True)),
                ("Batch-M08",86400,dict(hours=24,midnight=True,late_recovered=True,
                    timing=dict(hours=24,control_sha="a",control_rows=24,control_scope="history")))]
            for g,(feature,seconds,fields) in enumerate(cases):
                t = (g+1)*60
                p = proof(feature,t)
                if feature=="G07":
                    p.update(ids=list("abcde"),forecast_id="foreign")
                    with self.assertRaisesRegex(ValueError,"unregistered"):
                        book.change(g,feature,t,"v2",p,p,"test")
                    p["forecast_id"]="e"
                    index,archive = archive_example()
                    book.checkpoint(g,"G07",index)
                    fields.update(archive)
                if feature=="Batch-M08":
                    fields["comparison_sha"] = p["comparison_sha"] = "a"*64
                with patch("lambda2.p7.ledger.time.time",return_value=t*60):
                    book.change(g,feature,t,"v2",p,p,"test")
                evidence = dict(base,observed_s=seconds,**fields)
                if seconds:
                    with patch("lambda2.p7.ledger.time.time",return_value=t*60+seconds-1):
                        with self.assertRaisesRegex(ValueError,"too early"):
                            book.approve(g+1,feature,evidence)
                with patch("lambda2.p7.ledger.time.time",return_value=t*60+seconds):
                    if feature=="Batch-M08":
                        with self.assertRaisesRegex(ValueError,"comparison drift"):
                            book.approve(g+1,feature,dict(evidence,comparison_sha="b"*64))
                    if "timing" in fields:
                        with self.assertRaises(ValueError):
                            book.approve(g+1,feature,dict(evidence,timing={}))
                    book.approve(g+1,feature,evidence)
            self.assertEqual(len(book.export()["accepted"]),4)

    def test_raw(self):
        raw = {p:dict(first=1,cut=4,next=7) for p in "012"}
        ranges = {p:dict(v1=[1,4],v2=[4,7]) for p in "012"}
        verify_ranges(raw,ranges,18)
        for offset in (3,5):
            with self.assertRaises(ValueError):
                verify_ranges(raw,{**ranges,"2":dict(v1=[1,4],v2=[offset,7])},18)
        with self.assertRaises(ValueError):
            verify_ranges(raw,ranges,17)
        p = dict(proof(),source="immutable replay")
        p["partitions"]["1"]["next"]-=1
        with self.assertRaisesRegex(ValueError,"unread"):
            validate(p,p)


class Control(unittest.TestCase):
    def test_isolated_history(self):
        with tempfile.TemporaryDirectory() as folder:
            out = Path(folder)
            dates = hours(date(2022,1,9),ZoneInfo("Europe/Madrid"))
            common = dict(day="2022-01-09",run="p7day",clock="replay",scope=SCOPE,source="x")
            totals = {str(h):{k:[4,4,0,0,0,10,0] for k in METRICS} for h in dates}
            totals["DAY"] = {k:[96,96,0,0,0,240,0] for k in METRICS}
            report = dict(common,status="PASS",orc="abc",hours=24,rows=96,sensors=1,differences=0,
                start=dates.start,end=dates.stop,digest=fingerprint(totals),missing_metadata=[])
            def write(name,values):
                (out/(name+".json")).write_text(json.dumps(values))
            write("source",dict(day=common["day"],timezone="Europe/Madrid",sha="x",rows=96))
            for name in ("01-grid","02-day"):
                write(name,report)
            for name in ("reference","hive"):
                write(name,dict(common,totals=totals))
            self.assertEqual(compare_hour(out,report,dates.start)["rows"],4)
            with self.assertRaises(ValueError):
                compare_hour(out,report,dates.stop)
            write("hive",dict(common,totals=totals,scope="pilot"))
            with self.assertRaises(ValueError):
                read_control(out,False)
            totals["DAY"]["avg_speed"][5]+=1
            for name in ("reference","hive"):
                write(name,dict(common,totals=totals))
            write("02-day",dict(report,digest=fingerprint(totals)))
            with self.assertRaisesRegex(ValueError,"Day sum"):
                read_control(out,False)
