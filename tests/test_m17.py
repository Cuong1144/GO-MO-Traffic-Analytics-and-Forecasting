from pathlib import Path
import json
from http.server import ThreadingHTTPServer
from threading import Thread
from urllib.request import urlopen
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from M11 import store
from M11.realtime import handler
from M13.events import encode, instant, simulation
from M14 import worker
from M16 import raw
from M16.worker import process
from M17 import monitor, state


class Recovery(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name)/"state.sqlite"
        store.initialize(self.path)
        self.db = store.connect(self.path)
        self.addCleanup(self.db.close)
        worker.initialize(self.db)
        raw.initialize(self.db)
        self.item = next(simulation([7],instant("2022-01-01T10:00"),1,"test"))
        self.item["ingested_at"] = "2026-12-12T10:00:00+00:00"
        self.sent = state.millis(self.item["ingested_at"])
        self.stamp = state.millis(self.item["event_time"])//1000

    def msg(self,n=0,payload=None):
        return SimpleNamespace(error=lambda:None,partition=lambda:0,offset=lambda:n,topic=lambda:"raw",
                               value=lambda:encode(self.item) if payload is None else payload,key=lambda:b"7")

    def test_raw_interruption_retries_same_objects(self):
        with self.assertRaises(ValueError):
            process(self.db,"G01",[self.msg(),self.msg(1,b"broken")])
        self.assertEqual(state.positions(self.db,"G01"),{})
        self.assertFalse(self.db.execute("SELECT 1 FROM journal").fetchone())
        process(self.db,"G01",[self.msg()])
        calls = []
        def fail(path,data):
            calls.append((path,data))
            if len(calls)==2:
                raise OSError("interrupted")
        with patch.object(raw,"store",side_effect=fail):
            with self.assertRaises(OSError):
                raw.archive_pending(self.db,"/gomo/test")
            raw.archive_pending(self.db,"/gomo/test")
        self.assertEqual(calls[:2],calls[2:])
        process(self.db,"G01",[self.msg()])
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM m17_archive").fetchone()[0],1)
        self.assertEqual(self.db.execute("SELECT records FROM m17_partition").fetchone()[0],1)

    def test_guard_and_error_rate(self):
        with patch.object(state,"now",return_value=self.sent+123):
            worker.ingest(self.db,"G02",[self.msg(),self.msg(1,b"broken")],None)
            worker.ingest(self.db,"G02",[self.msg(),self.msg(1,b"broken")],None)
            records,_ = monitor.local([self.path])
        row = records["G02",0]
        self.assertEqual(row["error_rate"],.5)
        self.assertEqual(row["ingest_latency_ms"],123)
        self.assertGreater(row["event_age_ms"],10**11)
        client = Mock()
        client.committed.return_value = [SimpleNamespace(partition=0,offset=1,error=None)]
        state.guard(self.db,"G02",client,[],{0:(0,4)})
        with self.assertRaisesRegex(RuntimeError,"retention gap"):
            state.guard(self.db,"G02",client,[],{0:(3,4)})

    def test_late_revision_chain(self):
        stream = self.item["stream_id"]
        parent = "a"*64
        with self.db:
            state.finish(self.db,"G04",stream,self.stamp,parent)
            state.record(self.db,"G04",0,0,self.item,"late_after_close",encode(self.item))
        lid = self.db.execute("SELECT id FROM m17_late").fetchone()[0]
        child = state.revise(self.db,lid,parent,self.item,"one")
        self.assertEqual(child,state.revise(self.db,lid,parent,self.item,"one"))
        with self.assertRaisesRegex(ValueError,"Stale"):
            state.revise(self.db,lid,parent,self.item,"two")
        with self.assertRaisesRegex(ValueError,"scope"):
            state.revise(self.db,lid,child,dict(self.item,stream_id="other"),"two")
        second = state.revise(self.db,lid,child,self.item,"two")
        self.assertNotEqual(child,second)
        self.assertEqual(self.db.execute("SELECT version FROM m17_span").fetchone()[0],parent)

    def test_retention_boundaries(self):
        row = dict(committed=1,begin=0,end=10,lag=9,retention_ms=1000,retention_bytes=100)
        self.assertEqual(monitor.risk(row,799,79,.8),[])
        self.assertEqual(monitor.risk(row,800,80,.8),["retention_time","retention_size"])
        self.assertEqual(monitor.risk(dict(row,begin=3),1,0,.8),["retention_gap"])
        self.assertEqual(monitor.risk(dict(row,lag=0,committed=10),None,None,.8),[])

    def test_archive_lag_beyond_display_and_monitor_api(self):
        with self.db:
            for i in range(110):
                state.start(self.db,"G04","history_test",i,self.sent+i)
                state.finish(self.db,"G04","history_test",i,str(i),finished=self.sent+i+1)
            self.db.execute("INSERT INTO m17_sink VALUES('G07','id','history_test',0,?,?,100)",
                            (self.sent+10,self.sent+7000))
        _,data = monitor.local([self.path])
        self.assertEqual(len(data["windows"]),100)
        self.assertEqual(data["sinks"][0]["latency_ms"],7000)
        sample = self.path.with_suffix(".json")
        sample.write_text(json.dumps(dict(data,at_ms=1,interval_ms=10000,partitions=[],alerts=[])))
        with ThreadingHTTPServer(("127.0.0.1",0),handler(self.path,monitor=sample)) as server:
            thread = Thread(target=server.handle_request,daemon=True)
            thread.start()
            with urlopen(f"http://127.0.0.1:{server.server_port}/api/status",timeout=5) as response:
                value = json.load(response)["monitor"]
            thread.join(5)
        self.assertTrue(value["stale"])
        self.assertEqual(value["sinks"],data["sinks"])
