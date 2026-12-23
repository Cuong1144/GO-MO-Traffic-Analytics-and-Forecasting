import gzip, json, sqlite3, sys, unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from datetime import datetime,timezone
from lambda2.p8.resident.feed import scan,observations
sys.path.insert(0,str(Path("tests/runtime/lambda2_a18/v1").resolve()))

@unittest.skipUnless(sys.platform=="linux","M13 requires Linux fcntl")
class Feed(unittest.TestCase):
    def test_drop(self):
        with TemporaryDirectory() as tmp, sqlite3.connect(":memory:") as db:
            root=Path(tmp)
            (root/"inbox").mkdir()
            (root/"rejected").mkdir()
            db.execute("create table queue(name primary key,attempts,state,run)")
            db.execute("create table feeds(name primary key,sha)")
            start=29454300
            data=b""
            for t in (start,start+1):
                for sid in (1001,1002):
                    data+=json.dumps(dict(sensor_id=sid,event_time=datetime.fromtimestamp(t*60,timezone.utc).isoformat(),
                        interval_min=1,traffic_intensity=5,sensor_occupancy=2,avg_speed=30,read_error="N",
                        is_interpolated="0")).encode()+b"\n"
            file=root/"inbox"/f"{start}.jsonl.gz"
            for bad in (data[:50],data+data,data.replace(b"1001",b"1002")):
                file.write_bytes(gzip.compress(bad))
                scan(db,root,[1001,1002],2)
                self.assertFalse(file.exists())
            file.write_bytes(gzip.compress(data))
            for i in range(2):
                scan(db,root,[1001,1002],2)
            self.assertEqual(db.execute("SELECT * FROM queue").fetchall(),[("sensor:"+str(start),0,"pending",None)])
            self.assertEqual([r["source"] for r in observations(file,[1001,1002],start,"demo",2)],["sensor"]*4)
            from .feed import publish_file
            from unittest.mock import Mock
            writer=Mock()
            writer.flush.return_value=0
            msg=Mock()
            msg.partition.return_value=0
            msg.offset.return_value=2
            writer.produce.side_effect=lambda topic,**kw:kw["on_delivery"](None,msg)
            report=publish_file(observations(file,[1001,1002],start,"demo",2),writer,"test",Mock(),2)
            self.assertEqual((report["acknowledged"],writer.flush.call_count),(4,2))
            writer.produce.side_effect=lambda topic,**kw:kw["on_delivery"]("failure",msg)
            with self.assertRaises(RuntimeError):
                publish_file(observations(file,[1001,1002],start,"demo",2),writer,"test",Mock(),2)
