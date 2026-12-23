"""Tests for M07 recovery options, archive provenance and the Kafka demo boundary."""
from datetime import timedelta
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from M07 import control, outcome
from M09.common import digest, encoded
from M11 import kafka_demo as demo, store
from M13.events import instant
from M14 import worker


class Recovery(unittest.TestCase):
    def test_opt_in(self):
        for extra, enabled, timeout in (([], False, 600), (["@M07/recovery.args"], True, 720),
                                        (["@M07/recovery.args","--recovery-timeout","1"],True,1)):
            args = ["control", "workflow", "--version", "v17-m10", "--analytics-request", "/gomo/test", *extra]
            with patch("sys.argv",args), patch.object(control,"submit") as submit:
                control.main()
                options = submit.call_args.args[0]
                self.assertEqual((options.enable_recovery,options.recovery_timeout),(enabled,timeout))
                control.policy(str(enabled).lower(), options.model_version, timeout, "none", "app")

    def test_fallback(self):
        plan = dict(run_id="job",request=dict(model_version="a"*64), deadline="time")
        source = dict(run_id="job",date_madrid="2024-01-01",hour_selection={},recovery_id=None,
                      model_version=None,model_cells=0,
                      recovery_outcome=dict(status="clean",reason="child_error",recovery_id=None))
        saved = dict(source,archive_run_id="job",status="verified",recovery_status="clean_only",
                     analytics_input_version=digest(encoded(source)))
        for copy in (source,dict(source,model_cells=1)):
            with patch.object(outcome,"read",side_effect=map(encoded,[plan,source,saved,copy])):
                if copy == source:
                    self.assertEqual(outcome.report("job")["reason"],"child_error")
                else:
                    with self.assertRaises(ValueError):
                        outcome.report("job")


class Replay(unittest.TestCase):
    def test_shutdown_preserves_shared_services(self):
        stack = demo.stack
        owned = {stack.UNITS["G04"],stack.UNITS["M11"],"gomo-kafka"}
        keep = (set(stack.CORE) | set(stack.UNITS.values())) - owned
        current = {name:dict(state="active",pid=1) for name in keep | owned}
        calls = []

        def stop(command, action, *units):
            self.assertEqual((command,action),("systemctl","stop"))
            calls.extend(units)
            for name in units:
                current[name] = dict(state="inactive",pid=0)

        with patch.object(stack,"services",return_value=current), patch.object(stack,"run",side_effect=stop):
            self.assertEqual(stack.stop(keep),0)
        self.assertEqual(calls,[stack.UNITS["G04"],stack.UNITS["M11"],"gomo-kafka"])

    def test_seal(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        path = Path(tmp.name)/"db"
        store.initialize(path)
        db = store.connect(path)
        self.addCleanup(db.close)
        worker.initialize(db)
        end = instant(demo.START)+timedelta(hours=3)
        last = int(end.timestamp())//60-15
        for stream in ("history_demo","history_other"):
            db.execute("INSERT INTO m14_clock VALUES('G04',?,?,?)",(stream,last,last if stream=="history_demo" else last-15))
        for minute in range(last-165,last+1,15):
            for sid in (1,2):
                if (minute,sid)==(last,1):
                    continue
                db.execute("INSERT INTO m14_sample VALUES('G04','history_demo',?,?,15,?,'id',1,1,1)",(sid,minute,minute))
        db.commit()
        self.assertFalse(demo.seal(db,"history_demo",end,[1,2]))
        db.execute("INSERT INTO m14_sample VALUES('G04','history_demo',1,?,15,?,'id',1,1,1)",(last,last))
        db.commit()
        for _ in range(2):
            self.assertTrue(demo.seal(db,"history_demo",end,[1,2]))
        self.assertEqual([json.loads(r[0])["sensor_id"] for r in db.execute("SELECT payload FROM m14_queue")],[1,2])
        self.assertEqual(db.execute("SELECT boundary FROM m14_clock WHERE stream='history_other'").fetchone()[0],last-15)

