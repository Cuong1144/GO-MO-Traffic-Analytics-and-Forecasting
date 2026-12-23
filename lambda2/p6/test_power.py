"""Windows API calls are mocked. Do not change the user's real scheme when testing."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from . import power


class PowerTests(unittest.TestCase):
    def setUp(self):
        work = TemporaryDirectory()
        self.addCleanup(work.cleanup)
        root = Path(work.name)
        self.backup = root/"power-before.json"
        self.backup.write_text(json.dumps(dict(plan=power.PLAN,lid=[1,1])))
        for k,value in (("BACKUP",self.backup),("OUT",root)):
            mock = patch.object(power,k,value)
            mock.start()
            self.addCleanup(mock.stop)

    def test_ac_only(self):
        writes = []
        def fake(*args):
            if args[0]=="/getactivescheme":
                return power.PLAN
            if args[0]=="/qh":
                return "AC 0x00000000 DC 0x00000001"
            writes.append(args)
        with patch.object(power,"powercfg",side_effect=fake):
            power.set_ac(0)
        self.assertEqual(writes,[("/setacvalueindex",power.PLAN,"SUB_BUTTONS","LIDACTION","0"),
                                 ("/setactive",power.PLAN)])

    def test_never_activate_another_plan(self):
        with patch.object(power,"powercfg") as cfg,patch.object(power,"current",return_value="other"), \
             patch.object(power,"lid",side_effect=[[0,1],[1,1],[1,1]]):
            power.restore()
        cfg.assert_called_once_with("/setacvalueindex",power.PLAN,"SUB_BUTTONS","LIDACTION","1")

    def test_preserve_override(self):
        with patch.object(power,"set_ac") as change,patch.object(power,"current",return_value="other"), \
             patch.object(power,"lid",return_value=[2,1]):
            power.restore()
            change.assert_not_called()

    def test_bad_snapshot(self):
        self.backup.write_text(json.dumps(dict(plan="unknown",lid=[1,1])))
        with patch.object(power,"powercfg") as cfg,self.assertRaises(RuntimeError):
            power.restore()
        cfg.assert_not_called()
