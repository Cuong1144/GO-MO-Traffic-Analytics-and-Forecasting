import json
import tempfile
import unittest
from pathlib import Path

from reader_slots import patch
from audit import historical, source


class LabChecks(unittest.TestCase):
    def test_slot_patch_is_lab_only(self):
        gateway = (Path(__file__).resolve().parents[2] / 'lambda2/p8/resident/gateway.py').read_text()
        with self.assertRaises(RuntimeError):
            patch(gateway)
        lab = gateway.replace('GO-MO-P0', 'GO-MO-R1-LAB').replace(
            '["systemd-run","--', '["systemd-run","-p","NetworkNamespacePath=/run/netns/r1isolated","--')
        changed = patch(lab)
        self.assertEqual(changed, patch(changed))
        self.assertIn('lab_slots[old]', changed)
        self.assertIn('Requires=labnet.service', changed)
        self.assertNotIn('BindsTo=gomo-p8-serve.service', changed)
        self.assertNotIn('PartOf=gomo-p8-serve.service', changed)

    def test_reject_unfinished_batch(self):
        with tempfile.TemporaryDirectory() as folder:
            log = Path(folder) / 'probe.log'
            log.write_text(json.dumps(dict(stage='batch-start')))
            with self.assertRaisesRegex(ValueError, 'incomplete trial'):
                historical(log)

    def test_reject_snapshot_drift(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)
            (path / 'measure.jsonl').write_text(json.dumps({'sha': '0'*64}))
            (path / ('0'*64+'.xml')).write_text('<pms/>')
            with self.assertRaisesRegex(ValueError, 'snapshot digest'):
                source(path)


if __name__ == '__main__':
    unittest.main()
