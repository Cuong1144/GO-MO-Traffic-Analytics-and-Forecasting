import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
import gomo
from personal import unchanged


class PersonalTests(unittest.TestCase):
    def test_dashboard_only(self):
        self.assertEqual(gomo.target('/?stream=sim_e2e1_aaa'), '/')
        self.assertEqual(gomo.target('/api/status?forecast_sensor=1001'),
                         '/api/status?forecast_sensor=1001')
        for invalid in ['http://example.org/', '/admin', '/api/status?file=abc',
                        '/api/status?sensor=../config','/api/status?stream=%0A']:
            with self.assertRaises(ValueError):
                gomo.target(invalid)

    def test_read_is_bound_to_lab(self):
        with patch('gomo.subprocess.check_output',return_value=b'{}') as run:
            gomo.get('/api/runtime')
            cmd=run.call_args.args[0]
            self.assertEqual(cmd[2],'GO-MO-R1-LAB')
            self.assertIn('r1isolated',cmd)
            self.assertEqual(cmd[-1],'http://127.0.0.1:28880/api/runtime')

    def test_reject_changed_offsets(self):
        def sample(n):
            return dict(stable=True,positions=[n],aligned=45)
        with patch('personal.read',side_effect=[sample(3),sample(4)]):
            with self.assertRaisesRegex(ValueError,'Kafka'):
                unchanged('first','last')

    def test_recovery_must_be_proven(self):
        from audit import simulation, BASE
        import tempfile
        import json
        import shutil
        src=BASE/'e2e8905'
        if not (src/'lab-reader.json').exists():
            self.skipTest('Local LAB run not available')
        with self.assertRaisesRegex(ValueError,'alert'):
            simulation(src)
        self.assertEqual(simulation(src,verify_recovery=True)['ages_recovered'],2)
        with tempfile.TemporaryDirectory() as tmp:
            copy=Path(tmp)/src.name
            copy.mkdir()
            for f in src.glob('*.json*'):
                shutil.copyfile(f,copy/f.name)
            ages=copy/'ages.json'
            proof=json.loads(ages.read_bytes())
            proof['recovered'][0]['offset']+=1
            ages.write_text(json.dumps(proof))
            with self.assertRaisesRegex((ValueError,RuntimeError,AssertionError),'Missing timestamp proof'):
                simulation(copy,verify_recovery=True)

    def test_low_disk_prevents_submission_before_boot(self):
        from contextlib import redirect_stderr, redirect_stdout
        from io import StringIO
        with patch.object(sys,'argv',['gomo.py','--replay','test']), patch(
                'gomo.capacity',return_value=dict(volume='C:',free_bytes=9*gomo.GIB,
                required_bytes=26*gomo.GIB,ready=False)), patch('gomo.subprocess.Popen') as launch:
            with redirect_stderr(StringIO()), redirect_stdout(StringIO()), self.assertRaises(SystemExit):
                gomo.main()
            launch.assert_not_called()

    def test_new_run_is_not_previous_publication(self):
        import json
        with patch('gomo.get',return_value=b'{"running":"e2e1234","published":"sim_e2e9999_ab","stage":"stream","seq":10}'), patch(
                'gomo.read_sample',return_value=b'{"stream":"sim_e2e1234_aa"}') as read, patch('gomo.capacity',return_value={}):
            result=json.loads(gomo.current())
            self.assertFalse(result['published'])
            read.assert_called_once_with('e2e1234',10,'stream')

    def test_relocated_storage_checks_both_volumes(self):
        from types import SimpleNamespace
        with patch.dict(gomo.os.environ, LOCALAPPDATA=r'C:\Users\demo\AppData\Local'), patch(
                'gomo.lab_volume',return_value='D:\\'), patch('gomo.shutil.disk_usage') as usage:
            for data,system,ready in [(27,18,True),(25,52,False),(28,17,False)]:
                usage.side_effect=[SimpleNamespace(free=x*gomo.GIB) for x in (data,system)]
                report=gomo.capacity()
                self.assertEqual(report['volume'],'D:\\')
                self.assertEqual(report['ready'],ready)
