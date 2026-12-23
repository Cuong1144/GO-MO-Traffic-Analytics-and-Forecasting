from unittest import TestCase
from unittest.mock import patch
from . import continuity as c


class Continuous(TestCase):
    def test_duration(self):
        rows = [dict(t=i) for i in range(0,86401,60)]
        self.assertEqual(c.span(rows,"t",60,86400)["seconds"],86400)
        for bad in (rows[:-1],rows[:3]+rows[4:],rows+rows[-1:],
                    [dict(rows[0],error="M17")]+rows[1:],[],list(reversed(rows))):
            with self.assertRaises(ValueError):
                c.span(bad,"t",60,86400)

    def test_scope(self):
        original = dict(changed=[],vhdx_size_unchanged=True,vhdx_timestamp_unchanged=True)
        with patch.object(c,"original",return_value=original),patch.object(c,"t06",return_value={"p6_status":"HOLD"}), \
             patch.object(c,"p7",return_value={}) as trial:
            result = c.summary()
            self.assertFalse(result["promote"])
            self.assertEqual(result["timed_trials"],"PASS")
            original["changed"]=["a"]
            self.assertEqual(c.summary()["timed_trials"],"HOLD")
            original["changed"]=[]
            trial.side_effect=ValueError("gaps")
            self.assertEqual(c.summary()["timed_trials"],"HOLD")

    def test_interrupted(self):
        with patch.object(c,"T06",c.BASE/"p6e"),patch.object(c,"P7",c.BASE/"p7d"), \
             patch.object(c,"original",return_value={}):
            result = c.summary()
            self.assertEqual(result["timed_trials"],"HOLD")
            self.assertIn("error",result["p6f"])
            self.assertIn("error",result["p7e"])
