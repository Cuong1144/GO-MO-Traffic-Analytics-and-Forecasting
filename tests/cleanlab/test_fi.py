import unittest
from pathlib import Path
from fintraffic import minutes


class Measurements(unittest.TestCase):
    def test_reject_wrong_file(self):
        with self.assertRaises(ValueError):
            minutes(b'101;17;32')

    def test_observed(self):
        src = Path('tests/runtime/lab/lamraw_101_17_32.csv')
        if not src.exists():
            self.skipTest('Fintraffic sample not downloaded')
        rows = minutes(src.read_bytes())
        self.assertEqual(len(rows),180)
        self.assertEqual([sum(n for _,n,_ in rows[i:i+60]) for i in (0,60,120)],
                         [6739,4577,3269])
        self.assertTrue(all((b[0]-a[0]).total_seconds()==60 for a,b in zip(rows,rows[1:])))
