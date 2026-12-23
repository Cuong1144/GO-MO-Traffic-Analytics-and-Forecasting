import unittest
from madrid_axis import compare


class MadridCoverage(unittest.TestCase):
    def setUp(self):
        self.rows = [['7',f'2022-05-10 {h:02}:{m:02}:00','0','0','0','N','0']
                     for h in range(8,11) for m in range(0,60,15)]

    def test_normal_and_missing(self):
        self.rows[0][-1]='111'
        self.assertEqual(compare({7},self.rows,[{8},{7}]),[(7,12,11,1)])

    def test_reject_duplicate(self):
        with self.assertRaises(ValueError):
            compare({7},self.rows[:-1]+self.rows[:1],[{7}])

    def test_reject_incomplete_axis(self):
        with self.assertRaises(ValueError):
            compare({7,8},self.rows,[{7}])
