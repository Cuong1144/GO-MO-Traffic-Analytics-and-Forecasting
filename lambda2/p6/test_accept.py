"""Negative acceptance tests, never included in live traffic."""
import unittest
from .accept import latency,verify_series


class Gates(unittest.TestCase):
    def setUp(self):
        self.data = [[0,176,2]]+[[1,i,5] for i in range(176,181)]+[[2,180,3]]
        self.ms = {str(i):{"28872":[10.]*(60*i),"28873":[8.]*(60*i)} for i in (1,2)}

    def test_advance(self):
        self.assertEqual(verify_series(self.data),[5]*4)

    def test_skip(self):
        del self.data[2]
        with self.assertRaises(ValueError):
            verify_series(self.data)

    def test_rollback(self):
        self.data[-1][1] = 179
        with self.assertRaises(ValueError):
            verify_series(self.data)

    def test_generation(self):
        self.data.insert(2,[0,176,2])
        with self.assertRaises(ValueError):
            verify_series(self.data)

    def test_under_sampled(self):
        self.ms["2"]["28873"].pop()
        with self.assertRaises(ValueError):
            latency(self.ms)

    def test_slow(self):
        self.ms["2"]["28873"][-12:] = [40.]*12
        report = latency(self.ms)
        self.assertTrue(report["1"]["met"])
        self.assertFalse(report["2"]["met"])


if __name__=="__main__":
    unittest.main()
