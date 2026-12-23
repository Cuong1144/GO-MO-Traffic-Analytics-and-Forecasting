import unittest
from .capacity import budget,GIB

class Capacity(unittest.TestCase):
    def test_reserve(self):
        for n in (0,18*GIB,26*GIB-1):
            self.assertFalse(budget(n)["ready"])
        self.assertTrue(budget(26*GIB)["ready"])
        self.assertTrue(budget(22*GIB,retry=True)["ready"])
        self.assertFalse(budget(22*GIB-1,retry=True)["ready"])
        self.assertEqual(budget(33*GIB)["estimated_attempts"],3)

    def test_bad_measurement(self):
        for n in (-1,True,None):
            with self.assertRaises(ValueError):
                budget(n)
