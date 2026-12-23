import unittest
from .lid_check import periods


def row(t,minute,w1,lid="closed"):
    t += 1797696350
    return dict(at=t,observed=t+.01,lid=lid,minute=minute,w1=w1,probe=t+1000,power=True)


class Lid(unittest.TestCase):
    def test_open_only(self):
        self.assertEqual(periods([row(0,1,1,"open"),row(30,2,2,"open")]),[])

    def test_progress_after_reopen_is_excluded(self):
        events = [row(0,1,2),row(10,1,2),row(20,1,3),row(30,2,3,"open")]
        self.assertEqual(periods(events)[0]["state"],"INSUFFICIENT")

    def test_suspended_or_delayed(self):
        events = [row(0,1,2),row(10,2,3),row(60,2,4),row(70,2,4,"open")]
        self.assertEqual(periods(events)[0]["state"],"CHECK")
        events[2] = dict(row(20,2,3),observed=1797696392)
        events[3] = row(30,3,4,"open")
        self.assertEqual(periods(events)[0]["state"],"CHECK")

    def test_both_active(self):
        events = [row(0,1,1),row(10,2,1),row(20,2,2),row(30,2,2,"open")]
        self.assertEqual(periods(events)[0]["state"],"BOTH_ADVANCED_WHILE_CLOSED")
        self.assertEqual(periods(events[:-1])[0]["state"],"STILL_CLOSED")
        events[1]["power"] = False
        self.assertEqual(periods(events)[0]["state"],"CHECK")
