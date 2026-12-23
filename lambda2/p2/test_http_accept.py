"""Offline acceptance tests for generation changes and private connection failures."""
import unittest

from .http_accept import validate_reader, validate_recovery


class AdvancedHttpTests(unittest.TestCase):
    def test_recovery(self):
        ids = ["old","new"]
        event = dict(status="PASS",http=503,empty_cache=True,connections=2,ids=ids)
        validate_recovery(event,ids)
        for key,bad in [("http",200),("empty_cache",False),("ids",["new"]),("connections",1),("status","HOLD")]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                validate_recovery(dict(event,**{key:bad}),ids)

    def test_reader(self):
        valid = dict(generation=5,connections=1,fast_reads=100,retries=4,
                     entries=512,estimated_bytes=8*1024**2,packed_bytes=32*1024**2)
        validate_reader(valid)
        for key,bad in [("generation",4),("connections",2),("fast_reads",0),("retries",3),
                        ("entries",513),("estimated_bytes",8*1024**2+1),("packed_bytes",32*1024**2+1)]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                validate_reader(dict(valid,**{key:bad}))
