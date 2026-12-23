"""Synthetic negative cases, no change to baseline artifacts."""
import copy,unittest
from lambda2.p6.revision import validate_restore

class TestRevision(unittest.TestCase):
    def setUp(self):
        files={str(i):"a" for i in range(248)}
        self.inputs=[
            dict(name="P0-R1",production="HOLD",parent="old",files=files,size=100,sha256="new"),
            dict(parent="old",distro="GO-MO-P0",readback=True,status="PASS",size=100,sha256="new"),
            dict(sha256="old",files=files),
            dict(baseline="old",source="new",data_equivalence="PASS"),
        ]

    def test_chain(self):
        validate_restore(*self.inputs)

    def test_refuse(self):
        for idx,field,value in [(0,"name","P0"),(0,"production","PASS"),(0,"parent","wrong"),
                                (1,"distro","GO-MO"),(1,"status","HOLD"),(1,"readback",False),
                                (1,"sha256","corrupt"),(1,"size",99),(2,"sha256","different"),
                                (2,"files",{}),(3,"data_equivalence","HOLD"),(3,"source","other")]:
            with self.subTest(field=field):
                args=copy.deepcopy(self.inputs)
                args[idx][field]=value
                with self.assertRaises(ValueError):
                    validate_restore(*args)
